"""Focused JobBot 3.2 CIT identity, historical alias, and multi-notice tests."""

from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
import sqlite3

import pytest

from jobbot.db import tracking
from jobbot.matching import (
    cit_candidate_keys,
    cit_historical_keys,
    cit_multi_fingerprints,
    cit_target_key,
    meaningful_role,
    reconcile_cit_targets,
    resolve_historical_target_id,
    retain_cit_entries,
    target_key,
)
from jobbot.search import listing


def _cit_item(
    role: str,
    *,
    fingerprint: str = "",
    notice_id: int | None = None,
    employer: str = "Elaboración Artesanal",
    url: str = "https://cit.example.com/aviso-budines",
    published: str = "2026-12-20",
    detected: str = "2026-12-20",
    evidence: str = "BUSCAMOS @ | VENDEDORES/AS T Para venta ambulante de budines",
    location: str = "Mar del Plata",
    reference: str = "",
) -> dict:
    item = listing(
        "CIT",
        {
            "title": role,
            "employer": employer,
            "published": published,
            "discovered": detected,
            "text": evidence,
            "location": location,
            "reference": reference,
        },
        url=url,
    )
    if fingerprint:
        item["fingerprint"] = fingerprint
    if notice_id is not None:
        item["notice_id"] = notice_id
    return item


def _migrate_tracking_sqlite(db_path: Path, migrations: dict[str, str]) -> None:
    """Reference atomic SQLite migration exercising the matching.py integration contract."""
    if not migrations:
        return
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute("PRAGMA foreign_keys = OFF")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """CREATE TABLE IF NOT EXISTS jobbot_target_aliases (
                    historical_id TEXT PRIMARY KEY,
                    target_id TEXT NOT NULL
                ) STRICT"""
            )
            for old_id, new_id in migrations.items():
                row = conn.execute(
                    "SELECT data FROM jobbot_tracking WHERE target_id=?",
                    (old_id,),
                ).fetchone()
                if not row:
                    continue
                updated_data = json.dumps(
                    dict(json.loads(row[0]), target_id=new_id),
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                conn.execute(
                    "UPDATE jobbot_tracking SET target_id=?, data=? WHERE target_id=?",
                    (new_id, updated_data, old_id),
                )
                for hist_id, req_raw, snap_raw in conn.execute(
                    "SELECT id, request, snapshot FROM jobbot_tracking_history WHERE target_id=?",
                    (old_id,),
                ).fetchall():
                    req = json.loads(req_raw)
                    if isinstance(req, list) and req and req[0] == old_id:
                        req[0] = new_id
                    snap = dict(json.loads(snap_raw), target_id=new_id)
                    conn.execute(
                        "UPDATE jobbot_tracking_history SET target_id=?, request=?, snapshot=? WHERE id=?",
                        (
                            new_id,
                            json.dumps(req, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                            json.dumps(snap, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                            hist_id,
                        ),
                    )
                conn.execute(
                    """INSERT INTO jobbot_target_aliases(historical_id, target_id)
                       VALUES (?, ?)
                       ON CONFLICT(historical_id) DO UPDATE SET target_id=excluded.target_id""",
                    (old_id, new_id),
                )
            assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
            assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        conn.execute("PRAGMA foreign_keys = ON")


def test_at_symbol_to_vendedor_ambulante_preserves_tracking_and_historical_access(tmp_path):
    db_path = tmp_path / "catalog.sqlite"
    old_item = _cit_item("@", fingerprint="fp-budines-001")
    new_item = _cit_item("Vendedor/a ambulante", fingerprint="fp-budines-001")
    refined_item = _cit_item("Vendedores/as ambulantes", fingerprint="fp-budines-001")

    assert not meaningful_role("@")
    assert not meaningful_role("£")
    assert meaningful_role("Vendedor/a ambulante")

    # Default target_key remains backwards-compatible until integration switch is enabled.
    historical_id = target_key(old_item)
    assert historical_id.startswith("vac-")
    assert target_key(old_item) != target_key(new_item)

    # 3.2 canonical CIT asset key is invariant across any title correction.
    canonical_id = cit_target_key(new_item)
    assert canonical_id == cit_target_key(old_item) == cit_target_key(refined_item)
    assert canonical_id != historical_id
    assert historical_id in cit_candidate_keys(new_item, historical_roles=["@"])

    # User saved favorite, notes, reminder, and postulación under 3.1 '@' target_id.
    tracking.save_tracking(
        historical_id,
        {
            "operation_id": "op-save-at",
            "kind": "vinculada",
            "employer": "Elaboración Artesanal",
            "role": "@",
            "state": "guardada",
            "favorite": True,
            "notes": "Budines artesanales\nConsultar comisión",
            "reminder": "2027-01-04",
            "next_action": "Escribir por WhatsApp",
        },
        db_path=db_path,
    )
    tracking.save_tracking(
        historical_id,
        {
            "operation_id": "op-apply-at",
            "version": 1,
            "state": "postulada",
            "applied_on": "2026-12-27",
            "channel": "WhatsApp",
            "cv": "CV_Atencion_Cliente",
        },
        db_path=db_path,
    )

    # Even if cache and cit_notices no longer pass historical_roles=["@"],
    # reconcile_cit_targets cryptographically recovers historical_id from tracking!
    persisted = {rec["target_id"]: rec for rec in tracking.list_tracking(db_path=db_path)}
    plan = reconcile_cit_targets([new_item], persisted)
    assert plan.multi_fingerprints == frozenset()
    assert plan.ambiguous_indices == frozenset()
    assert plan.conflicts == frozenset()
    assert plan.canonical_ids == (canonical_id,)
    assert plan.historical_matches == (historical_id,)
    # Before migration: resolves to existing persisted historical_id so UI/read-only search loses zero data.
    assert plan.target_ids == (historical_id,)
    assert plan.migrations == {historical_id: canonical_id}
    assert resolve_historical_target_id(historical_id, plan, prefer_existing=persisted) == historical_id
    assert resolve_historical_target_id(canonical_id, plan, prefer_existing=persisted) == historical_id

    # After atomic SQLite migration: canonical_id owns the record & 2 history events,
    # and historical_id STILL resolves to canonical_id via alias map.
    _migrate_tracking_sqlite(db_path, plan.migrations)
    migrated = {rec["target_id"]: rec for rec in tracking.list_tracking(db_path=db_path)}
    assert list(migrated) == [canonical_id]
    rec = migrated[canonical_id]
    assert rec["favorite"] is True
    assert rec["state"] == "postulada"
    assert rec["notes"] == "Budines artesanales\nConsultar comisión"
    assert rec["reminder"] == "2027-01-04"
    assert rec["next_action"] == "Escribir por WhatsApp"
    assert [h["state"] for h in tracking.history(canonical_id, db_path=db_path)] == [
        "guardada",
        "postulada",
    ]

    post_plan = reconcile_cit_targets([new_item], migrated, historical_roles_by_fp={"fp-budines-001": ["@"]})
    assert post_plan.target_ids == (canonical_id,)
    assert post_plan.migrations == {}
    assert resolve_historical_target_id(historical_id, post_plan, prefer_existing=migrated) == canonical_id


def test_same_day_alphabetic_title_refinement_and_discard_only_id_reconcile():
    # Local cit_notices had 'Vendedores/as' on 2026-12-27; refreshed cache has 'Vendedor/a ambulante' on 2026-12-27.
    local_old = _cit_item("Vendedores/as", fingerprint="fp-same-day", detected="2026-12-27")
    cache_new = _cit_item("Vendedor/a ambulante", fingerprint="fp-same-day", detected="2026-12-27")
    old_id = target_key(local_old)

    # Checked per collection, same-day title upgrade is NOT misclassified as multi-notice.
    assert cit_multi_fingerprints([local_old], [cache_new]) == set()

    # Suppose the item was ONLY in SOL's discard store (extra_known_ids, no role stored in tracking).
    plan = reconcile_cit_targets(
        [cache_new],
        known_records={},
        collections=([local_old], [cache_new]),
        extra_known_ids={old_id},
    )
    canonical = cit_target_key(cache_new)
    assert plan.target_ids == (old_id,)
    assert plan.migrations == {old_id: canonical}

    # Also works for '@' discard-only ID even without local_old collection.
    at_discard_id = target_key(_cit_item("@", fingerprint="fp-noise-discard"))
    noise_new = _cit_item("Enfermera profesional", fingerprint="fp-noise-discard", evidence="Incorporar ENFERMERA PROFESIONAL")
    noise_plan = reconcile_cit_targets([noise_new], known_records={}, extra_known_ids={at_discard_id})
    assert noise_plan.target_ids == (at_discard_id,)
    assert noise_plan.migrations == {at_discard_id: cit_target_key(noise_new)}


def test_multiple_notices_distinct_fingerprints_never_fuse_even_with_identical_titles(tmp_path):
    db_path = tmp_path / "multi_img.sqlite"
    # Two separate flyer images in the same CIT post; both had '@' in 3.1 and both become 'Vendedor/a ambulante'.
    old_a = _cit_item("@", fingerprint="fp-flyer-a", employer="Confitería Costa", url="https://cit.example.com/post-9")
    old_b = _cit_item("@", fingerprint="fp-flyer-b", employer="Confitería Costa", url="https://cit.example.com/post-9")
    new_a = _cit_item("Vendedor/a ambulante", fingerprint="fp-flyer-a", employer="Confitería Costa", url="https://cit.example.com/post-9")
    new_b = _cit_item("Vendedor/a ambulante", fingerprint="fp-flyer-b", employer="Confitería Costa", url="https://cit.example.com/post-9")

    old_id_a, old_id_b = target_key(old_a), target_key(old_b)
    assert old_id_a != old_id_b
    assert cit_target_key(new_a) != cit_target_key(new_b)

    tracking.save_tracking(
        old_id_a,
        {"operation_id": "op-a", "role": "@", "employer": "Confitería Costa", "state": "guardada", "favorite": True, "notes": "Flyer A turno mañana"},
        db_path=db_path,
    )
    tracking.save_tracking(
        old_id_b,
        {"operation_id": "op-b", "role": "@", "employer": "Confitería Costa", "state": "por_preparar", "favorite": False, "notes": "Flyer B turno tarde"},
        db_path=db_path,
    )

    records = {r["target_id"]: r for r in tracking.list_tracking(db_path=db_path)}
    plan = reconcile_cit_targets([new_a, new_b], records)
    assert plan.ambiguous_indices == frozenset()
    assert plan.target_ids == (old_id_a, old_id_b)
    assert plan.migrations == {
        old_id_a: cit_target_key(new_a),
        old_id_b: cit_target_key(new_b),
    }

    _migrate_tracking_sqlite(db_path, plan.migrations)
    by_id = {r["target_id"]: r for r in tracking.list_tracking(db_path=db_path)}
    assert by_id[cit_target_key(new_a)]["notes"] == "Flyer A turno mañana"
    assert by_id[cit_target_key(new_a)]["favorite"] is True
    assert by_id[cit_target_key(new_b)]["notes"] == "Flyer B turno tarde"
    assert by_id[cit_target_key(new_b)]["state"] == "por_preparar"


def test_multiple_notices_same_fingerprint_stay_separate_and_guard_ambiguity():
    # Single asset emitting 2 distinct roles: 'Vendedor/a ambulante' (was '@') and 'Enfermera profesional'.
    old_vendedor = _cit_item("@", fingerprint="fp-shared-poster")
    old_enfermera = _cit_item("Enfermera profesional", fingerprint="fp-shared-poster")
    new_vendedor = _cit_item("Vendedor/a ambulante", fingerprint="fp-shared-poster")
    new_enfermera = _cit_item("Enfermera profesional", fingerprint="fp-shared-poster")

    multi = cit_multi_fingerprints([new_vendedor, new_enfermera])
    assert multi == {"fp-shared-poster"}

    id_vendedor_32 = cit_target_key(new_vendedor, multi_fingerprints=multi)
    id_enfermera_32 = cit_target_key(new_enfermera, multi_fingerprints=multi)
    assert id_vendedor_32 != id_enfermera_32

    # Both were tracked in 3.1; only '@' changed to 'Vendedor/a ambulante' -> unambiguous 1-to-1 recovery!
    old_v_id = target_key(old_vendedor)
    old_e_id = target_key(old_enfermera)
    records = {
        old_v_id: {"target_id": old_v_id, "role": "@", "notes": "Venta budines"},
        old_e_id: {"target_id": old_e_id, "role": "Enfermera profesional", "notes": "Matrícula al día"},
    }
    plan = reconcile_cit_targets([new_vendedor, new_enfermera], records)
    assert plan.multi_fingerprints == frozenset({"fp-shared-poster"})
    assert plan.ambiguous_indices == frozenset()
    assert plan.target_ids == (old_v_id, old_e_id)
    assert plan.migrations == {old_v_id: id_vendedor_32}

    # If TWO roles on the SAME fingerprint changed simultaneously ('@' and '£' -> two new roles),
    # reconciliation refuses to guess and flags ambiguity instead of crossing records.
    old_pound = _cit_item("£", fingerprint="fp-shared-poster")
    old_p_id = target_key(old_pound)
    ambig_records = {
        old_v_id: {"target_id": old_v_id, "role": "@", "notes": "Aviso 1"},
        old_p_id: {"target_id": old_p_id, "role": "£", "notes": "Aviso 2"},
    }
    ambig_plan = reconcile_cit_targets([new_vendedor, new_enfermera], ambig_records)
    assert ambig_plan.ambiguous_indices == frozenset({0, 1})
    assert ambig_plan.migrations == {}
    assert ambig_plan.conflicts == frozenset({old_v_id, old_p_id})


def test_collision_protection_when_two_tracked_records_claim_one_single_notice_fp():
    # Previously 2 roles were tracked on fp-collapse, or both old_id and canonical_id exist in tracking.
    item_new = _cit_item("Vendedor/a ambulante", fingerprint="fp-collapse")
    old_1 = target_key(_cit_item("Caja", fingerprint="fp-collapse"))
    old_2 = target_key(_cit_item("Reposición", fingerprint="fp-collapse"))
    records_two_old = {
        old_1: {"target_id": old_1, "role": "Caja"},
        old_2: {"target_id": old_2, "role": "Reposición"},
    }
    plan_two = reconcile_cit_targets([item_new], records_two_old)
    assert plan_two.ambiguous_indices == frozenset({0})
    assert plan_two.target_ids == ("",)
    assert plan_two.migrations == {}
    assert plan_two.conflicts == frozenset({old_1, old_2})

    canonical = cit_target_key(item_new)
    old_at = target_key(_cit_item("@", fingerprint="fp-collapse"))
    records_pk_collision = {
        old_at: {"target_id": old_at, "role": "@"},
        canonical: {"target_id": canonical, "role": "Vendedor/a ambulante"},
    }
    plan_collision = reconcile_cit_targets([item_new], records_pk_collision)
    assert plan_collision.ambiguous_indices == frozenset({0})
    assert plan_collision.migrations == {}
    assert old_at in plan_collision.conflicts


def test_retain_cit_entries_replaces_stale_at_and_preserves_repost_history_and_multi_roles():
    older_p1 = _cit_item("@", fingerprint="fp-budines", url="https://cit.example.com/p1", published="2026-12-01")
    older_p2_stale = _cit_item("@", fingerprint="fp-budines", url="https://cit.example.com/p2", published="2026-12-27")
    newer_p2 = _cit_item("Vendedor/a ambulante", fingerprint="fp-budines", url="https://cit.example.com/p2", published="2026-12-27")

    retained = retain_cit_entries([newer_p2], [older_p2_stale, older_p1])
    assert len(retained) == 2
    assert {r["url"] for r in retained} == {"https://cit.example.com/p1", "https://cit.example.com/p2"}
    assert all(r["role"] == "Vendedor/a ambulante" for r in retained)

    # Multi-role fingerprint in cache keeps both distinct roles untouched.
    multi_a = _cit_item("Caja", fingerprint="fp-multi", url="https://cit.example.com/m1", published="2026-12-20")
    multi_b = _cit_item("Reposición", fingerprint="fp-multi", url="https://cit.example.com/m1", published="2026-12-20")
    retained_multi = retain_cit_entries([multi_a, multi_b], [multi_a, multi_b])
    assert [r["role"] for r in retained_multi] == ["Caja", "Reposición"]


@pytest.mark.parametrize("source", ["Web", "ATICMA"])
def test_legacy_cit_without_fingerprint_and_non_cit_unchanged(source):
    # Legacy CIT without fingerprint: stable across '@' -> 'Vendedor/a ambulante', distinct per notice_id.
    leg_old = _cit_item("@", notice_id=11, url="https://cit.example.com/legacy")
    leg_new = _cit_item("Vendedor/a ambulante", notice_id=11, url="https://cit.example.com/legacy")
    leg_other = _cit_item("Vendedor/a ambulante", notice_id=22, url="https://cit.example.com/legacy")

    assert cit_target_key(leg_old) == cit_target_key(leg_new)
    assert cit_target_key(leg_new) != cit_target_key(leg_other)
    old_leg_id = target_key(leg_old)
    assert old_leg_id in cit_historical_keys(leg_new, historical_roles=["@"])

    plan = reconcile_cit_targets(
        [leg_new, leg_other],
        {old_leg_id: {"target_id": old_leg_id, "role": "@"}},
    )
    assert plan.target_ids == (old_leg_id, cit_target_key(leg_other))
    assert plan.migrations == {old_leg_id: cit_target_key(leg_new)}

    # Non-CIT vacancies and companies remain byte-for-byte identical.
    vac = listing(source, {"title": "Enfermera profesional", "employer": "Clínica Mar", "reference": "CM-1"}, url="https://mar.example.com/1")
    emp = listing(source, {"employer": "Clínica Mar", "catalog_key": "mar.example.com"}, url="https://mar.example.com")
    assert cit_target_key(vac) == target_key(vac)
    assert cit_target_key(emp) == target_key(emp) and cit_target_key(emp).startswith("emp-")


def test_same_role_multi_shift_asset_and_legacy_employer_reextraction():
    # Two vacancies with the SAME role on one flyer differing by shift/reference must not fuse.
    morning = listing(
        "CIT",
        {"title": "Vendedor/a ambulante", "employer": "Budines MdP", "shift": "Parcial", "reference": "T-1"},
        url="https://cit.example.com/turnos",
    )
    full = listing(
        "CIT",
        {"title": "Vendedor/a ambulante", "employer": "Budines MdP", "shift": "Completa", "reference": "T-2"},
        url="https://cit.example.com/turnos",
    )
    morning["fingerprint"] = full["fingerprint"] = "fp-two-shifts"

    plan = reconcile_cit_targets([morning, full])
    assert "fp-two-shifts" in plan.multi_fingerprints
    assert len(set(plan.target_ids)) == 2

    # Legacy notice_id without fingerprint where BOTH role ('@' -> 'Vendedor/a ambulante')
    # and employer ('' -> 'Budines MdP') were re-extracted from raw text.
    legacy_old = _cit_item("@", notice_id=31, employer="", url="https://cit.example.com/leg31")
    legacy_new = _cit_item("Vendedor/a ambulante", notice_id=31, employer="Budines MdP", url="https://cit.example.com/leg31")
    old_id = target_key(legacy_old)
    leg_plan = reconcile_cit_targets([legacy_new], {old_id: {"target_id": old_id, "role": "@", "employer": ""}})
    assert leg_plan.target_ids == (old_id,)
    assert leg_plan.migrations == {old_id: cit_target_key(legacy_new)}

