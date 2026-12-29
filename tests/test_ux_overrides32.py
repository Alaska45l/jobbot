"""Synthetic tests for direct list actions, manual field overrides, and mobile UX (JobBot 3.2)."""

from __future__ import annotations

from html.parser import HTMLParser
import sqlite3
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
import pytest

from jobbot import search_refresh
from jobbot.cit import web
from jobbot.cit.store import Draft, Store
from jobbot.db import tracking
from jobbot.search import listing, paths, search

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


class _DOM(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.depth_details = 0
        self.forms: list[dict] = []
        self._cur: dict | None = None
        self._select = ""
        self._textarea = ""
        self._textarea_buf: list[str] = []
        self.opp_quick_bars: list[dict] = []
        self._in_quick_bar = False
        self._quick_bar_depth = 0
        self._bar_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr = {k: (v if v is not None else "") for k, v in attrs}
        if tag == "details":
            self.depth_details += 1
        elif tag == "div" and "opp-quick-bar" in attr.get("class", "").split():
            self._in_quick_bar = True
            self._bar_depth = 1
            self.opp_quick_bars.append({"attrs": attr, "inside_details": self.depth_details > 0, "actions": []})
        elif self._in_quick_bar and tag == "div":
            self._bar_depth += 1

        if tag == "form":
            self._cur = {
                "attrs": attr,
                "action": attr.get("action", ""),
                "fields": [],
                "inside_details": self.depth_details > 0,
                "in_quick_bar": self._in_quick_bar,
            }
            if self._in_quick_bar:
                self.opp_quick_bars[-1]["actions"].append(attr.get("action", ""))
        elif self._cur is not None and tag == "input":
            name = attr.get("name", "")
            if not name:
                return
            itype = attr.get("type", "text").lower()
            if itype in ("checkbox", "radio"):
                if "checked" in attr:
                    self._cur["fields"].append((name, attr.get("value", "on")))
            else:
                self._cur["fields"].append((name, attr.get("value", "")))
        elif self._cur is not None and tag == "select":
            self._select = attr.get("name", "")
        elif self._cur is not None and tag == "option" and "selected" in attr and self._select:
            self._cur["fields"].append((self._select, attr.get("value", "")))
        elif self._cur is not None and tag == "textarea":
            self._textarea = attr.get("name", "")
            self._textarea_buf = []

    def handle_data(self, data: str) -> None:
        if self._cur is not None and self._textarea:
            self._textarea_buf.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "details":
            self.depth_details = max(0, self.depth_details - 1)
        elif tag == "div" and self._in_quick_bar:
            self._bar_depth -= 1
            if self._bar_depth <= 0:
                self._in_quick_bar = False
        elif tag == "select":
            self._select = ""
        elif tag == "textarea" and self._cur is not None and self._textarea:
            self._cur["fields"].append((self._textarea, "".join(self._textarea_buf)))
            self._textarea = ""
            self._textarea_buf = []
        elif tag == "form" and self._cur is not None:
            self.forms.append(self._cur)
            self._cur = None


def _parse(html: str) -> _DOM:
    dom = _DOM()
    dom.feed(html)
    return dom


def _field_values(form: dict, name: str) -> list[str]:
    return [v for k, v in form["fields"] if k == name]


def _field_map(form: dict) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for k, v in form["fields"]:
        out.setdefault(k, []).append(v)
    return out


def _find_form(
    html: str,
    action: str,
    *,
    target_id: str,
    intent: str | None = None,
    in_quick_bar: bool | None = None,
) -> dict:
    hits = [
        f for f in _parse(html).forms
        if f["action"] == action
        and _field_values(f, "target_id") == [target_id]
        and (intent is None or _field_values(f, "intent") == [intent])
        and (in_quick_bar is None or f["in_quick_bar"] == in_quick_bar)
    ]
    assert len(hits) == 1, f"Expected 1 form for {action=} {target_id=} {intent=} {in_quick_bar=}, got {len(hits)}"
    return hits[0]


@pytest.fixture
def env(tmp_path, monkeypatch):
    catalog = tmp_path / "catalog.sqlite"
    cit_path = tmp_path / "cit.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(cit_path))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web")
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.delenv("ATICMA_FILE", raising=False)
    monkeypatch.delenv("JOBBOT_CV_STORE_PATH", raising=False)
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)

    store = Store(cit_path)
    store.init()
    tracking.save_profile(
        {
            "city": "Mar del Plata",
            "roles": ["Caja", "Reposición"],
            "shifts": ["Parcial"],
            "modalities": ["Presencial"],
            "channels": ["Correo"],
        },
        db_path=catalog,
    )

    # Seed an incomplete CIT notice (empty role, no shift/location/until/requirements)
    text_cit = "Buscamos personal con ganas de sumarse al equipo. Enviar CV a rrhh@example.test"
    with store.connect() as conn:
        conn.execute(
            """INSERT INTO cit_notices
              (id,fingerprint,text,role,employer,profile,email,phone,whatsapp,address,
               subject,evidence,reason,actionable,historical,discovered)
              VALUES (11, 'fp-ux-11', ?, '', 'Faro Demo', '', 'rrhh@example.test', '', 0, '',
                      '', ?, '', 0, 0, 1798383600000000)""",
            (text_cit, text_cit),
        )
        conn.execute("INSERT INTO cit_posts VALUES ('11', 'https://cit.example.test/11', 1798383600000000, 1798383600000000, 1)")
        conn.execute("INSERT INTO cit_post_notices VALUES ('11', 11, '')")

    # Seed a Web listing in the search cache
    web_rows = [
        listing(
            "Web",
            {
                "role": "Reposición",
                "employer": "Costa Demo",
                "location": "Mar del Plata",
                "shift": "Completa",
                "evidence": "Reposición en depósito.",
                "published": "2026-12-27",
            },
            url="https://web.example.test/reposicion",
        )
    ]
    search_refresh.save(paths()[2], "Web", web_rows, "")

    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url=ORIGIN, follow_redirects=False) as client:
        yield client, store, catalog, cit_path


def test_listing_quick_save_and_detail_discard_restore(env):
    client, store, catalog, _ = env
    items = search("", city="Mar del Plata", tracking_db=catalog)["items"]
    cit_row = next(r for r in items if r.get("notice_id") == 11)
    tid = cit_row["target_id"]
    anchor = f"opp-{tid}"

    # Guardar is the only quick action. Discard belongs to the detail.
    buscar = client.get("/buscar?q=&city=Mar+del+Plata&sort=score")
    assert buscar.status_code == 200
    dom = _parse(buscar.text)
    assert dom.opp_quick_bars
    assert all(not bar["inside_details"] for bar in dom.opp_quick_bars)
    assert all(bar["actions"] == ["/seguimiento"] for bar in dom.opp_quick_bars)

    save_form = _find_form(buscar.text, "/seguimiento", target_id=tid, in_quick_bar=True)
    assert not save_form["inside_details"] and save_form["in_quick_bar"]
    discard_form = _find_form(buscar.text, "/oportunidades/descarte", target_id=tid, intent="discard", in_quick_bar=False)
    assert discard_form["inside_details"]

    # CSS declares the touch target size for quick controls.
    assert "--control-h-touch: 44px" in buscar.text
    assert "min-height: var(--control-h-touch)" in buscar.text
    assert ".opp-quick-bar .btn" in buscar.text
    assert 'class="coast"' not in buscar.text
    assert "#ff783e" in buscar.text and "#83d6b0" in buscar.text
    assert ".opp-quick-save { position: absolute" not in buscar.text

    # Direct Guardar preserves filters & #opp-<id>
    saved = client.post("/seguimiento", data=_field_map(save_form), headers=HEADERS)
    assert saved.status_code == 303
    loc = urlsplit(saved.headers["location"])
    assert loc.path == "/buscar" and loc.fragment == anchor

    # Saving switches the row bookmark to removal and keeps discard in the detail.
    after_save = client.get(saved.headers["location"])
    remove_form = _find_form(after_save.text, "/seguimiento", target_id=tid, in_quick_bar=True)
    remove_fields = _field_map(remove_form)
    assert remove_fields["state"] == ["revisada"]
    assert remove_fields["favorite"] == ["0"]
    assert remove_fields["next"] == _field_values(save_form, "next")
    discard_form2 = _find_form(after_save.text, "/oportunidades/descarte", target_id=tid, intent="discard")
    assert discard_form2["inside_details"] and not discard_form2["in_quick_bar"]

    # Discard -> Undo banner directly visible with Deshacer
    discarded_resp = client.post("/oportunidades/descarte", data=_field_map(discard_form2), headers=HEADERS)
    assert discarded_resp.status_code == 303
    after_discard = client.get(discarded_resp.headers["location"])
    assert 'id="undo-banner"' in after_discard.text
    undo_form = _find_form(after_discard.text, "/oportunidades/descarte", target_id=tid, intent="undo")
    assert not undo_form["inside_details"]

    # Discarded view keeps Restaurar in the detail and hides Guardar.
    disc_view = client.get("/buscar?discarded=1")
    restore_form = _find_form(disc_view.text, "/oportunidades/descarte", target_id=tid, intent="restore")
    assert restore_form["inside_details"] and not restore_form["in_quick_bar"]
    assert not any(
        f["action"] == "/seguimiento" and f["in_quick_bar"] and _field_values(f, "target_id") == [tid]
        for f in _parse(disc_view.text).forms
    )

    # Undo restores opportunity and preserves #opp-<id>
    undone = client.post("/oportunidades/descarte", data=_field_map(undo_form), headers=HEADERS)
    assert undone.status_code == 303
    assert urlsplit(undone.headers["location"]).fragment == anchor
    assert tracking.list_tracking(db_path=catalog)[0]["state"] == "guardada"
    assert not store.get_notice(11)["discarded"]


def test_manual_override_persists_across_reload_without_altering_origin_or_history(env):
    client, store, catalog, _ = env
    items = search("", city="Mar del Plata", tracking_db=catalog)["items"]
    cit_row = next(r for r in items if r.get("notice_id") == 11)
    assert cit_row["role"] == "Puesto por identificar"
    tid = cit_row["target_id"]
    anchor = f"opp-{tid}"

    # Snapshot original CIT row & draft & tracking history before editing
    draft = Draft(
        "rrhh@example.test", "Demo <demo@example.test>", "CV_Caja_Reposicion", "Asunto",
        "Cuerpo sintético", "Demo.pdf", b"%PDF-synthetic", "<m@example.test>", "dedupe-11",
    )
    store.save_draft(11, draft)
    cit_before = dict(store.get_notice(11))
    with store.connect() as conn:
        outbox_before = dict(conn.execute("SELECT * FROM cit_outbox WHERE notice_id=11").fetchone())

    saved_tr = tracking.save_tracking(
        tid,
        {"operation_id": "op-ov-tr", "kind": "vinculada", "employer": "Faro Demo", "role": "Puesto por identificar", "state": "guardada", "notes": "Nota intacta"},
        db_path=catalog,
    )
    hist_before = tracking.history(tid, db_path=catalog)

    # Open standalone mobile detail page and submit manual field corrections
    detail = client.get(f"/oportunidades/detalle?target_id={tid}&return_to=%2Fbuscar%3Fcity%3DMar%2Bdel%2BPlata%23{anchor}")
    assert detail.status_code == 200
    assert "Corregir datos extraídos" in detail.text
    ov_form = _find_form(detail.text, "/oportunidades/corregir", target_id=tid, intent="save")
    payload = _field_map(ov_form)
    payload.update({
        "override_role": ["Cajera turno tarde"],
        "override_employer": ["Faro Demo SRL"],
        "override_location": ["Mar del Plata centro"],
        "override_shift": ["Parcial"],
        "override_modality": ["Presencial"],
        "override_until": ["2027-01-31"],
        "override_channels": ["Correo", "WhatsApp"],
        "override_requirements": ["Mayor de 18 años\r\nDisponibilidad tarde"],
    })

    resp = client.post("/oportunidades/corregir", data=payload, headers=HEADERS)
    assert resp.status_code == 303
    assert "override_notice=saved" in resp.headers["location"]

    # Check read model reflects overrides and computes score immediately
    found = search("cajera", city="Mar del Plata", shift="Parcial", channel="WhatsApp", sort="score", tracking_db=catalog)["items"]
    assert len(found) == 1
    row = found[0]
    assert row["target_id"] == tid
    assert row["role"] == "Cajera turno tarde"
    assert row["employer"] == "Faro Demo SRL"
    assert row["location"] == "Mar del Plata centro"
    assert row["shift"] == "Parcial"
    assert row["modality"] == "Presencial"
    assert row["until"] == "2027-01-31"
    assert row["status"] == "Vigente"
    assert row["channels"] == ["Correo", "WhatsApp"]
    assert row["requirements_override"] == ["Mayor de 18 años", "Disponibilidad tarde"]
    assert row["original_fields"]["role"] == "Puesto por identificar"
    assert isinstance(row["score"], int)

    # Origins, CIT DB, outbox, attempts, tracking, and history remain 100% unaltered
    assert row["origins"][0]["role"] == "Puesto por identificar"
    assert dict(store.get_notice(11)) == cit_before
    with store.connect() as conn:
        assert dict(conn.execute("SELECT * FROM cit_outbox WHERE notice_id=11").fetchone()) == outbox_before
        assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0
    assert tracking.list_tracking(db_path=catalog) == [saved_tr]
    assert tracking.history(tid, db_path=catalog) == hist_before
    assert tracking.list_discards(db_path=catalog) == {}

    # Cache reload (search_refresh.save) preserves overrides intact
    search_refresh.save(paths()[2], "Web", [], "")
    reloaded = search("cajera", city="Mar del Plata", tracking_db=catalog)["items"]
    assert len(reloaded) == 1 and reloaded[0]["target_id"] == tid
    assert reloaded[0]["role"] == "Cajera turno tarde"

    # Detail HTML shows Editado manualmente + original reference
    after_detail = client.get(resp.headers["location"])
    assert "Editado manualmente" in after_detail.text
    assert "Corrección manual guardada." in after_detail.text
    assert "Puesto por identificar" in after_detail.text
    assert "Mayor de 18 años" in after_detail.text

    # CIT <-> Explore discard sync still works cleanly with an overridden CIT notice!
    buscar = client.get("/buscar?q=cajera&city=Mar+del+Plata")
    assert "Cajera turno tarde" in buscar.text
    d_form = _find_form(buscar.text, "/oportunidades/descarte", target_id=tid, intent="discard")
    d_res = client.post("/oportunidades/descarte", data=_field_map(d_form), headers=HEADERS)
    assert d_res.status_code == 303 and store.get_notice(11)["discarded"]
    r_view = client.get("/buscar?discarded=1")
    assert "Cajera turno tarde" in r_view.text
    r_form = _find_form(r_view.text, "/oportunidades/descarte", target_id=tid, intent="restore")
    assert client.post("/oportunidades/descarte", data=_field_map(r_form), headers=HEADERS).status_code == 303
    assert not store.get_notice(11)["discarded"]

    # Reset restores exact original extracted values without touching tracking/CIT
    detail_now = client.get(f"/oportunidades/detalle?target_id={tid}")
    reset_form = _find_form(detail_now.text, "/oportunidades/corregir", target_id=tid, intent="reset")
    reset_res = client.post("/oportunidades/corregir", data=_field_map(reset_form), headers=HEADERS)
    assert reset_res.status_code == 303 and "override_notice=reset" in reset_res.headers["location"]
    restored_row = next(r for r in search("", city="Mar del Plata", tracking_db=catalog)["items"] if r["target_id"] == tid)
    assert restored_row["role"] == "Puesto por identificar"
    assert restored_row["override"] == {}
    assert restored_row["override_version"] == 2
    assert tracking.history(tid, db_path=catalog) == hist_before


def test_override_validation_csrf_conflict_and_read_error(env, monkeypatch):
    client, _, catalog, _ = env
    tid = search("reposicion", city="Mar del Plata", tracking_db=catalog)["items"][0]["target_id"]
    page = client.get(f"/buscar?q=reposicion&city=Mar+del+Plata")
    form = _find_form(page.text, "/oportunidades/corregir", target_id=tid, intent="save")

    # CSRF & cross-origin rejected
    bad_csrf = {**_field_map(form), "csrf": ["wrong"]}
    assert client.post("/oportunidades/corregir", data=bad_csrf, headers=HEADERS).status_code == 403
    assert client.post("/oportunidades/corregir", data=_field_map(form), headers={"Origin": "https://evil.example"}).status_code == 403

    # Invalid ISO date -> 422 styled coastal page, nothing saved
    bad_date = {**_field_map(form), "override_until": ["2027-99-99"]}
    res_422 = client.post("/oportunidades/corregir", data=bad_date, headers=HEADERS)
    assert res_422.status_code == 422
    assert "No se pudo guardar la corrección" in res_422.text
    assert tracking.list_overrides(db_path=catalog) == {}

    # Stale version conflict -> redirect with override_notice=conflict, newer value preserved
    tracking.save_override(tid, {"shift": "Parcial"}, operation_id="op-concurrent", version=0, db_path=catalog)
    conflict = client.post("/oportunidades/corregir", data=_field_map(form), headers=HEADERS)
    assert conflict.status_code == 303
    assert "override_notice=conflict" in conflict.headers["location"]
    assert tracking.list_overrides(db_path=catalog)[tid]["fields"] == {"shift": "Parcial"}
    assert tracking.list_overrides(db_path=catalog)[tid]["version"] == 1

    # Read failure hides override form cleanly and refuses writes without leaking internals
    def boom(**kwargs):
        raise OSError("secret-internal-path")

    monkeypatch.setattr(tracking, "list_overrides", boom)
    broken = client.get("/buscar?q=reposicion&city=Mar+del+Plata")
    assert broken.status_code == 200
    assert "/oportunidades/corregir" not in broken.text
    assert "secret-internal-path" not in broken.text
    assert "No se pudo leer o guardar la corrección local." in broken.text
    post_broken = client.post("/oportunidades/corregir", data=_field_map(form), headers=HEADERS)
    assert post_broken.status_code == 303
    assert "override_notice=read" in post_broken.headers["location"]


def _seed_renamed_cit_notice(store: Store, *, notice_id: int = 22, fp: str = "fp-alias-22"):
    """Seed a CIT notice whose 3.1 title '@' differs from 3.2 corrected title 'Vendedor/a ambulante'."""
    from jobbot.matching import cit_historical_keys, cit_target_key

    text = "Vendedor/a ambulante en zona centro. Enviar CV a ventas@example.test"
    with store.connect() as conn:
        conn.execute(
            """INSERT INTO cit_notices
              (id,fingerprint,text,role,employer,profile,email,phone,whatsapp,address,
               subject,evidence,reason,actionable,historical,discovered)
              VALUES (?, ?, ?, 'Vendedor/a ambulante', 'Tienda Demo', '', 'ventas@example.test', '', 0, '',
                      '', ?, '', 0, 0, 1798383600000000)""",
            (notice_id, fp, text, text),
        )
        conn.execute(
            "INSERT INTO cit_posts VALUES (?, ?, 1798383600000000, 1798383600000000, 1)",
            (str(notice_id), f"https://cit.example.test/{notice_id}"),
        )
        conn.execute("INSERT INTO cit_post_notices VALUES (?, ?, '')", (str(notice_id), notice_id))

    row = {
        "source": "CIT",
        "fingerprint": fp,
        "notice_id": notice_id,
        "url": f"https://cit.example.test/{notice_id}",
        "role": "Vendedor/a ambulante",
        "employer": "Tienda Demo",
        "reference": "",
    }
    canonical_id = cit_target_key(row)
    old_candidates = [
        k for k in cit_historical_keys(dict(row, role="@"))
        if k != canonical_id
    ]
    old_id = old_candidates[0]
    assert old_id != canonical_id
    return canonical_id, old_id


def test_cross_table_discard_old_id_and_canonical_override_do_not_collide(env):
    client, store, catalog, _ = env
    canonical_id, old_id = _seed_renamed_cit_notice(store)

    # Historical 3.1 discard under old_id + 3.2 override under canonical_id (first with data, then reset={})
    tracking.set_discarded(old_id, True, operation_id="op-disc-old", version=0, db_path=catalog)
    tracking.save_override(canonical_id, {"modality": "Remota"}, operation_id="op-ov-canon", version=0, db_path=catalog)

    disc_items = search("", city="Mar del Plata", discarded=True, tracking_db=catalog)["items"]
    match = [r for r in disc_items if r.get("notice_id") == 22]
    assert len(match) == 1
    row = match[0]
    assert row["target_id"] == old_id
    assert row["discarded"] is True
    assert row["discard_available"] is True
    assert row["override_available"] is True
    assert row["override"] == {"modality": "Remota"}
    assert row["override_version"] == 0
    assert row["override_source_target_id"] == canonical_id
    assert row["override_source_version"] == 1

    # Even after reset (fields == {}), target_id must NOT be cleared and notice stays actionable.
    tracking.save_override(canonical_id, {}, operation_id="op-ov-canon-reset", version=1, db_path=catalog)
    disc_after_reset = [
        r for r in search("", city="Mar del Plata", discarded=True, tracking_db=catalog)["items"]
        if r.get("notice_id") == 22
    ]
    assert len(disc_after_reset) == 1
    row_reset = disc_after_reset[0]
    assert row_reset["target_id"] == old_id
    assert row_reset["review"] is False
    assert row_reset["discard_available"] is True
    assert row_reset["override_available"] is True
    assert row_reset["override"] == {}
    assert row_reset["override_source_target_id"] == canonical_id
    assert row_reset["override_source_version"] == 2

    # Edit via rendered form migrates canonical_id (v2) -> old_id (v3) cleanly without duplicate rows
    disc_page = client.get("/buscar?discarded=1")
    ov_form = _find_form(disc_page.text, "/oportunidades/corregir", target_id=old_id, intent="save")
    data = _field_map(ov_form)
    assert data["version"] == ["0"]
    assert data["source_target_id"] == [canonical_id]
    assert data["source_version"] == ["2"]
    data["override_location"] = ["Mar del Plata Sur"]
    res = client.post("/oportunidades/corregir", data=data, headers=HEADERS)
    assert res.status_code == 303 and "override_notice=saved" in res.headers["location"]
    ov_rows = tracking.list_overrides(db_path=catalog)
    assert list(ov_rows.keys()) == [old_id]
    assert ov_rows[old_id]["version"] == 3
    assert ov_rows[old_id]["fields"] == {"location": "Mar del Plata Sur"}
    assert tracking.list_discards(db_path=catalog)[old_id]["discarded"] is True

    # Same-table collision inside jobbot_overrides still flags ambiguity safely
    tracking.save_override(canonical_id, {"shift": "Parcial"}, operation_id="op-ov-same-table", version=0, db_path=catalog)
    collided = [
        r for r in search("", city="Mar del Plata", discarded=True, tracking_db=catalog)["items"]
        if r.get("notice_id") == 22
    ]
    assert len(collided) == 1
    assert collided[0]["target_id"] == ""
    assert collided[0]["review"] is True
    assert collided[0]["override_available"] is False
    assert collided[0]["discard_available"] is False


def test_canonical_tracking_with_historical_override_edit_reset_replay_and_conflicts(env):
    client, store, catalog, _ = env
    canonical_id, old_id = _seed_renamed_cit_notice(store, notice_id=23, fp="fp-alias-23")
    unrelated_tid = search("reposicion", city="Mar del Plata", tracking_db=catalog)["items"][0]["target_id"]
    tracking.save_override(unrelated_tid, {"shift": "Rotativa"}, operation_id="op-unrelated", version=0, db_path=catalog)

    saved_tr = tracking.save_tracking(
        canonical_id,
        {
            "operation_id": "op-tr-canon",
            "kind": "vinculada",
            "employer": "Tienda Demo",
            "role": "Vendedor/a ambulante",
            "state": "guardada",
            "notes": "Seguimiento canónico",
        },
        db_path=catalog,
    )
    hist_before = tracking.history(canonical_id, db_path=catalog)
    tracking.save_override(old_id, {"role": "Vendedor callejero"}, operation_id="op-ov-old-v1", version=0, db_path=catalog)

    # Rendered detail form exposes canonical target_id, target version 0, and alias metadata (old_id v1)
    detail = client.get(f"/oportunidades/detalle?target_id={canonical_id}")
    assert detail.status_code == 200
    assert "Vendedor callejero" in detail.text
    save_form = _find_form(detail.text, "/oportunidades/corregir", target_id=canonical_id, intent="save")
    reset_form = _find_form(detail.text, "/oportunidades/corregir", target_id=canonical_id, intent="reset")
    assert _field_values(save_form, "version") == ["0"]
    assert _field_values(save_form, "source_target_id") == [old_id]
    assert _field_values(save_form, "source_version") == ["1"]

    # Forged source_target_id pointing at an unrelated notice is rejected with 409
    forged = {**_field_map(save_form), "source_target_id": [unrelated_tid], "source_version": ["1"]}
    assert client.post("/oportunidades/corregir", data=forged, headers=HEADERS).status_code == 409
    assert tracking.list_overrides(db_path=catalog)[unrelated_tid]["fields"] == {"shift": "Rotativa"}

    # Stale form without source_target_id must NOT create a duplicate override on canonical_id
    no_alias = {
        k: v for k, v in _field_map(save_form).items()
        if k not in ("source_target_id", "source_version")
    }
    no_alias["operation_id"] = ["op-no-alias-dup"]
    no_alias["override_role"] = ["Duplicado bloqueado"]
    dup_res = client.post("/oportunidades/corregir", data=no_alias, headers=HEADERS)
    assert dup_res.status_code == 303 and "override_notice=conflict" in dup_res.headers["location"]
    assert set(tracking.list_overrides(db_path=catalog).keys()) == {old_id, unrelated_tid}

    # Concurrent update on historical alias old_id (v1 -> v2) causes conflict instead of clobbering
    tracking.save_override(old_id, {"role": "Editado concurrente"}, operation_id="op-ov-old-v2", version=1, db_path=catalog)
    stale_res = client.post("/oportunidades/corregir", data=_field_map(save_form), headers=HEADERS)
    assert stale_res.status_code == 303 and "override_notice=conflict" in stale_res.headers["location"]
    assert tracking.list_overrides(db_path=catalog)[old_id]["fields"] == {"role": "Editado concurrente"}
    assert tracking.list_overrides(db_path=catalog)[old_id]["version"] == 2
    assert canonical_id not in tracking.list_overrides(db_path=catalog)

    # Fresh form migrates old_id (v2) -> canonical_id (v3) cleanly on edit
    detail2 = client.get(f"/oportunidades/detalle?target_id={canonical_id}")
    save_form2 = _find_form(detail2.text, "/oportunidades/corregir", target_id=canonical_id, intent="save")
    edit_payload = _field_map(save_form2)
    edit_payload["override_role"] = ["Promotor/a comercial"]
    edit_res = client.post("/oportunidades/corregir", data=edit_payload, headers=HEADERS)
    assert edit_res.status_code == 303 and "override_notice=saved" in edit_res.headers["location"]
    overrides_now = tracking.list_overrides(db_path=catalog)
    assert canonical_id in overrides_now and old_id not in overrides_now
    assert overrides_now[canonical_id]["version"] == 3
    assert overrides_now[canonical_id]["fields"] == {"role": "Promotor/a comercial"}

    # Exact idempotent replay of the migration operation_id succeeds without conflict or duplicate
    replay_res = client.post("/oportunidades/corregir", data=edit_payload, headers=HEADERS)
    assert replay_res.status_code == 303 and "override_notice=saved" in replay_res.headers["location"]
    assert tracking.list_overrides(db_path=catalog)[canonical_id]["version"] == 3

    # Reload cache preserves migrated override and leaves tracking/history intact
    search_refresh.save(paths()[2], "Web", [], "")
    found = [r for r in search("promotor", city="Mar del Plata", tracking_db=catalog)["items"] if r.get("notice_id") == 23]
    assert len(found) == 1 and found[0]["target_id"] == canonical_id
    assert tracking.list_tracking(db_path=catalog) == [saved_tr]
    assert tracking.history(canonical_id, db_path=catalog) == hist_before

    # Direct reset flow on a fresh historical alias v1 also migrates without conflict
    canonical_b, old_b = _seed_renamed_cit_notice(store, notice_id=24, fp="fp-alias-24")
    tracking.save_tracking(
        canonical_b,
        {
            "operation_id": "op-tr-canon-b",
            "kind": "vinculada",
            "employer": "Tienda Demo",
            "role": "Vendedor/a ambulante",
            "state": "revisada",
        },
        db_path=catalog,
    )
    hist_b = tracking.history(canonical_b, db_path=catalog)
    tracking.save_override(old_b, {"role": "Alias previo"}, operation_id="op-ov-old-b", version=0, db_path=catalog)
    detail_b = client.get(f"/oportunidades/detalle?target_id={canonical_b}")
    reset_b = _find_form(detail_b.text, "/oportunidades/corregir", target_id=canonical_b, intent="reset")
    reset_b_res = client.post("/oportunidades/corregir", data=_field_map(reset_b), headers=HEADERS)
    assert reset_b_res.status_code == 303 and "override_notice=reset" in reset_b_res.headers["location"]
    ov_b = tracking.list_overrides(db_path=catalog)
    assert canonical_b in ov_b and old_b not in ov_b
    assert ov_b[canonical_b]["fields"] == {}
    assert ov_b[canonical_b]["version"] == 2
    row_b = next(r for r in search("", city="Mar del Plata", tracking_db=catalog)["items"] if r["target_id"] == canonical_b)
    assert row_b["role"] == "Vendedor/a ambulante"
    assert tracking.history(canonical_b, db_path=catalog) == hist_b


def test_overridden_modality_governs_search_filter(env):
    _, _, catalog, _ = env
    # Seed a Web listing with origin modality "Presencial"
    web_rows = [
        listing(
            "Web",
            {
                "role": "Asistente administrativo",
                "employer": "Oficina Demo",
                "location": "Mar del Plata",
                "modality": "Presencial",
                "evidence": "Modalidad presencial en oficina.",
                "published": "2026-12-27",
            },
            url="https://web.example.test/asistente",
        )
    ]
    search_refresh.save(paths()[2], "Web", web_rows, "")
    tid = search("asistente", city="Mar del Plata", modality="Presencial", tracking_db=catalog)["items"][0]["target_id"]

    # Override modality Presencial -> Remota
    tracking.save_override(tid, {"modality": "Remota"}, operation_id="op-mod-remota", version=0, db_path=catalog)
    remote = search("asistente", city="Mar del Plata", modality="Remota", tracking_db=catalog)["items"]
    assert len(remote) == 1
    assert remote[0]["target_id"] == tid
    assert remote[0]["modality"] == "Remota"
    assert remote[0]["origins"][0]["modality"] == "Presencial"
    assert search("asistente", city="Mar del Plata", modality="Presencial", tracking_db=catalog)["items"] == []

    # After reset, original modality governs again
    tracking.save_override(tid, {}, operation_id="op-mod-reset", version=1, db_path=catalog)
    assert search("asistente", city="Mar del Plata", modality="Remota", tracking_db=catalog)["items"] == []
    presencial = search("asistente", city="Mar del Plata", modality="Presencial", tracking_db=catalog)["items"]
    assert len(presencial) == 1 and presencial[0]["target_id"] == tid


def test_multi_fingerprint_cross_table_discard_and_override():
    from jobbot.matching import cit_historical_keys, cit_target_key, reconcile_cit_targets

    item_a = {
        "source": "CIT",
        "fingerprint": "fp-multi-cross",
        "notice_id": 31,
        "url": "https://cit.example.test/31",
        "role": "Vendedor/a ambulante",
        "original_roles": ["Vendedor"],
        "employer": "Costa Multi",
        "reference": "",
    }
    item_b = {
        "source": "CIT",
        "fingerprint": "fp-multi-cross",
        "notice_id": 32,
        "url": "https://cit.example.test/32",
        "role": "Enfermera",
        "employer": "Costa Multi",
        "reference": "",
    }
    canon_a = cit_target_key(item_a, multi_fingerprints={"fp-multi-cross"})
    canon_b = cit_target_key(item_b, multi_fingerprints={"fp-multi-cross"})
    old_a = [k for k in cit_historical_keys(dict(item_a, role="Vendedor")) if k != canon_a][0]
    # Unambiguous: item_b tracked at canon_b, item_a has discard at old_a and override at canon_a.
    plan = reconcile_cit_targets(
        [item_a, item_b],
        known_records={canon_b: {"target_id": canon_b, "role": "Enfermera"}},
        extra_known_ids={old_a},
        extra_known_id_sets=({canon_a},),
    )
    assert 0 not in plan.ambiguous_indices
    assert plan.target_ids[0] == old_a
    assert plan.target_ids[1] == canon_b
    assert not plan.conflicts
