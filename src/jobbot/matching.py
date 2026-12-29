"""Claves de avisos. Ningún dato de contacto sirve de identidad."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import json
import re
from typing import Any
import unicodedata
from urllib.parse import urlsplit

_LEGACY_OCR_NOISE_ROLES = ("@", "£", "|", "-", ".")


def fold(value: str) -> str:
    decomposed = unicodedata.normalize("NFD", value.casefold())
    return " ".join(
        "".join(c for c in decomposed if not unicodedata.combining(c)).split()
    )


def role_key(value: str) -> str:
    value = fold(value)
    return re.sub(r"\b(cajer[oa]s?|cajas?)\b", "caja", value)


def meaningful_role(value: str) -> bool:
    """True when the extracted title has alphabetic content (not OCR noise like '@' or '£')."""
    return fold(value) != "puesto por identificar" and any(char.isalpha() for char in fold(value))


def reference_key(value: str) -> str:
    # Keep punctuation and leading zeroes significant. Only ignore spacing
    # around internal hyphens, without rewriting the source evidence.
    value = re.sub(r"(?<=\w)\s*-\s*(?=\w)", "-", value)
    return (
        "" if value in ("s/n", "n/a", "sin referencia", "sin informar", "-") else value
    )


def employer_key(value: str) -> str:
    return (
        ""
        if value in ("empresa", "confidencial", "sin informar", "n/a", "-")
        else value
    )


def identity(item: Mapping[str, Any]) -> tuple[str, str, str]:
    return (
        employer_key(fold(item["employer"])),
        role_key(item["role"]),
        reference_key(fold(item["reference"])),
    )


def matches(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    key = identity(left)
    if not all(key) or key != identity(right):
        return False
    return all(
        not left.get(field) or not right.get(field) or fold(left[field]) == fold(right[field])
        for field in ("location", "shift", "modality")
    )


def _digest(prefix: str, key: tuple[Any, ...]) -> str:
    payload = json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode()
    return prefix + sha256(payload).hexdigest()[:32]


def _dimensions(item: Mapping[str, Any]) -> tuple[str, str, str]:
    return tuple(fold(item.get(field, "")) for field in ("location", "shift", "modality"))  # type: ignore[return-value]


def _slot_signature(item: Mapping[str, Any]) -> tuple[str, str, tuple[str, str, str]]:
    _, role, reference = identity(item)
    return (role, reference, _dimensions(item))


def target_key(
    item: Mapping[str, Any],
    *,
    stable_cit: bool = False,
    multi_notice: bool = False,
    same_role_multi: bool = False,
) -> str:
    """Stable, namespaced ID based on observable origin identity.

    With ``stable_cit=False`` (default until search/tracking integration is activated),
    preserves exact 3.1/3.1.1 hashes. With ``stable_cit=True``, single-notice CIT
    assets derive a title-invariant ID while multi-notice CIT assets stay disambiguated.
    """
    url = item["url"]
    source = item["source"]
    employer, role, reference = identity(item)
    host = (urlsplit(url).hostname or "") if url else ""
    if not role:
        if not employer:
            return ""
        key: tuple[Any, ...] = (
            "empresa",
            employer,
            item.get("catalog_key") or host or fold(item["location"]),
        )
        return _digest("emp-", key)

    fp = item.get("fingerprint") or ""
    dimensions = _dimensions(item)
    if source == "CIT" and fp:
        if same_role_multi:
            return _digest("vac-", ("cit-branch", fp, employer, role, reference, dimensions))
        if stable_cit and not multi_notice:
            return _digest("vac-", ("cit-asset", fp))
        return _digest("vac-", ("cit", fp, role))

    if source == "CIT" and item.get("notice_id"):
        if stable_cit and not multi_notice:
            return _digest("vac-", ("cit-notice", url, item["notice_id"], item["evidence"]))
        # A numeric ID is local to a CIT store and can be reused.
        key = ("cit-legacy", url, item["notice_id"], employer, role, reference, dimensions, item["evidence"])
    elif source != "CIT" and reference and employer and host:
        key = ("referencia", host, employer, role, reference, dimensions)
    elif url:
        key = (source, url, employer, role, reference, dimensions, item["evidence"], item["published"])
    else:
        return ""
    return _digest("vac-", key)


def _compatible_cit_roles(left: str, right: str) -> bool:
    if left == right:
        return True
    # A generic OCR heading can be refined into a specific sales position.
    generic = {"vendedor", "vendedora", "vendedores", "vendedoras", "vendedor/a", "vendedores/as"}
    return (left in generic and right.split(" ", 1)[0] in generic) or (
        right in generic and left.split(" ", 1)[0] in generic
    )


def _classify_cit_fingerprints(
    *collections: Iterable[Mapping[str, Any]],
) -> tuple[set[str], set[tuple[str, str]]]:
    multi: set[str] = set()
    same_role_multi: set[tuple[str, str]] = set()
    slots = defaultdict(lambda: defaultdict(set))
    for collection_index, collection in enumerate(collections):
        for item in collection:
            fp = item.get("fingerprint")
            if item.get("source") == "CIT" and fp and meaningful_role(item.get("role") or ""):
                employer, role, reference = identity(item)
                slot = (role, employer, reference, *_dimensions(item))
                stamp = (collection_index, item.get("published"), item.get("detected"))
                slots[fp][slot].add(stamp)
    for fp, observations in slots.items():
        prior = []
        for slot, stamps in observations.items():
            for other, other_stamps in prior:
                role, old_role = slot[0], other[0]
                simultaneous = role != old_role and not stamps.isdisjoint(other_stamps)
                if simultaneous or not _compatible_cit_roles(role, old_role) or any(
                    new and old and new != old for new, old in zip(slot[1:], other[1:])
                ):
                    multi.add(fp)
                    if role == old_role:
                        same_role_multi.add((fp, role))
            prior.append((slot, stamps))
    return multi, same_role_multi


def cit_asset_keys(
    items: Sequence[Mapping[str, Any]], *,
    collections: Sequence[Iterable[Mapping[str, Any]]],
) -> list[str]:
    """Comparable fingerprint slots for joining local and cached observations."""
    multi, branches = _classify_cit_fingerprints(*collections)
    return [
        cit_target_key(item, multi_fingerprints=multi, same_role_multi=branches)
        if item.get("source") == "CIT" and item.get("fingerprint") else ""
        for item in items
    ]


def cit_multi_fingerprints(*collections: Iterable[Mapping[str, Any]]) -> set[str]:
    """Return CIT fingerprints that emit >1 distinct vacancy in one active snapshot."""
    multi, _ = _classify_cit_fingerprints(*collections)
    return multi


def cit_target_key(
    item: Mapping[str, Any],
    *,
    multi_fingerprints: Collection[str] = (),
    same_role_multi: Collection[tuple[str, str]] = (),
) -> str:
    """Canonical JobBot 3.2 ID: title-invariant for single-notice CIT, distinct for multi-notice."""
    fp = item.get("fingerprint") or ""
    role = role_key(item.get("role") or "")
    is_multi = bool(item.get("source") == "CIT" and fp and fp in multi_fingerprints)
    is_same_role = bool(is_multi and (fp, role) in same_role_multi)
    return target_key(
        item,
        stable_cit=True,
        multi_notice=is_multi,
        same_role_multi=is_same_role,
    )


def cit_historical_keys(
    item: Mapping[str, Any],
    *,
    historical_roles: Iterable[str] = (),
    legacy_items: Iterable[Mapping[str, Any]] = (),
) -> list[str]:
    """Ordered 3.1/3.1.1 historical IDs that could have been persisted for this CIT item."""
    if item.get("source") != "CIT" or not role_key(item.get("role") or ""):
        return []
    candidates: list[str] = []

    def add(value: str) -> None:
        if value and value not in candidates:
            candidates.append(value)

    add(target_key(item, stable_cit=False))
    fp = item.get("fingerprint") or ""
    notice_id = item.get("notice_id")
    for old_role in historical_roles:
        normalized_role = role_key(old_role)
        if not normalized_role:
            continue
        if fp:
            add(_digest("vac-", ("cit", fp, normalized_role)))
        elif notice_id:
            synthetic_old = dict(item, role=old_role)
            add(target_key(synthetic_old, stable_cit=False))
    for old_item in legacy_items:
        if old_item.get("source") == "CIT" and role_key(old_item.get("role") or ""):
            add(target_key(old_item, stable_cit=False))
    return candidates


def cit_candidate_keys(
    item: Mapping[str, Any],
    *,
    multi_fingerprints: Collection[str] = (),
    historical_roles: Iterable[str] = (),
    legacy_items: Iterable[Mapping[str, Any]] = (),
) -> list[str]:
    """Canonical 3.2 ID followed by all deterministic 3.1/3.1.1 historical alias IDs."""
    canonical = cit_target_key(item, multi_fingerprints=multi_fingerprints)
    if not canonical:
        return []
    result = [canonical]
    for legacy in cit_historical_keys(
        item,
        historical_roles=historical_roles,
        legacy_items=legacy_items,
    ):
        if legacy not in result:
            result.append(legacy)
    return result


@dataclass(frozen=True, slots=True)
class CitReconciliation:
    """Deterministic resolution and migration plan between 3.1 historical IDs and 3.2 canonical IDs."""

    target_ids: tuple[str, ...]
    canonical_ids: tuple[str, ...]
    historical_matches: tuple[str, ...]
    multi_fingerprints: frozenset[str]
    ambiguous_indices: frozenset[int]
    aliases_by_canonical: dict[str, tuple[str, ...]]
    canonical_by_alias: dict[str, str]
    migrations: dict[str, str]
    conflicts: frozenset[str]


def reconcile_cit_targets(
    items: Sequence[Mapping[str, Any]],
    known_records: Mapping[str, Any] | None = None,
    *,
    collections: Sequence[Iterable[Mapping[str, Any]]] | None = None,
    historical_roles_by_fp: Mapping[str, Iterable[str]] | None = None,
    history_roles_by_id: Mapping[str, Iterable[str]] | None = None,
    extra_known_ids: Collection[str] = (),
    extra_known_id_sets: Sequence[Collection[str]] = (),
) -> CitReconciliation:
    """Resolve CIT items against persisted tracking/discard/override IDs without merging distinct notices.

    - Single-notice CIT fingerprints get a title-invariant canonical ID (``cit-asset``) and
      recover their 3.1 ``("cit", fp, old_role)`` record even after ``@`` -> ``Vendedor/a ambulante``.
    - Multi-notice CIT fingerprints keep distinct role-scoped IDs; if exactly one role on the
      asset changed title and one historical record for that fingerprint is unclaimed, it binds
      1-to-1; if multiple roles changed simultaneously on the same fingerprint, it flags
      ambiguity instead of guessing.
    - Never emits a migration that collides with an existing row in the same store.
      Separate stores (tracking, ``extra_known_ids``, and each entry of ``extra_known_id_sets``)
      are checked independently so cross-table records never trigger false collisions.
    """
    records = known_records or {}
    primary_ids = set(records.keys())
    extra_ids = set(extra_known_ids)
    decision_known_ids = primary_ids | extra_ids
    secondary_sets = [extra_ids] if extra_ids else []
    for extra_set in extra_known_id_sets:
        materialized = set(extra_set)
        if materialized:
            secondary_sets.append(materialized)
    all_known_ids = set(primary_ids)
    for id_set in secondary_sets:
        all_known_ids.update(id_set)

    source_collections: Sequence[Iterable[Mapping[str, Any]]] = (
        collections if collections is not None else (items,)
    )
    raw_multi, same_role_multi = _classify_cit_fingerprints(*source_collections)
    multi_fps = frozenset(raw_multi)

    observed_roles_by_fp: dict[str, list[str]] = defaultdict(list)
    for col in (*source_collections, items):
        for entry in col:
            if entry.get("source") == "CIT" and entry.get("fingerprint") and entry.get("role"):
                fp = str(entry["fingerprint"])
                role_val = str(entry["role"])
                for role in (role_val, *entry.get("original_roles", ())):
                    if role and role not in observed_roles_by_fp[fp]:
                        observed_roles_by_fp[fp].append(role)
    if historical_roles_by_fp:
        for fp, roles in historical_roles_by_fp.items():
            for role_val in roles:
                if role_val and role_val not in observed_roles_by_fp[fp]:
                    observed_roles_by_fp[fp].append(role_val)

    def record_roles(tid: str) -> list[str]:
        found: list[str] = []
        rec = records.get(tid)
        if isinstance(rec, Mapping) and isinstance(rec.get("role"), str) and rec["role"]:
            found.append(rec["role"])
        if history_roles_by_id and tid in history_roles_by_id:
            for hist_role in history_roles_by_id[tid]:
                if isinstance(hist_role, str) and hist_role and hist_role not in found:
                    found.append(hist_role)
        return found

    def proven_historical_ids_for_item(item: Mapping[str, Any]) -> list[str]:
        fp = item.get("fingerprint") or ""
        extra_roles = list(observed_roles_by_fp.get(fp, ())) if fp else []
        extra_roles.extend(_LEGACY_OCR_NOISE_ROLES)
        direct_candidates = cit_historical_keys(item, historical_roles=extra_roles)
        matched = [cid for cid in direct_candidates if cid in all_known_ids]
        for tid in sorted(all_known_ids):
            if not tid.startswith("vac-") or tid in matched:
                continue
            for r_val in record_roles(tid):
                norm = role_key(r_val)
                if not norm:
                    continue
                if fp and _digest("vac-", ("cit", fp, norm)) == tid:
                    matched.append(tid)
                    break
                if not fp and item.get("notice_id"):
                    rec = records.get(tid)
                    emp_candidates = [item.get("employer", "")]
                    if isinstance(rec, Mapping) and isinstance(rec.get("employer"), str):
                        if rec["employer"] not in emp_candidates:
                            emp_candidates.append(rec["employer"])
                    if any(
                        target_key(dict(item, role=r_val, employer=emp_val), stable_cit=False) == tid
                        for emp_val in emp_candidates
                    ):
                        matched.append(tid)
                        break
        return matched

    canonical_list = [
        cit_target_key(item, multi_fingerprints=multi_fps, same_role_multi=same_role_multi)
        if item.get("source") == "CIT" and role_key(item.get("role") or "")
        else target_key(item, stable_cit=False)
        for item in items
    ]
    resolved_list = list(canonical_list)
    hist_match_list = [""] * len(items)
    ambiguous: set[int] = set()
    aliases_by_canonical: dict[str, list[str]] = defaultdict(list)
    migrations: dict[str, str] = {}
    conflicts: set[str] = set()

    def register_alias(canonical: str, alias: str) -> None:
        if canonical and alias and alias != canonical and alias not in aliases_by_canonical[canonical]:
            aliases_by_canonical[canonical].append(alias)

    def has_store_collision(old_id: str, new_id: str) -> bool:
        if old_id in primary_ids and new_id in primary_ids:
            return True
        return any(old_id in id_set and new_id in id_set for id_set in secondary_sets)

    # Group CIT vacancy indices by scope: fingerprint when present, else (notice_id, url) or index.
    by_fp_indices: dict[str, list[int]] = defaultdict(list)
    legacy_cit_indices: list[int] = []
    for idx, item in enumerate(items):
        if item.get("source") != "CIT" or not canonical_list[idx].startswith("vac-"):
            continue
        fp = item.get("fingerprint") or ""
        if fp:
            by_fp_indices[fp].append(idx)
        else:
            legacy_cit_indices.append(idx)

    # 1. Resolve fingerprinted CIT items (both single-notice and multi-notice assets).
    for fp, indices in by_fp_indices.items():
        for idx in indices:
            extra_roles = list(observed_roles_by_fp.get(fp, ()))
            if fp not in multi_fps:
                extra_roles.extend(_LEGACY_OCR_NOISE_ROLES)
            for h_key in cit_historical_keys(
                items[idx],
                historical_roles=extra_roles,
            ):
                if fp not in multi_fps or h_key == target_key(items[idx], stable_cit=False):
                    register_alias(canonical_list[idx], h_key)

        if fp not in multi_fps:
            # All indices for a single-notice fp share the same canonicalcit-asset key.
            canonical = canonical_list[indices[0]]
            matched_old: list[str] = []
            for idx in indices:
                for tid in proven_historical_ids_for_item(items[idx]):
                    if tid != canonical and tid not in matched_old:
                        matched_old.append(tid)
            for tid in matched_old:
                register_alias(canonical, tid)

            if len(matched_old) > 1:
                conflicts.update(matched_old)
                ambiguous.update(indices)
                for idx in indices:
                    resolved_list[idx] = ""
            elif len(matched_old) == 1:
                old_id = matched_old[0]
                if has_store_collision(old_id, canonical):
                    conflicts.add(old_id)
                    ambiguous.update(indices)
                    for idx in indices:
                        resolved_list[idx] = ""
                else:
                    migrations[old_id] = canonical
                    effective = canonical if canonical in decision_known_ids else old_id
                    for idx in indices:
                        hist_match_list[idx] = old_id
                        resolved_list[idx] = effective
        else:
            # Multi-notice fingerprint: group indices by their distinct role-scoped canonical ID.
            by_canonical: dict[str, list[int]] = defaultdict(list)
            for idx in indices:
                by_canonical[canonical_list[idx]].append(idx)

            all_fp_known: list[str] = []
            for idx in indices:
                for tid in proven_historical_ids_for_item(items[idx]):
                    if tid not in all_fp_known:
                        all_fp_known.append(tid)

            claimed: set[str] = set()
            unmatched_canonicals: list[str] = []
            for canonical, c_indices in by_canonical.items():
                if canonical in all_known_ids:
                    claimed.add(canonical)
                    if canonical in decision_known_ids:
                        for idx in c_indices:
                            hist_match_list[idx] = canonical
                            resolved_list[idx] = canonical
                    else:
                        unmatched_canonicals.append(canonical)
                else:
                    unmatched_canonicals.append(canonical)

            unclaimed_known = [tid for tid in all_fp_known if tid not in claimed]
            if len(unmatched_canonicals) == 1 and len(unclaimed_known) == 1:
                canonical = unmatched_canonicals[0]
                old_id = unclaimed_known[0]
                register_alias(canonical, old_id)
                if has_store_collision(old_id, canonical):
                    conflicts.add(old_id)
                    ambiguous.update(by_canonical[canonical])
                    for idx in by_canonical[canonical]:
                        resolved_list[idx] = ""
                else:
                    migrations[old_id] = canonical
                    for idx in by_canonical[canonical]:
                        hist_match_list[idx] = old_id
                        resolved_list[idx] = old_id
            elif len(unmatched_canonicals) >= 1 and len(unclaimed_known) >= 1:
                # Ambiguous multi-role rename on the same fingerprint: never cross-assign.
                conflicts.update(unclaimed_known)
                for canonical in unmatched_canonicals:
                    ambiguous.update(by_canonical[canonical])

    # 2. Resolve legacy CIT items without fingerprint (notice_id-scoped or URL-scoped).
    by_legacy_canonical: dict[str, list[int]] = defaultdict(list)
    for idx in legacy_cit_indices:
        by_legacy_canonical[canonical_list[idx]].append(idx)

    for canonical, indices in by_legacy_canonical.items():
        matched_old = []
        for idx in indices:
            for h_key in cit_historical_keys(items[idx]):
                register_alias(canonical, h_key)
            for tid in proven_historical_ids_for_item(items[idx]):
                if tid != canonical and tid not in matched_old:
                    matched_old.append(tid)
                    register_alias(canonical, tid)
        if len(matched_old) > 1:
            conflicts.update(matched_old)
            ambiguous.update(indices)
            for idx in indices:
                resolved_list[idx] = ""
        elif len(matched_old) == 1:
            old_id = matched_old[0]
            if has_store_collision(old_id, canonical):
                conflicts.add(old_id)
                ambiguous.update(indices)
                for idx in indices:
                    resolved_list[idx] = ""
            else:
                migrations[old_id] = canonical
                effective = canonical if canonical in decision_known_ids else old_id
                for idx in indices:
                    hist_match_list[idx] = old_id
                    resolved_list[idx] = effective

    frozen_aliases = {k: tuple(v) for k, v in aliases_by_canonical.items() if v}
    canonical_by_alias: dict[str, str] = {}
    alias_collisions: set[str] = set()
    for canonical, aliases in frozen_aliases.items():
        for alias in aliases:
            if alias in canonical_by_alias and canonical_by_alias[alias] != canonical:
                alias_collisions.add(alias)
            else:
                canonical_by_alias[alias] = canonical
    for alias in alias_collisions:
        canonical_by_alias.pop(alias, None)

    return CitReconciliation(
        target_ids=tuple(resolved_list),
        canonical_ids=tuple(canonical_list),
        historical_matches=tuple(hist_match_list),
        multi_fingerprints=multi_fps,
        ambiguous_indices=frozenset(ambiguous),
        aliases_by_canonical=frozen_aliases,
        canonical_by_alias=canonical_by_alias,
        migrations=migrations,
        conflicts=frozenset(conflicts),
    )


def resolve_historical_target_id(
    target_id: str,
    reconciliation: CitReconciliation,
    *,
    prefer_existing: Collection[str] = (),
) -> str:
    """Resolve a requested historical or canonical ID to the active stored target_id."""
    if not target_id:
        return ""
    if target_id in prefer_existing:
        return target_id
    canonical = reconciliation.canonical_by_alias.get(target_id, target_id)
    if canonical in prefer_existing:
        return canonical
    for alias in reconciliation.aliases_by_canonical.get(canonical, ()):
        if alias in prefer_existing:
            return alias
    return canonical


def retain_cit_entries(
    entries: Sequence[Mapping[str, Any]],
    older: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Retain earlier CIT publication dates across title fixes without keeping stale '@' cards."""
    multi_fps, same_role_multi = _classify_cit_fingerprints(entries, older)
    retained = [dict(item) for item in entries]
    single_new_by_fp = defaultdict(list)
    for item in retained:
        if item.get("source") == "CIT" and item.get("fingerprint") and item["fingerprint"] not in multi_fps:
            single_new_by_fp[str(item["fingerprint"])].append(item)

    def observation(entry: Mapping[str, Any]) -> tuple[str, str, str]:
        return (
            cit_target_key(entry, multi_fingerprints=multi_fps, same_role_multi=same_role_multi),
            str(entry.get("url") or ""),
            str(entry.get("published") or ""),
        )

    seen = {observation(item): item for item in retained}
    for prev in older:
        if not prev.get("role"):
            continue
        candidate = dict(prev)
        fp = str(candidate.get("fingerprint") or "")
        if candidate.get("source") == "CIT" and fp and fp in single_new_by_fp:
            # Align older edition's title so same-(url,published) is dropped and
            # earlier reposts keep first_published without duplicating '@' as a separate role.
            replacements = single_new_by_fp[fp]
            replacement = max(replacements, key=lambda item: (
                meaningful_role(item["role"]), item.get("published", ""), item.get("detected", ""),
            ))
            old_roles = [*candidate.get("original_roles", ()), candidate["role"]]
            for current in replacements:
                current["original_roles"] = list(dict.fromkeys([
                    *current.get("original_roles", ()), current["role"], *old_roles,
                ]))
                if not meaningful_role(current["role"]) and meaningful_role(candidate["role"]):
                    current["role"] = candidate["role"]
            if meaningful_role(replacement["role"]):
                candidate["role"] = replacement["role"]
            candidate["original_roles"] = list(dict.fromkeys(old_roles))
        obs = observation(candidate)
        if not obs[0]:
            continue
        if obs in seen:
            current = seen[obs]
            detection_dates = [stamp for stamp in (current.get("detected"), candidate.get("detected")) if stamp]
            if detection_dates:
                current["detected"] = min(detection_dates)
        else:
            seen[obs] = candidate
            retained.append(candidate)
    return retained
