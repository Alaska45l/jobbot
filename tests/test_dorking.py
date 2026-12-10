"""Dorking query tests."""

from jobbot.core.orchestrator import DORK_ZONA_DEFAULT, _construir_query_dork


def test_dorking_query_targets_mar_del_plata() -> None:
    query = _construir_query_dork("software house", zona=DORK_ZONA_DEFAULT)
    assert '"Mar del Plata"' in query
    assert '"software house"' in query


def test_domain_normalization_collapses_www_without_truncating_company():
    from jobbot.utils.domain import extract_domain, normalize_http_url

    assert extract_domain("HTTPS://WWW.Workshop.com.ar/rrhh") == "workshop.com.ar"
    assert extract_domain("watt.com.ar") == "watt.com.ar"
    assert normalize_http_url("workshop.com.ar/sumáte#envia") == "https://workshop.com.ar/sum%C3%A1te"
