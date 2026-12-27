from jobbot.search import listing, search
from jobbot.search_refresh import save


def test_stored_ocr_read_model(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.db"))
    cache = tmp_path / "jobbot-search.sqlite"
    evidence = (
        "BUSCAMOS @ | VENDEDORES/AS T Para venta ambulante de budines artesanales y chipa. "
        "REQUISITOS: Ser mayor de 18 años. Responsabilidad y buena predisposición. "
        "Buen trato con el público. Horario: de 8 a 16. Enviar CV a demo@example.com"
    )
    rows = [
        dict(listing("CIT", {"role": role, "text": content}, url="https://example.org/" + fp),
             fingerprint=fp)
        for role, content, fp in [("@", evidence, "one"), ("£", "£", "two")]
    ]
    save(cache, "CIT", rows, "")
    before = cache.read_bytes()
    result = search(q="ambulante")["items"]
    assert len(result) == 1
    row = result[0]
    assert row["role"] == "Vendedor/a ambulante"
    assert row["score"] is None and not row["score_blocked"]
    assert row["origins"][0]["requirements"] == [
        "Ser mayor de 18 años", "Responsabilidad y buena predisposición", "Buen trato con el público"
    ]
    assert row["conditions"] == ["Horario: de 8 a 16"]
    assert search(q="por identificar")["items"][0]["score"] is None
    assert cache.read_bytes() == before
