from __future__ import annotations

import asyncio
import http.client
import json
import socket
from threading import Event
from time import monotonic
from urllib.parse import urlsplit

import pytest

from jobbot.db import manager as db
from jobbot.scraper import EstadoSitio, obtener_sitio, procesar_dominio
from jobbot.scraper import navigation

HOST = "workshop.com.ar"


def response(status=200, body="", *, location=None, mime="text/html; charset=utf-8"):
    headers = http.client.HTTPMessage()
    headers["Content-Type"] = mime
    if location:
        headers["Location"] = location
    return navigation.Respuesta(status, headers, body.encode())


@pytest.fixture
def transport(monkeypatch):
    routes = {}
    requests = []

    def fetch(url, *, deadline, limit, robots=False):
        requests.append(url)
        return routes[url]

    monkeypatch.setattr(navigation, "_request", fetch)
    monkeypatch.setattr(navigation, "REQUEST_INTERVAL_S", 0.0)
    return routes, requests


def test_static_home_requires_two_requests_and_no_guessed_paths(transport):
    routes, requests = transport
    base = f"https://{HOST}"
    routes[f"{base}/robots.txt"] = response(404)
    routes[f"{base}/"] = response(body="<main>Servicios de Mar del Plata</main>")

    site = asyncio.run(obtener_sitio(HOST))

    assert site.estado == EstadoSitio.OK
    assert "Mar del Plata" in site.html
    assert requests == [f"{base}/robots.txt", f"{base}/"]


def test_priority_links_respect_robots_for_each_origin_and_path(transport):
    routes, requests = transport
    base = f"https://{HOST}"
    alias = f"https://www.{HOST}"
    routes[f"{base}/robots.txt"] = response(404)
    routes[f"{base}/"] = response(301, location=f"{alias}/")
    routes[f"{alias}/robots.txt"] = response(body=(
        "User-agent: *\nDisallow: /\n"
        "User-agent: JobBot\nDisallow: /equipo*\nDisallow: /empleos/\n"
        "Allow: /empleos/actuales$"
    ), mime="text/plain")
    routes[f"{alias}/"] = response(body="""<main>
        <a href="/equipo">Equipo</a>
        <a href="/empleos/historico">Empleos</a>
        <a href="/contacto">Contacto</a>
        <a href="/empleos/actuales">Empleos</a>
        </main>""")
    routes[f"{alias}/empleos/actuales"] = response(body="<main>Buscamos recepcionista</main>")
    routes[f"{alias}/contacto"] = response(body="<main>Nuestros datos</main>")

    site = asyncio.run(obtener_sitio(HOST))

    assert [url for url, _ in site.paginas] == [f"{alias}/", f"{alias}/empleos/actuales", f"{alias}/contacto"]
    assert requests == [f"{base}/robots.txt", f"{base}/", f"{alias}/robots.txt", *[url for url, _ in site.paginas]]


@pytest.mark.parametrize(("robots_status", "expected"), [(503, EstadoSitio.INACCESIBLE), (429, EstadoSitio.BLOQUEADO)])
def test_unavailable_or_limited_robots_stops_before_content(transport, robots_status, expected):
    routes, requests = transport
    base = f"https://{HOST}"
    routes[f"{base}/robots.txt"] = response(robots_status)

    site = asyncio.run(obtener_sitio(HOST, inicio=f"{base}/empleos"))

    assert site.estado == expected
    assert requests == [f"{base}/robots.txt"]


def test_http_reader_uses_standard_wire_format_without_external_network(monkeypatch):
    client, server = socket.socketpair()
    monkeypatch.setattr(navigation, "_abrir_socket", lambda *_: client)
    with server:
        server.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 9\r\n\r\n<h1></h1>")
        result = navigation._request(f"http://{HOST}/empleos", deadline=monotonic()+1, limit=128)
        wire = server.recv(1024)
    assert result.body == b"<h1></h1>"
    assert wire.startswith(b"GET /empleos HTTP/1.1\r\n")
    assert b"User-Agent: JobBot" in wire


def test_interrupted_http_read_discards_partial_content(monkeypatch):
    client, server = socket.socketpair()
    monkeypatch.setattr(navigation, "_abrir_socket", lambda *_: client)
    with server:
        server.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 100\r\n\r\n<h1>")
        server.shutdown(socket.SHUT_WR)
        with pytest.raises(http.client.IncompleteRead):
            navigation._request(f"http://{HOST}/", deadline=monotonic()+1, limit=128)


def test_joined_crawl_scoring_and_sqlite_preserve_source_and_skip_reanalysis(tmp_path, transport):
    routes, requests = transport
    base = f"https://{HOST}"
    routes[f"{base}/robots.txt"] = response(404)
    routes[f"{base}/empleos"] = response(body=(
        f'<main><h1>Buscamos recepcionista de hotel en Mar del Plata</h1>'
        f'<a href="mailto:rrhh@{HOST}">Enviar CV</a></main>'
    ))
    routes[f"{base}/"] = response(body='<main>Operamos un hotel en Mar del Plata</main>')

    with db.usar_base(tmp_path / "prueba.sqlite"):
        db.init_db()
        empresa_id = db.upsert_empresa(
            "Hotel del Puerto", HOST, rubro="hotel", es_seed=True, origen_url=f"{base}/empleos",
        )
        result = asyncio.run(procesar_dominio(HOST))
        assert result and result.contactos[0].valor == f"rrhh@{HOST}"
        row = db.get_empresa_by_dominio(HOST)
        assert row["id"] == empresa_id
        assert row["nombre"] == "Hotel del Puerto"
        assert row["rubro"] == "hotel"
        assert row["estado_scraping"] == "ok"
        assert json.loads(row["evidencia_scraping"])["paginas"] == [f"{base}/empleos", f"{base}/"]
        assert db.get_contactos_by_empresa(empresa_id)[0]["email_o_link"] == f"rrhh@{HOST}"
        assert asyncio.run(procesar_dominio(HOST)) is None

    assert [urlsplit(url).path for url in requests] == ["/robots.txt", "/empleos", "/"]


def test_cancel_signals_current_crawl_to_stop(monkeypatch):
    import jobbot.scraper.engine as scraper_engine

    async def scenario():
        loop = asyncio.get_running_loop()
        initiated = asyncio.Event()
        interrupted = asyncio.Event()

        def collect(url, start, stop: Event):
            loop.call_soon_threadsafe(initiated.set)
            if stop.wait(2):
                loop.call_soon_threadsafe(interrupted.set)
            return scraper_engine.Sitio(EstadoSitio.INACCESIBLE)

        monkeypatch.setattr(scraper_engine, "_recoger_sitio", collect)
        task = asyncio.create_task(obtener_sitio(HOST))
        await asyncio.wait_for(initiated.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(interrupted.wait(), 1)

    asyncio.run(scenario())
