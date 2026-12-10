import argparse
import asyncio

import pytest

from jobbot.core import orchestrator


def test_worker_failure_cancels_blocked_producer(monkeypatch):
    async def scenario():
        full = asyncio.Event()
        stopped = asyncio.Event()
        monkeypatch.setattr(orchestrator, "QUEUE_MAXSIZE", 1)

        async def producer(publish):
            try:
                await publish("primera.com.ar")
                await publish("segunda.com.ar")
                full.set()
                await publish("tercera.com.ar")
            finally:
                stopped.set()

        async def failure(domain, **kwargs):
            await full.wait()
            raise RuntimeError("fallo de persistencia simulado")

        monkeypatch.setattr(orchestrator, "procesar_dominio", failure)
        with pytest.raises(ExceptionGroup) as exc:
            await asyncio.wait_for(orchestrator._ejecutar_scraping(
                orchestrator.EstadoBot(), 1, False, producer,
            ), timeout=1)
        assert str(exc.value.exceptions[0]) == "fallo de persistencia simulado"
        assert stopped.is_set()

    asyncio.run(scenario())


def test_fixed_workers_bound_concurrency_and_drain_queue(monkeypatch):
    active = 0
    peak = 0
    processed = []

    async def process(domain, **kwargs):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        processed.append(domain)
        active -= 1

    async def producer(publish):
        for i in range(25):
            await publish(f"empresa{i}.com.ar")

    monkeypatch.setattr(orchestrator, "procesar_dominio", process)
    estado = orchestrator.EstadoBot()
    asyncio.run(orchestrator._ejecutar_scraping(estado, 2, False, producer))
    assert len(processed) == estado.scraping_procesados == 25
    assert peak == 2


def test_discovery_publishes_each_canonical_domain_once(monkeypatch):
    published = []
    persisted = []
    calls = 0

    async def search(query, maximum):
        nonlocal calls
        calls += 1
        return [
            {"href": "https://WWW.Workshop.com.ar/empleos", "title": "Workshop"},
            {"href": "https://workshop.com.ar/contacto", "title": "Workshop"},
        ]

    async def publish(domain):
        published.append(domain)

    monkeypatch.setattr(orchestrator, "_ddgs_con_retry", search)
    monkeypatch.setattr(orchestrator, "_SEARCH_INTERVAL_S", 0)
    monkeypatch.setattr(orchestrator.db, "upsert_empresa", lambda **kw: persisted.append(kw))
    estado = orchestrator.EstadoBot()
    asyncio.run(orchestrator._productor_dork(["software", "soporte"], 10, estado, publish))
    assert calls == 2
    assert published == ["workshop.com.ar"]
    assert estado.scraping_total == len(persisted) == 1
    assert persisted[0]["origen_url"] == "https://www.workshop.com.ar/empleos"


def test_daemon_only_runs_discovery_even_when_send_fields_present(monkeypatch):
    discovered = []

    async def recover(args, state, *, limite):
        discovered.append("recuperadas")

    async def discover(args, state):
        discovered.append(args)

    async def stop_after_iteration(seconds):
        raise asyncio.CancelledError

    async def forbidden_mail(*args, **kwargs):
        pytest.fail("El modo auto nunca puede entrar al transportador de correo")

    monkeypatch.setattr(orchestrator, "pipeline_dork_scrape", discover)
    monkeypatch.setattr(orchestrator, "pipeline_scrape", recover)
    monkeypatch.setattr(orchestrator, "pipeline_mail", forbidden_mail)
    monkeypatch.setattr(orchestrator.asyncio, "sleep", stop_after_iteration)
    args = argparse.Namespace(enviar=True, empresa=1, confirmar="simulado")
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(orchestrator.pipeline_auto(args, orchestrator.EstadoBot()))
    assert discovered == ["recuperadas", args]


def test_daemon_dry_run_exits_after_one_cycle(monkeypatch):
    calls = []

    async def discover(args, state):
        calls.append(args)

    monkeypatch.setattr(orchestrator, "pipeline_dork_scrape", discover)
    args = argparse.Namespace(dry_run=True)
    asyncio.run(orchestrator.pipeline_auto(args, orchestrator.EstadoBot()))
    assert calls == [args]
