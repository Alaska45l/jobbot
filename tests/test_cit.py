from __future__ import annotations

import asyncio
import re
import smtplib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from email import policy
from email.parser import BytesParser
from html import unescape
from io import BytesIO
from time import time
from urllib.parse import parse_qs, urlsplit

import pytest

pytest.importorskip("defusedxml")
pytest.importorskip("email_validator")
pytest.importorskip("phonenumbers")
pytest.importorskip("PIL")

from jobbot.cit import service, source
from jobbot.cit.application import send
from jobbot.cit.extract import email_suggestion, extract_notice, read_channels
from jobbot.cit.ocr import Line, check_ocr, read_image
from jobbot.cit.source import Post
from jobbot.cit.store import DAY, Conflict, Draft, Store, now_us
from jobbot.outreach.mailer import ConfigSMTP

BLOG_URL = f"https://{source.BLOG}/2026/12/avisos.html"
PHOTO_URL = "https://blogger.googleusercontent.com/img/example.png"
SENDER = "sender@example.com"
RECIPIENT = "empleos@example.org"
FLYER = f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: BARISTA-23"
BARISTA = frozenset({"CV_Barista"})


def _lines(text: str, confidence: float = 100) -> tuple[Line, ...]:
    return tuple(Line(line, confidence) for line in text.splitlines())


def _post(identifier: str = "post", *, offset: int = 0, text: str = FLYER, images=()) -> Post:
    timestamp = now_us() + offset
    return Post(identifier, BLOG_URL, "Avisos", timestamp, timestamp, text, images)


def _ingest(store: Store, post: Post, *, historical: bool = False) -> int:
    service._process_post(store, post, historical)
    return store.list_notices(1)[0]["id"]


def _draft(message_id: str = "<run-1@example.com>", key: str = "barista-key") -> Draft:
    return Draft(
        RECIPIENT, f"Nombre <{SENDER}>", "CV_Barista", "BARISTA-23", "Aplicación.",
        "CV_Nombre.pdf", b"%PDF-test", message_id, key,
    )


@pytest.fixture
def store(tmp_path) -> Store:
    database = Store(tmp_path / "cit.db")
    database.init()
    return database


@pytest.mark.parametrize(("text", "reason"), [
    ("EsPaCiO\nPUBLiCiTaRiO.\nEnviar CV a: empleos@example.org", "Publicidad"),
    ("Buscamos Barista\nDejar CV personalmente\nDirección: Avenida Colón 1234", "Entrega presencial"),
    (f"Buscamos Barista\nPara consultas: {RECIPIENT}", "El destino para enviar el CV no está claro"),
    (f"Buscamos Barista\nNo enviar CV a {RECIPIENT}", "El destino para enviar el CV no está claro"),
    (f"Buscamos Barista\nNo\nEnviar CV a {RECIPIENT}", "El destino para enviar el CV no está claro"),
    (f"Buscamos Barista y ayudante de cocina\nEnviar CV a {RECIPIENT}", "El puesto o perfil requiere revisión"),
    (f"Buscamos Barista\nAyudante de cocina\nEnviar CV a {RECIPIENT}", "El puesto o perfil requiere revisión"),
    (f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nEnviar CV a otra@example.com", "Hay más de un correo en el aviso"),
    (f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nIndicar en el asunto el código de referencia", "El asunto o la referencia requieren revisión"),
    (f"{FLYER}\nEnviar hasta el 01/12", "Vigencia o cierre indicado en el aviso"),
    (f"{FLYER}\nCV con foto", "Hay requisitos que requieren revisión"),
])
def test_routing_reasons(text, reason):
    notice = extract_notice(_lines(text))
    assert not notice.actionable
    assert notice.reason == reason


def test_matching_two_passes_requires_exact_recipient_subject_and_profile():
    exact = extract_notice(_lines(FLYER), _lines(FLYER))
    assert (exact.actionable, exact.role, exact.profile, exact.email, exact.subject) == (
        True, "Barista", "CV_Barista", RECIPIENT, "BARISTA-23",
    )
    assert not extract_notice(_lines(FLYER), _lines(FLYER.replace("empleos@", "empleo@"))).actionable
    assert not extract_notice(_lines(FLYER), _lines(FLYER.replace("BARISTA-23", "BARISTA-28"))).actionable
    assert not extract_notice(_lines(FLYER, confidence=84), _lines(FLYER)).actionable


def test_gender_variants_are_a_single_job():
    flyer = _lines(f"Buscamos Camarero/a\nEnviar CV a {RECIPIENT}")
    notice = extract_notice(flyer, flyer)
    assert (notice.actionable, notice.role, notice.profile) == (True, "Camarero/a", "CV_Camarera")


@pytest.mark.parametrize(("text", "profile"), [
    ("BÚSQUEDA DE PERSONAL\nSupermercado busca incorporar REPOSITOR con experiencia en\nRequisitos:\nExperiencia en el puesto", "CV_Caja_Reposicion"),
    ("PUESTO\nVENDEDORA DE\nINDUMENTARIA\nRequisitos:\nExperiencia en ventas", "CV_Atencion_Cliente"),
    ("HOTEL BUSCA CONSERJE NOCTURNO\nSe busca personal con experiencia en el\npuesto", "CV_Recepcion_Hotelera"),
    ('¡ESTAMOS BUSCANDO CAMARERA! “\nRequisitos:\nServicio de salón', "CV_Camarera"),
    ("BUSCAMOS\ns\nCamarera/o\nTurno noche", "CV_Camarera"),
    ("Buscamos personal\nRequisitos:\nAtención al cliente\nManejo de caja", ""),
    ("Buscamos Barista\nCocinera\nEnviar CV", ""),
    ("PUESTO\nCAJERA\nREPOSITOR\nEntregar CV", ""),
])
def test_classifies_headlines_separately_from_requirements(text, profile):
    assert extract_notice(_lines(text)).profile == profile


def test_only_qualified_notice_keywords_personalize_the_mail(monkeypatch):
    from jobbot.cit import application
    from jobbot.cv.profiles import PROFILES

    profile = PROFILES["CV_Barista"]
    skills = ("calibración del molino",)
    monkeypatch.setattr(application, "perfil_configurado", lambda _: True)
    monkeypatch.setitem(PROFILES, profile.code, replace(
        profile, summary="Experiencia en barra de cafetería.", skills=skills, emphasis=skills,
    ))
    notice = asdict(extract_notice(_lines(f"{FLYER}\nCalibración del molino y licencia de conducir")))
    assert application.notice_keywords(notice, "CV_Barista") == ("calibración del molino",)
    subject, body = application.suggested_message(notice, "CV_Barista", "Prueba", SENDER)
    assert subject == "BARISTA-23" and "calibración del molino" in body
    assert "Tengo experiencia en barra de cafetería" in body and "aviso publicado" in body
    assert "Bolsa de Trabajo CIT" not in body
    assert "licencia de conducir" not in body and "atención al público" not in body


def test_real_bilingual_ocr_extracts_verbatim_recipient():
    from PIL import Image, ImageDraw, ImageFont

    try:
        check_ocr()
        font = ImageFont.truetype("DejaVuSans.ttf", 60)
    except OSError as exc:
        pytest.skip(f"El OCR de integración requiere Tesseract, los modelos spa y eng y DejaVu Sans: {exc}")
    with Image.new("RGB", (1600, 420), "white") as image, BytesIO() as buffer:
        ImageDraw.Draw(image).multiline_text((70, 50), FLYER, fill="black", font=font, spacing=28)
        image.save(buffer, "PNG")
        primary, second = read_image(buffer.getvalue())
    notice = extract_notice(primary, second)
    assert (notice.actionable, notice.email, notice.subject, notice.profile) == (True, RECIPIENT, "BARISTA-23", "CV_Barista")


@pytest.mark.parametrize("printed", [
    "empleosGgmail.com", "empleosQ gmail.com", "empleosOgmail.com", "empleosegmail.com",
    "empleos @ gmail . com", "empleos (arroba) gmail.com",
])
def test_ocr_separator_recovery_stays_out_of_auto_queue(printed):
    lines = _lines(f"Buscamos Barista\nEnviar CV a:\n{printed}")
    assert email_suggestion(lines) == ("empleos@gmail.com", printed)
    notice = extract_notice(lines, lines)
    assert notice.email_hint == "empleos@gmail.com" and not notice.email and not notice.actionable


def test_reread_is_a_manual_hint_even_when_it_sees_a_literal_at():
    first = (*_lines("Buscamos Barista\nEnviar CV a:"), Line("empleosQ gmail.com", email_ocr="empleos@gmail.com"))
    notice = extract_notice(first, _lines("Buscamos Barista\nEnviar CV a:\nempleosO gmail.com"))
    assert notice.email_hint == "empleos@gmail.com" and not notice.email and not notice.actionable
    other = _lines("Buscamos Barista\nEnviar CV a:\notroQ gmail.com")
    mismatch = extract_notice(first, other)
    assert not mismatch.email_hint and not mismatch.actionable


def test_ocr_reprocesses_the_suspect_line_from_its_image_bounds(monkeypatch):
    from PIL import Image, ImageDraw, ImageFont
    from jobbot.cit import ocr

    try:
        check_ocr()
        font = ImageFont.truetype("DejaVuSans.ttf", 48)
    except OSError as exc:
        pytest.skip(f"El OCR de integración requiere Tesseract y DejaVu Sans: {exc}")
    with Image.new("RGB", (760, 260), "white") as image, BytesIO() as buffer:
        draw = ImageDraw.Draw(image)
        draw.text((36, 90), "empleos@gmail.com", fill="black", font=font)
        bounds = draw.textbbox((36, 90), "empleos@gmail.com", font=font)
        image.save(buffer, "PNG")
        lines = (Line("Buscamos Barista"), Line("Enviar CV a:"), Line("empleosOgmail.com", bounds=bounds))
        monkeypatch.setattr(ocr, "_read_pass", lambda *args, **kwargs: lines)
        first, second = read_image(buffer.getvalue())
    assert first[-1].email_ocr == "empleos@gmail.com"
    assert not second[-1].email_ocr
    assert not extract_notice(first, second).actionable


def test_phone_keeps_instructions_and_finds_physical_address():
    whatsapp = extract_notice(_lines("Buscamos Barista\nEnvía tu CV por WhatsApp:\n+54 9 223 555 0123"))
    assert whatsapp.whatsapp and whatsapp.phone == "+5492235550123" and not whatsapp.actionable
    landline = extract_notice(_lines("Buscamos Barista\nDejar CV personalmente\nDirección: Av. Colón 1234\nTel: 0223 499 0000"))
    assert landline.address == "Dirección: Av. Colón 1234"
    assert landline.phone == "+542234990000" and not landline.whatsapp


@pytest.mark.parametrize(("body", "address"), [
    ("Presentarse en: Jacinto Peralta Ramos\n1563, con CV en mano", "Jacinto Peralta Ramos 1563"),
    ("Presentar CV personalmente en:\nColón esquina Independencia", "Colón esquina Independencia"),
    ("Entregar CV personalmente en:\nAv. 12 de Octubre 1234 de 09 a 17 hs", "Av. 12 de Octubre 1234"),
    ("Presentar CV personalmente el martes 15 a las 10 horas", ""),
    ("Responsabilidad y compromiso.\nPresentar CV personalmente en:\nFortunato de la Plaza 4345.", "Fortunato de la Plaza 4345"),
    ("INTERESADOS PRESENTAR CV\nIMPRESO EN\nAV. MARIO BRAVO 2107,", "AV. MARIO BRAVO 2107"),
    ("PRESENTAR CV PERSONALMENTE\nO Av. de los Trabajadores 1585", "Av. de los Trabajadores 1585"),
    ("Presentarse personalmente en nuestra sucursal AS\nty Patagones 750. e", "Patagones 750"),
])
def test_extracts_delivery_address_without_confusing_schedules(body, address):
    channels = read_channels(body)
    assert channels.physical_only and channels.address == address


@pytest.mark.parametrize(("body", "physical", "whatsapp"), [
    ("Traé tu CV en persona.\nCelular para consultas: +54 9 223 555 0123", True, False),
    ("Dejar CV en Estrada 5280\nEnviar CV por WhatsApp al +54 9 223 555 0123", False, True),
    ("Llevar CV a EDISON 2652 o por\ncorreo: empleos@example.org", False, False),
    ("Presentarse personalmente\nTambién postulate por el formulario", False, False),
    ("Celular: +54 9 223 555 0123", False, True),
    ("Celular: +54 9 223 555 0123, solo por llamadas", False, False),
    ("No llamar. Enviar CV por WhatsApp al +54 9 223 555 0123", False, True),
    ("Teléfono para informes: 0223 499 0000", False, False),
    ("Postulaciones por WhatsApp: 0223 499 0000", False, True),
])
def test_only_exclusive_hand_delivery_is_separated(body, physical, whatsapp):
    channels = read_channels(body)
    assert channels.physical_only == physical and channels.whatsapp == whatsapp


def test_channel_migration_reclassifies_legacy_notices_without_queuing(store):
    physical = _ingest(store, _post(text="Buscamos Barista\nACERCA TU CURRICULUM VITAE AQUÍ\nINDEPENDENCIA 1085"))
    mixed = _ingest(store, _post("mixed", text=f"{FLYER}\nPresentar CV personalmente en Estrada 5280"))
    phone = _ingest(store, _post("phone", text="Buscamos Barista\nTel: 0223 499 0000"))
    other = _ingest(store, _post("form", text="Buscamos Barista\nTel: 0223 499 0000\nPostulate por el formulario"))
    with store.connect() as conn:
        conn.execute("UPDATE cit_notices SET phone = '' WHERE id = ?", (phone,))
        conn.execute("ALTER TABLE cit_notices DROP COLUMN physical_only")
        conn.execute("ALTER TABLE cit_notices DROP COLUMN phone_only")
        conn.execute("ALTER TABLE cit_notices DROP COLUMN section_override")
    store.init()
    assert [row["id"] for row in store.list_notices(1, section="presenciales")] == [physical]
    assert [row["id"] for row in store.list_notices(1, section="telefono")] == [phone]
    assert [row["id"] for row in store.list_notices(1, section="avisos")] == [other, mixed]
    assert store.status_counts()["queued"] == 0


def test_atom_preserves_original_and_rejects_external_media(monkeypatch):
    atom = f"""<feed xmlns="http://www.w3.org/2005/Atom">
      <link rel="next" href="https://www.blogger.com{source.BLOGGER_FEED_PATH}?start-index=2"/>
      <entry><id>post</id><title>CIT</title>
      <published>2026-12-09T10:00:00-03:00</published><updated>2026-12-09T14:00:00Z</updated>
      <link rel="alternate" href="{BLOG_URL}"/>
      <content type="html">&lt;a href="{PHOTO_URL}"&gt;&lt;img src="https://blogger.googleusercontent.com/thumb.png"&gt;&lt;/a&gt;
      &lt;img src="https://outside.example.org/bad.png"&gt;
      &lt;div&gt;Enviar CV a: &lt;a href="mailto:{RECIPIENT}"&gt;correo&lt;/a&gt;&lt;/div&gt;</content></entry>
    </feed>"""
    monkeypatch.setattr(source, "download", lambda url: atom.encode())
    posts, next_page = source.read_page(source.FEED)
    assert posts[0].images == (PHOTO_URL,)
    assert RECIPIENT in posts[0].text and posts[0].updated - posts[0].published == 3600 * 1_000_000
    assert source.allowed_url(next_page)
    assert not source.allowed_url("https://blogger.googleusercontent.com@127.0.0.1/file", image=True)


def test_ad_filtered_before_media_and_hash_deduplicates(store, monkeypatch):
    media = []
    ocr = []

    def download(url, *, image):
        media.append(url)
        return b"same image"

    def read(data):
        ocr.append(data)
        return _lines(FLYER), _lines(FLYER)

    monkeypatch.setattr(service, "download", download)
    monkeypatch.setattr(service, "read_image", read)
    service._process_post(store, _post("ad", text="Espacio Publicitario", images=(PHOTO_URL,)), False)
    first = _ingest(store, _post("first", text="", images=(PHOTO_URL,)))
    second = _ingest(store, _post("second", text="", images=(PHOTO_URL + "?v=2",)))
    assert first == second and len(ocr) == 1 and len(media) == 2
    assert len(store.list_notices(1)) == 1


def test_cursor_retries_failed_post_and_marks_first_scan_historical(store, monkeypatch):
    first = _post("first")
    second = _post("second", offset=-400000, text=FLYER.replace("BARISTA-23", "BARISTA-24"))
    monkeypatch.setattr(service, "read_page", lambda url: ([first, second], None))
    process = service._process_post

    def fail(store, post, historical, stop=None):
        if post == second:
            raise TimeoutError()
        process(store, post, historical)

    monkeypatch.setattr(service, "_process_post", fail)
    with pytest.raises(RuntimeError, match="pendientes"):
        service.sync(store)
    assert store.cursor() is None
    monkeypatch.setattr(service, "_process_post", process)
    service.sync(store)
    assert store.cursor() == first.updated
    assert not store.auto_candidates(BARISTA, 10)
    live = _post("third", text=FLYER.replace("BARISTA-23", "BARISTA-25"))
    monkeypatch.setattr(service, "read_page", lambda url: ([live, first, second], None))
    service.sync(store)
    assert [row["subject"] for row in store.auto_candidates(BARISTA, 10)] == ["BARISTA-25"]


def test_replaced_flyer_invalidates_pending_and_late_revision_cannot_restore(store):
    original = _post()
    notice = _ingest(store, original)
    store.save_draft(notice, _draft(), automatic=True)
    changed = Post(original.source_id, original.url, original.title, original.published,
                   original.updated + 1, "Espacio publicitario", ())
    assert store.begin_post(changed)
    assert store.claim(BARISTA, daily_limit=10, interval=0) is None
    store.finish_post(changed, {})
    assert store.get_notice(notice)["status"] == "obsoleto"
    assert not store.begin_post(original)


def test_preview_double_confirm_and_parallel_claim(store):
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    assert store.preview(notice, token)["pdf"] == b"%PDF-test"
    store.confirm(notice, token)
    with pytest.raises(Conflict):
        store.confirm(notice, token)
    with ThreadPoolExecutor(max_workers=2) as tasks:
        rows = list(tasks.map(lambda _: store.claim(frozenset(), daily_limit=12, interval=0), range(2)))
    active, = [row for row in rows if row is not None]
    store.finish_attempt(active, "aceptado", "SMTP 250")
    assert store.get_notice(notice)["status"] == "aceptado"
    assert store.claim(frozenset(), daily_limit=12, interval=0) is None


def test_dispatch_pause_matches_the_rolling_limit_and_send_interval(store, monkeypatch):
    now = initial = int(time())
    monkeypatch.setattr("jobbot.cit.store.time", lambda: now)
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    store.confirm(notice, token)
    with store.connect() as conn:
        conn.executemany("""
            INSERT INTO cit_attempts (notice_id, token, started, outcome) VALUES (?, ?, ?, ?)
        """, [(notice, token, initial - DAY + 10, "aceptado"),
              (notice, token, initial - DAY + 20, "rechazado"),
              (notice, token, initial - 10, "temporal")])

    pause = store.dispatch_pause(daily_limit=2, interval=0)
    assert pause.daily_limit_reached and pause.until == initial + 21
    assert store.dispatch_pause(daily_limit=2, interval=60).until == initial + 50
    now = initial + 20
    assert store.claim(BARISTA, daily_limit=2, interval=0) is None
    now = initial + 21
    pause = store.dispatch_pause(daily_limit=2, interval=60)
    assert not pause.daily_limit_reached and pause.until == initial + 50
    assert store.claim(BARISTA, daily_limit=2, interval=60) is None
    now = initial + 50
    assert store.dispatch_pause(daily_limit=2, interval=60) is None
    assert store.claim(BARISTA, daily_limit=2, interval=60)["notice_id"] == notice


def test_discard_cancels_pending_send_and_restore_requires_manual_review(store):
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    store.confirm(notice, token)
    store.set_discarded(notice, True)
    assert not store.list_notices(1) and store.list_notices(1, section="descartados")[0]["id"] == notice
    assert store.get_notice(notice)["status"] == "obsoleto" and store.status_counts()["queued"] == 0
    assert store.claim(BARISTA, daily_limit=12, interval=0) is None
    with pytest.raises(Conflict):
        store.save_draft(notice, _draft())
    store.set_discarded(notice, False)
    assert store.list_notices(1)[0]["id"] == notice
    assert not store.auto_candidates(BARISTA, 5)
    assert store.claim(BARISTA, daily_limit=12, interval=0) is None


def test_discard_cannot_interrupt_an_inflight_smtp_attempt(store):
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    store.confirm(notice, token)
    row = store.claim(BARISTA, daily_limit=12, interval=0)
    with pytest.raises(Conflict, match="en curso"):
        store.set_discarded(notice, True)
    store.finish_attempt(row, "aceptado", "Aceptado en la prueba")
    store.set_discarded(notice, True)
    assert store.get_notice(notice)["status"] == "aceptado"


def test_interrupted_attempt_stays_uncertain_and_republication_cannot_queue(store):
    notice = _ingest(store, _post())
    store.save_draft(notice, _draft(), automatic=True)
    row = store.claim(BARISTA, daily_limit=12, interval=0)
    assert row["attempts"] == 1
    with store.connect() as conn:
        old = int(time()) - 1000
        conn.execute("UPDATE cit_outbox SET next_attempt = ?", (old,))
        conn.execute("UPDATE cit_attempts SET started = ?", (old,))
    assert store.claim(BARISTA, daily_limit=12, interval=0) is None
    assert store.get_notice(notice)["status"] == "incierto"
    duplicate = _ingest(store, _post("duplicate", text=FLYER + "\nContrato eventual."))
    assert not store.save_draft(duplicate, _draft("<run-2@example.com>"), automatic=True)
    assert "Ya hay una postulación" in store.get_notice(duplicate)["reason"]


def test_smtp_exact_message_and_ambiguous_data_response(store, monkeypatch):
    notice = _ingest(store, _post())
    store.save_draft(notice, _draft(), automatic=True)
    row = store.claim(BARISTA, daily_limit=12, interval=0)
    transmitted = []

    class FakeSMTP:
        def __init__(self, *args, **kwargs):
            pass

        def starttls(self, *, context):
            assert context.check_hostname

        def login(self, user, password):
            assert user == SENDER

        def mail(self, user):
            return 250, b"ok"

        def rcpt(self, address):
            assert address == RECIPIENT
            return 250, b"ok"

        def data(self, payload):
            transmitted.append(payload)
            raise smtplib.SMTPServerDisconnected()

        def close(self):
            pass

    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    result = send(ConfigSMTP("smtp.example.com", 587, SENDER, "password", "Nombre", ""), row)
    assert result[0] == "incierto"
    message = BytesParser(policy=policy.default).parsebytes(transmitted[0])
    assert str(message["Message-ID"]) == row["message_id"]
    assert str(message["Subject"]) == "BARISTA-23"
    assert message.get_body().get_content().strip() == "Aplicación."
    attachment, = message.iter_attachments()
    assert attachment.get_filename() == "CV_Nombre.pdf"
    assert attachment.get_payload(decode=True) == b"%PDF-test"


def test_automatic_dispatch_uses_each_notices_profile_and_keywords(store, monkeypatch):
    from jobbot.cit import application
    from jobbot.cv import profiles

    config = ConfigSMTP("smtp.example.com", 587, SENDER, "test", "Prueba", "")
    monkeypatch.setattr(service.ConfigSMTP, "from_env", lambda: config)
    monkeypatch.setattr(service, "SEND_INTERVAL", 0)
    monkeypatch.setattr(profiles, "CANDIDATE_CONFIGURED", True)
    monkeypatch.setattr(profiles, "perfil_configurado", lambda code: code in BARISTA | {"CV_Caja_Reposicion"})
    monkeypatch.setattr(application, "perfil_configurado", profiles.perfil_configurado)
    for code, skills in {
        "CV_Barista": ("calibración del molino",),
        "CV_Caja_Reposicion": ("control de stock", "reposición"),
    }.items():
        monkeypatch.setitem(profiles.PROFILES, code, replace(profiles.PROFILES[code], skills=skills, emphasis=skills))
    compiled = []
    sent = []

    async def compile_pdf(_employer, keywords, *, perfil_cv, **_kwargs):
        compiled.append((perfil_cv, keywords))
        return f"%PDF-{perfil_cv}".encode()

    def capture(_config, row):
        sent.append((row["profile"], row["subject"], row["body"], bytes(row["pdf"])))
        return "aceptado", "SMTP simulado"

    monkeypatch.setattr(application, "compilar_cv_dinamico", compile_pdf)
    monkeypatch.setattr(service, "send", capture)
    _ingest(store, _post("barista", text=f"{FLYER}\nCalibración del molino"))
    _ingest(store, _post("caja", text=f"Buscamos REPOSITOR\nEnviar CV a {RECIPIENT}\nAsunto: REF-CAJA\nControl de stock"))
    profiles = BARISTA | {"CV_Caja_Reposicion"}

    async def dispatch():
        assert await service.queue_automatic(store, profiles) == 2
        assert await service.dispatch_once(store, profiles)
        assert await service.dispatch_once(store, profiles)
        assert not await service.dispatch_once(store, profiles)

    asyncio.run(dispatch())
    assert compiled == [
        ("CV_Barista", ["calibración del molino"]), ("CV_Caja_Reposicion", ["control de stock", "reposición"]),
    ]
    for (profile, subject, body, pdf), (expected_profile, keywords), expected_subject in zip(
        sent, compiled, ("BARISTA-23", "REF-CAJA"), strict=True,
    ):
        assert profile == expected_profile and subject == expected_subject
        assert all(keyword in body for keyword in keywords)
        assert pdf == f"%PDF-{profile}".encode()


def test_local_bandeja_preserves_preview_and_requires_same_origin(store, monkeypatch):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit import application
    from jobbot.cit import web
    from jobbot.cit.web import create_app
    from jobbot.cv import profiles

    async def compile_pdf(*args, **kwargs):
        assert kwargs["perfil_cv"] == "CV_Barista"
        assert args[1] == ["calibración del molino"]
        assert kwargs["priorizar_requisitos"]
        return b"%PDF-manual"

    monkeypatch.setattr(application, "compilar_cv_dinamico", compile_pdf)
    monkeypatch.setattr(application, "perfil_configurado", lambda code: code == "CV_Barista")
    monkeypatch.setattr(web, "perfil_configurado", application.perfil_configurado)
    profile = profiles.PROFILES["CV_Barista"]
    skills = ("calibración del molino",)
    monkeypatch.setitem(profiles.PROFILES, profile.code, replace(profile, skills=skills, emphasis=skills))
    monkeypatch.setenv("SMTP_USER", SENDER)
    notice = _ingest(store, _post(text=f"Buscamos Barista\nCalibración del molino\nEnviar CV a {RECIPIENT}"))
    with store.connect() as conn:
        conn.execute("UPDATE cit_notices SET profile = '', role = '' WHERE id = ?", (notice,))
    old_token = store.save_draft(notice, replace(_draft(), profile="CV_Atencion_Cliente"))
    monkeypatch.setenv("SMTP_HOST", "smtp.example.invalid")
    monkeypatch.setenv("SMTP_PASS", "synthetic-pass")

    async def idle_dispatch(*_args):
        await asyncio.Event().wait()

    monkeypatch.setattr(web, "dispatch_forever", idle_dispatch)
    app = create_app(store, frozenset(), port=8765, start_workers=False, manual_dispatch=True)
    origin = "http://127.0.0.1:8765"
    async def review_browser():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=origin) as browser:
            page = await browser.get(f"/avisos/{notice}")
            assert page.headers["Referrer-Policy"] == "same-origin"
            assert 'name="profile" value="CV_Barista"' in page.text
            assert "calibración del molino" in page.text
            csrf = re.search(r'name="csrf" value="([^"]+)"', page.text)[1]
            data = {"recipient": RECIPIENT, "subject": "Mi asunto", "body": "Mi mensaje", "filename": "CV.pdf", "csrf": csrf}
            url = f"/avisos/{notice}/preparar"
            assert (await browser.get(f"/avisos/{notice}/previa/{old_token}")).status_code == 409
            old_confirmation = await browser.post(
                f"/avisos/{notice}/confirmar", data={"token": old_token, "csrf": csrf}, headers={"Origin": origin},
            )
            assert old_confirmation.status_code == 409
            assert (await browser.post(url, data=data)).status_code == 403
            assert (await browser.get("/", headers={"Host": "example.com"})).status_code == 400
            preview = await browser.post(url, data=data, headers={"Origin": origin})
            assert preview.status_code == 303
            location = preview.headers["location"]
            assert (await browser.get(location + "/cv")).content == b"%PDF-manual"
            assert "Mi mensaje" in (await browser.get(f"/avisos/{notice}")).text
            token = location.rsplit("/", 1)[-1]
            confirm = f"/avisos/{notice}/confirmar"
            for expected in (303, 409):
                result = await browser.post(confirm, data={"token": token, "csrf": csrf}, headers={"Origin": origin})
                assert result.status_code == expected

    async def review():
        async with app.router.lifespan_context(app):
            await review_browser()

    asyncio.run(review())
    row = store.claim(frozenset(), daily_limit=12, interval=0)
    assert row["profile"] == "CV_Barista"
    assert row["subject"] == "Mi asunto" and row["body"] == "Mi mensaje" and row["pdf"] == b"%PDF-manual"


def test_bandeja_builds_whatsapp_draft_and_maps_links_for_delivery(store, monkeypatch):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit import application
    from jobbot.cit.web import create_app

    async def compile_pdf(_employer, _keywords, *, perfil_cv, **_kwargs):
        return f"%PDF-{perfil_cv}".encode()

    monkeypatch.setattr(application, "compilar_cv_dinamico", compile_pdf)
    monkeypatch.setenv("SENDER_NAME", "Prueba")
    walk_in = _ingest(store, _post("presencial", text="Buscamos Repositor\nDejar CV en Av. Colón 1234"))
    whatsapp = _ingest(store, _post("whatsapp", text="Buscamos Barista\nCalibración del molino\nCelular: +54 9 223 555 0123"))
    app = create_app(store, frozenset(), port=8765, start_workers=False)

    async def check_board():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8765") as browser:
            inbox = await browser.get("/")
            onsite = await browser.get("/presenciales")
            phones = await browser.get("/telefono")
            assert f'href="/avisos/{walk_in}"' not in inbox.text
            assert f'href="/avisos/{whatsapp}"' not in inbox.text
            assert f'href="/avisos/{whatsapp}"' not in onsite.text
            assert f'href="/avisos/{whatsapp}"' in phones.text
            assert 'href="/presenciales" aria-current="page"' in onsite.text
            assert f'href="/avisos/{walk_in}/cv"' in onsite.text
            maps = unescape(re.search(r'href="(https://www.google.com/maps/[^\"]+)"', onsite.text)[1])
            assert parse_qs(urlsplit(maps).query) == {"api": ["1"], "query": ["Av. Colón 1234, Mar del Plata, Argentina"]}
            pdf = await browser.get(f"/avisos/{walk_in}/cv")
            assert pdf.headers["content-disposition"] == 'inline; filename="CV_Caja_Reposicion.pdf"'
            assert pdf.content == b"%PDF-CV_Caja_Reposicion"

            chat_page = await browser.get(f"/avisos/{whatsapp}")
            assert "Preparar correo" not in chat_page.text
            chat = unescape(re.search(r'href="(https://wa.me/[^\"]+)"', chat_page.text)[1])
            assert urlsplit(chat).path == "/5492235550123"
            text, = parse_qs(urlsplit(chat).query)["text"]
            assert text.startswith("¡Hola! ¿Cómo va? Soy Prueba.")
            assert "Barista" in text and "Tengo experiencia" not in text
            assert "Te dejo mi CV" in text and "@" not in text
            pdf = await browser.get(f"/avisos/{whatsapp}/cv?descargar=true")
            assert pdf.headers["content-disposition"] == 'attachment; filename="CV_Barista.pdf"'
            assert pdf.content == b"%PDF-CV_Barista"
            assert store.status_counts()["queued"] == 0

    asyncio.run(check_board())


def test_bandeja_discards_restores_and_shows_uncertain_email_without_prefill(store):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit.web import create_app

    notice = _ingest(store, _post(text="Buscamos Barista\nEnviar CV a:\nempleosQ gmail.com"))
    physical = _ingest(store, _post("impreso", text="Buscamos Repositor\nPresentar CV personalmente en Estrada 5280"))
    app = create_app(store, frozenset(), port=8765, start_workers=False)
    origin = "http://127.0.0.1:8765"

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=origin) as browser:
            detail = await browser.get(f"/avisos/{notice}")
            assert "empleos@gmail.com" in detail.text and "empleosQ gmail.com" in detail.text
            assert 'name="recipient" maxlength="254" value=""' in detail.text
            csrf = re.search(r'name="csrf" value="([^"]+)"', detail.text)[1]
            dismiss = f"/avisos/{notice}/descartar"
            assert (await browser.post(dismiss, data={"csrf": csrf})).status_code == 403
            assert (await browser.post(dismiss, data={"csrf": csrf}, headers={"Origin": origin})).headers["location"] == "/"
            dismiss_physical = f"/avisos/{physical}/descartar"
            assert (await browser.post(dismiss_physical, data={"csrf": csrf}, headers={"Origin": origin})).headers["location"] == "/presenciales"
            assert f'href="/avisos/{notice}"' not in (await browser.get("/")).text
            assert f'href="/avisos/{physical}"' not in (await browser.get("/presenciales")).text
            archived = await browser.get("/descartados")
            assert f'href="/avisos/{notice}"' in archived.text and f'href="/avisos/{physical}"' in archived.text
            assert 'action="/avisos/' + str(notice) + '/restaurar"' in archived.text
            assert (await browser.get(f"/avisos/{physical}/cv")).status_code == 404
            restored = await browser.post(f"/avisos/{notice}/restaurar", data={"csrf": csrf}, headers={"Origin": origin})
            assert restored.headers["location"] == "/descartados"
            assert f'href="/avisos/{notice}"' in (await browser.get("/")).text

    asyncio.run(check())


def test_bandeja_moves_notices_between_tabs_and_keeps_the_manual_choice(store):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit.web import create_app

    notice = _ingest(store, _post(text=f"{FLYER}\nDirección: Av. Colón 1234"))
    phone = _ingest(store, _post("phone", text="Buscamos Repositor\nTel: 0223 499 0000"))
    mixed = _ingest(store, _post("mixed", text=f"{FLYER}\nTel: 0223 499 0000"))
    token = store.save_draft(notice, _draft())
    app = create_app(store, frozenset(), port=8765, start_workers=False)
    origin = "http://127.0.0.1:8765"
    link = f'href="/avisos/{notice}"'

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=origin) as browser:
            inbox = await browser.get("/")
            assert link in inbox.text and f'href="/avisos/{mixed}"' in inbox.text
            assert f'href="/avisos/{phone}"' not in inbox.text
            assert f'href="/avisos/{phone}"' in (await browser.get("/telefono")).text
            call_page = await browser.get(f"/avisos/{phone}")
            assert 'href="tel:+542234990000"' in call_page.text and "Preparar correo" not in call_page.text
            csrf = re.search(r'name="csrf" value="([^"]+)"', inbox.text)[1]
            move = f"/avisos/{notice}/mover"
            data = {"csrf": csrf, "section": "telefono"}
            headers = {"Origin": origin}
            assert (await browser.post(move, data=data)).status_code == 403
            assert (await browser.post(move, data={**data, "section": "historial"}, headers=headers)).status_code == 400
            assert (await browser.post(move, data=data, headers=headers)).headers["location"] == "/telefono"
            assert link in (await browser.get("/telefono")).text
            assert link not in (await browser.get("/")).text
            assert "Verificá el número" in (await browser.get(f"/avisos/{notice}")).text
            assert (await browser.post(f"/avisos/{notice}/preparar", data={"csrf": csrf}, headers=headers)).status_code == 409
            assert (await browser.post(f"/avisos/{notice}/confirmar", data={"csrf": csrf, "token": token}, headers=headers)).status_code == 409
            assert (await browser.post(move, data={**data, "section": "presenciales"}, headers=headers)).headers["location"] == "/presenciales"
            store.init()
            onsite = await browser.get("/presenciales")
            assert link in onsite.text and "Ver en Google Maps" in onsite.text
            assert link not in (await browser.get("/telefono")).text
            assert (await browser.post(move, data={**data, "section": "automatica"}, headers=headers)).headers["location"] == "/"
            assert link in (await browser.get("/")).text
            assert (await browser.get(f"/avisos/{notice}/previa/{token}")).status_code == 200

    asyncio.run(check())


def test_history_only_shows_accepted_email_even_if_the_source_is_replaced(store):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit.web import create_app

    post = _post()
    notice = _ingest(store, post)
    refused = _ingest(store, _post("refused", text=f"{FLYER}\nTurno mañana."))
    store.confirm(refused, store.save_draft(refused, _draft("<refused@example.com>")))
    rejected = store.claim(BARISTA, daily_limit=12, interval=0)
    store.finish_attempt(rejected, "rechazado", "Rechazo simulado")
    store.confirm(notice, store.save_draft(notice, _draft()))
    with pytest.raises(Conflict):
        store.move_notice(notice, "telefono")
    app = create_app(store, frozenset(), port=8765, start_workers=False)
    link = f'href="/avisos/{notice}"'

    async def check():
        origin = "http://127.0.0.1:8765"
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=origin) as browser:
            inbox = await browser.get("/")
            assert link in inbox.text
            assert link not in (await browser.get("/historial")).text
            attempt = store.claim(BARISTA, daily_limit=12, interval=0)
            store.finish_attempt(attempt, "aceptado", "SMTP simulado")
            replacement = replace(post, updated=post.updated + 1)
            assert store.begin_post(replacement)
            store.finish_post(replacement, {})
            history = await browser.get("/historial")
            assert link in history.text and RECIPIENT in history.text and "BARISTA-23" in history.text
            assert f'href="/avisos/{refused}"' not in history.text
            assert link not in (await browser.get("/")).text
            detail = await browser.get(f"/avisos/{notice}")
            assert 'href="/historial" aria-current="page"' in detail.text
            assert "Enviado" in detail.text and "Preparar correo" not in detail.text
            assert f'/avisos/{notice}/mover' not in detail.text

    asyncio.run(check())


def test_bandeja_explains_the_pause_for_pending_emails(store, monkeypatch):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit.web import _date, create_app

    now = int(time())
    monkeypatch.setattr("jobbot.cit.store.time", lambda: now)
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    store.confirm(notice, token)
    oldest = now - DAY + 3600
    with store.connect() as conn:
        conn.executemany("""
            INSERT INTO cit_attempts (notice_id, token, started, outcome) VALUES (?, ?, ?, 'aceptado')
        """, [(notice, token, oldest + offset * 60) for offset in range(service.DAILY_LIMIT)])
    app = create_app(store, frozenset(), port=8765, start_workers=False)

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8765") as browser:
            for path in ("/", f"/avisos/{notice}"):
                response = await browser.get(path)
                assert response.status_code == 200
                assert f"límite de {service.DAILY_LIMIT} intentos en 24 horas" in response.text
                assert _date((oldest + DAY + 1) * 1_000_000) in response.text

    asyncio.run(check())


def test_bandeja_personalizes_the_manual_profile_and_can_refresh_a_draft(store, monkeypatch):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("fastapi")

    from jobbot.cit import application
    from jobbot.cit.web import create_app

    summaries = {
        "CV_Barista": "Experiencia en barra de cafetería. Preparo bebidas con máquina espresso.",
        "CV_Soporte_IT": "Trabajo con Windows y Linux. Resuelvo incidencias de conectividad.",
    }
    for code, summary in summaries.items():
        monkeypatch.setitem(application.PROFILES, code, replace(application.PROFILES[code], summary=summary))
    monkeypatch.setattr(application, "perfil_configurado", lambda code: code in summaries)
    monkeypatch.setenv("SMTP_USER", SENDER)

    async def compile_pdf(_employer, _keywords, *, perfil_cv, **_kwargs):
        return f"%PDF-{perfil_cv}".encode()

    monkeypatch.setattr(application, "compilar_cv_dinamico", compile_pdf)
    notice = _ingest(store, _post(text=f"Buscamos personal\nEnviar CV a {RECIPIENT}"))
    old = replace(_draft(), subject="Asunto guardado", body="Mi texto editado", filename="CV_elegido.pdf")
    old_token = store.save_draft(notice, old)
    origin = "http://127.0.0.1:8765"
    app = create_app(store, frozenset(), port=8765, start_workers=False)
    path = f"/avisos/{notice}"

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=origin) as browser:
            saved = await browser.get(path)
            assert "Mi texto editado" in saved.text and "Regenerar asunto y mensaje" in saved.text
            fresh = await browser.get(path, params={"perfil": "CV_Barista", "sugerencia": "true"})
            assert "máquina espresso" in fresh.text and "Mi texto editado" not in fresh.text
            assert f'value="{RECIPIENT}"' in fresh.text and 'value="CV_elegido.pdf"' in fresh.text
            assert store.preview(notice, old_token)["body"] == old.body

            selected = await browser.get(path, params={"perfil": "CV_Soporte_IT"})
            assert selected.status_code == 200 and "Trabajo con Windows y Linux" in selected.text
            assert "máquina espresso" not in selected.text and "Mi texto editado" not in selected.text
            csrf = re.search(r'name="csrf" value="([^"]+)"', selected.text)[1]
            subject = unescape(re.search(r'name="subject"[^>]+value="([^"]+)"', selected.text)[1])
            body = unescape(re.search(r'name="body"[^>]*>(.*?)</textarea>', selected.text, re.S)[1])
            assert "Help Desk" in subject and "aviso publicado" in body
            preview = await browser.post(f"{path}/preparar", headers={"Origin": origin}, data={
                "csrf": csrf, "profile": "CV_Soporte_IT", "recipient": RECIPIENT,
                "subject": subject, "body": body, "filename": "CV.pdf",
            })
            assert preview.status_code == 303
            assert (await browser.get(preview.headers["location"] + "/cv")).content == b"%PDF-CV_Soporte_IT"
            assert store.preview(notice)["body"] == body

    asyncio.run(check())


@pytest.mark.parametrize("single, expected", [("1", "rechazado"), ("0", "pendiente")])
def test_personal_manual_attempt_requires_new_confirmation(store, monkeypatch, single, expected):
    monkeypatch.setenv("JOBBOT_MANUAL_SINGLE_ATTEMPT", single)
    notice = _ingest(store, _post())
    token = store.save_draft(notice, _draft())
    store.confirm(notice, token)
    row = store.claim(frozenset(), daily_limit=12, interval=0)
    store.finish_attempt(row, "temporal", "SMTP 450")
    assert store.get_notice(notice)["status"] == expected
