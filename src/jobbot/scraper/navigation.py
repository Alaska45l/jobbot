"""Navegación HTTP acotada para sitios de empresas."""

from __future__ import annotations

import http.client
import ipaddress
import re
import socket
import ssl
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from fnmatch import fnmatchcase
from functools import cache
from html.parser import HTMLParser
from threading import Event, Timer
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

from jobbot.utils.domain import extract_domain, normalize_http_url

BOT_NAME = "JobBot"
USER_AGENT = "JobBot/2.6"
REQUEST_TIMEOUT_S = 6.0
SITE_TIMEOUT_S = 20.0
MAX_REDIRECTS = 5
MAX_PAGES = 4
MAX_PAGE_REQUESTS = 6
MAX_HTML_BYTES = 512 * 1024
MAX_ROBOTS_BYTES = 512 * 1024
MAX_LINKS = 128
REQUEST_INTERVAL_S = 0.25
_REDIRECTS = {301, 302, 303, 307, 308}
_UNRESERVED = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
_PERCENT_ENCODING = re.compile(r"%([\da-fA-F]{2})")
_CHARSET = re.compile(rb"<meta\b[^>]*\bcharset\s*=\s*['\"]?([a-zA-Z0-9_-]+)", re.IGNORECASE)
_CAREER = re.compile(
    r"\b(?:empleos?|careers?|jobs?|vacantes?|oportunidades|postulaciones|sumate|"
    r"trabaj[áa] con nosotros|[úu]nete al equipo|rrhh|recursos humanos)\b", re.IGNORECASE
)
_CONTACT = re.compile(r"\b(?:contact(?:o|anos)?|contact[áa]nos|contact us)\b", re.IGNORECASE)
_ABOUT = re.compile(r"\b(?:nosotros|about|quienes somos|empresa|equipo)\b", re.IGNORECASE)


class AccesoDenegado(ValueError):
    """Destino ajeno al sitio o excluido por sus condiciones de acceso."""


@dataclass(frozen=True, slots=True)
class Respuesta:
    status: int
    headers: http.client.HTTPMessage
    body: bytes


def _abrir_socket(host: str, port: int, timeout: float) -> socket.socket:
    """Resuelve una vez y conecta únicamente a una dirección IP pública validada."""
    deadline = time.monotonic() + timeout
    addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not addresses:
        raise OSError("Dominio sin direcciones")
    ips = [ipaddress.ip_address(address[4][0]) for address in addresses]
    if any(not ip.is_global or ip.is_multicast or ip.is_reserved for ip in ips):
        raise AccesoDenegado("El destino no tiene resolución exclusivamente pública")
    # Preferir IPv4 cuando está disponible en redes donde IPv6 es parcial.
    last_error = None
    for ip in sorted(set(ips), key=lambda address: (address.version, int(address))):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            return socket.create_connection((str(ip), port), timeout=remaining)
        except OSError as exc:
            last_error = exc
    raise TimeoutError("No se pudo conectar al sitio") from last_error


class _PublicHTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        self.sock = _abrir_socket(self.host, self.port, self.timeout or REQUEST_TIMEOUT_S)


@cache
def _tls_context() -> ssl.SSLContext:
    return ssl.create_default_context()


class _PublicHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, *, timeout: float):
        self.tls_context = _tls_context()
        super().__init__(host, timeout=timeout, context=self.tls_context)

    def connect(self) -> None:
        timeout = self.timeout or REQUEST_TIMEOUT_S
        deadline = time.monotonic() + timeout
        sock = _abrir_socket(self.host, self.port, timeout)
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Presupuesto de TLS agotado")
            sock.settimeout(remaining)
            self.sock = self.tls_context.wrap_socket(sock, server_hostname=self.host)
        except BaseException:
            sock.close()
            raise


def _request(url: str, *, deadline: float, limit: int, robots: bool = False, head: bool = False) -> Respuesta:
    """Hace una sola solicitud sin proxies, scripts, cookies ni redirección implícita."""
    start = time.monotonic()
    deadline = min(deadline, start + REQUEST_TIMEOUT_S)
    remaining = deadline - start
    if remaining <= 0:
        raise TimeoutError("Presupuesto de tiempo agotado")
    parts = urlsplit(url)
    connection_class = _PublicHTTPSConnection if parts.scheme == "https" else _PublicHTTPConnection
    connection = connection_class(parts.netloc, timeout=min(remaining, REQUEST_TIMEOUT_S))
    target = urlunsplit(("", "", parts.path, parts.query, ""))
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/plain" if robots else "text/html,application/xhtml+xml",
        "Accept-Language": "es-AR,es;q=0.9",
    }
    timer = None
    try:
        connection.connect()
        sock = connection.sock
        remaining = deadline - time.monotonic()
        if sock is None or remaining <= 0:
            raise TimeoutError("Presupuesto de conexión agotado")

        def interrumpir() -> None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        # Cubre una cabecera HTTP que progrese lentamente entre timeouts de socket.
        timer = Timer(remaining, interrumpir)
        timer.start()
        sock.settimeout(remaining)
        connection.request("HEAD" if head else "GET", target, headers=headers)
        with connection.getresponse() as response:
            status = response.status
            mime = response.headers.get_content_type()
            encoding = response.headers.get("Content-Encoding", "identity").lower()
            body = bytearray()
            if not head and status == 200 and (robots or mime in {"text/html", "application/xhtml+xml"}):
                if encoding != "identity":
                    raise http.client.HTTPException("Codificación HTTP inesperada")
                while len(body) <= limit:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("Presupuesto de lectura agotado")
                    sock.settimeout(remaining)
                    chunk = response.read1(min(65536, limit + 1 - len(body)))
                    if not chunk:
                        break
                    body.extend(chunk)
                if time.monotonic() >= deadline:
                    raise TimeoutError("Presupuesto de lectura agotado")
                if len(body) <= limit and response.length:
                    raise http.client.IncompleteRead(bytes(body), response.length)
            return Respuesta(status, response.headers, bytes(body))
    finally:
        if timer is not None:
            timer.cancel()
            timer.join()
        connection.close()


def _normalize_percent(path: str) -> str:
    def replace(match: re.Match[str]) -> str:
        code = match[1].upper()
        char = chr(int(code, 16))
        return char if char in _UNRESERVED else "%" + code

    # El HTTP client envía las URLs escapadas, incluso en sitios con rutas no ASCII.
    return _PERCENT_ENCODING.sub(replace, quote(path, safe="/%?:@!$&'()*+,;=-._~"))


def _robots_rules(data: bytes) -> tuple[tuple[bool, str, int], ...]:
    """Conserva todos los grupos específicos o los grupos comodín aplicables."""
    groups: list[tuple[list[str], list[tuple[bool, str, int]]]] = []
    agents: list[str] = []
    rules: list[tuple[bool, str, int]] = []
    seen_rule = False
    for line in data.decode("utf-8-sig", "replace").splitlines():
        key, _, value = line.partition("#")[0].partition(":")
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent" and value:
            if seen_rule:
                groups.append((agents, rules))
                agents, rules, seen_rule = [], [], False
            agents.append(value.lower())
        elif key in {"allow", "disallow"} and agents:
            seen_rule = True
            if not value.startswith("/") or len(value) > 2048:
                continue
            value = _normalize_percent(value)
            ended = value.endswith("$")
            value = value.removesuffix("$")
            specificity = len(value.replace("*", ""))
            glob = value.replace("[", "[[]").replace("?", "[?]")
            rules.append((key == "allow", glob if ended else glob + "*", specificity))
    groups.append((agents, rules))
    specific = [rule for agents, rules in groups if BOT_NAME.lower() in agents for rule in rules]
    if any(BOT_NAME.lower() in agents for agents, _ in groups):
        return tuple(specific)
    return tuple(rule for agents, rules in groups if "*" in agents for rule in rules)


class Navegacion:
    def __init__(self, site: str, stop: Event, *, exact: bool = False):
        self.site = site
        self.deadline = time.monotonic() + SITE_TIMEOUT_S
        self.stop = stop
        self.rules: dict[tuple[str, str], tuple[tuple[bool, str, int], ...] | None] = {}
        self.unavailable: set[tuple[str, str]] = set()
        self.restringido = False
        self.next_request = 0.0
        self.exact = exact
        self.retry_until = None
        self.request_interval = 2 if exact else REQUEST_INTERVAL_S

    def _retry_after(self, response: Respuesta) -> None:
        value = response.headers.get("Retry-After", "").strip()
        try:
            if value.isascii() and value.isdecimal():
                self.retry_until = datetime.now(timezone.utc) + timedelta(seconds=int(value))
            else:
                retry = parsedate_to_datetime(value)
                self.retry_until = retry if retry.tzinfo else retry.replace(tzinfo=timezone.utc)
        except OverflowError:
            self.retry_until = datetime.max.replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            pass

    def _get(self, url: str, *, robots: bool, head: bool = False) -> tuple[str, Respuesta]:
        for _ in range(MAX_REDIRECTS + 1):
            if self.stop.is_set():
                raise TimeoutError("Rastreo cancelado")
            if not robots and not self._permitted(url):
                raise AccesoDenegado("Ruta denegada por robots.txt")
            pause = self.next_request - time.monotonic()
            if self.exact and pause > self.deadline - time.monotonic():
                raise AccesoDenegado("Cadencia del origen superior al presupuesto de consulta")
            if pause > 0 and self.stop.wait(pause):
                raise TimeoutError("Rastreo cancelado")
            response = _request(
                url, deadline=self.deadline,
                limit=MAX_ROBOTS_BYTES if robots else MAX_HTML_BYTES,
                robots=robots,
                **({"head": True} if head else {}),
            )
            self.next_request = time.monotonic() + self.request_interval
            if self.exact and response.status in {429, 503}:
                self._retry_after(response)
                raise OSError(f"HTTP {response.status}")
            if self.exact and response.status in {401, 403, 451}:
                raise AccesoDenegado(f"HTTP {response.status}")
            if response.status not in _REDIRECTS:
                return url, response
            if self.exact:
                raise AccesoDenegado("Redirección fuera de la URL aprobada")
            location = response.headers.get("Location")
            destination = _resolve(url, location) if location else ""
            if not destination or extract_domain(destination) != self.site:
                raise AccesoDenegado("Redirección fuera del sitio")
            if url.startswith("https:") and destination.startswith("http:"):
                raise AccesoDenegado("Redirección a HTTP desde HTTPS")
            url = destination
        raise AccesoDenegado("Demasiadas redirecciones")

    def _permitted(self, url: str) -> bool:
        parts = urlsplit(url)
        origin = (parts.scheme, parts.netloc)
        if origin in self.unavailable:
            raise OSError("robots.txt inaccesible")
        if origin not in self.rules:
            robots_url = urlunsplit((*origin, "/robots.txt", "", ""))
            try:
                _, response = self._get(robots_url, robots=True)
            except (OSError, http.client.HTTPException):
                self.unavailable.add(origin)
                raise
            if (
                response.status == 200 and response.headers.get_content_type() == "text/plain"
                and (not self.exact or len(response.body) <= MAX_ROBOTS_BYTES)
            ):
                data = response.body[:MAX_ROBOTS_BYTES]
                self.rules[origin] = _robots_rules(data)
                if self.exact:
                    robots = RobotFileParser()
                    robots.parse(data.decode("utf-8-sig", "replace").splitlines())
                    rate = robots.request_rate(BOT_NAME)
                    delay = robots.crawl_delay(BOT_NAME) or 0
                    if rate and rate.requests > 0:
                        delay = max(delay, rate.seconds / rate.requests)
                    self.request_interval = max(self.request_interval, delay)
                    self.next_request = time.monotonic() + self.request_interval
            elif response.status in {404, 410}:
                self.rules[origin] = ()
            elif response.status >= 500:
                self.unavailable.add(origin)
                raise OSError(f"robots.txt HTTP {response.status}")
            else:
                self.restringido = response.status in {401, 403, 429, 451}
                self.rules[origin] = None
        rules = self.rules[origin]
        if rules is None:
            return False
        path = _normalize_percent(urlunsplit(("", "", parts.path, parts.query, "")))
        matches = [(specificity, allow) for allow, pattern, specificity in rules if fnmatchcase(path, pattern)]
        return max(matches, default=(0, True))[1]

    def page(self, url: str) -> tuple[str, str]:
        final_url, response = self._get(url, robots=False)
        if response.status in {401, 403, 429, 451, 503}:
            self.restringido = True
            raise AccesoDenegado(f"HTTP {response.status}")
        if response.status != 200 or not response.body or len(response.body) > MAX_HTML_BYTES:
            return final_url, ""
        charset = response.headers.get_content_charset()
        if not charset and (tag := _CHARSET.search(response.body[:4096])):
            charset = tag[1].decode("ascii")
        try:
            text = response.body.decode(charset or "utf-8", errors="replace")
        except (LookupError, UnicodeError):
            text = response.body.decode("utf-8", errors="replace")
        return final_url, text

    def verify_link(self, url: str) -> None:
        if not self.exact:
            raise ValueError("La verificación requiere una URL exacta")
        _, response = self._get(url, robots=False, head=True)
        if not 200 <= response.status < 300:
            raise AccesoDenegado(f"HTTP {response.status}")


class _Anchors(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self.href = ""
        self.text = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            self.href = dict(attrs).get("href") or ""
            self.text = ""

    def handle_data(self, data: str) -> None:
        if self.href and len(self.text) < 180:
            self.text += data[:180]

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self.href:
            if len(self.links) < MAX_LINKS:
                self.links.append((self.href, self.text))
            self.href = ""


def _resolve(base: str, href: str) -> str:
    try:
        return normalize_http_url(urljoin(base, href))
    except ValueError:
        return ""


def enlaces_prioritarios(html: str, url: str, site: str) -> list[tuple[int, str]]:
    parser = _Anchors()
    try:
        parser.feed(html)
        parser.close()
    except AssertionError:
        # HTMLParser rechaza algunas declaraciones mal formadas. Conservamos
        # los enlaces que ya pudo leer en la parte válida.
        pass
    candidates: dict[str, int] = {}
    for href, text in parser.links:
        if href.startswith("#"):
            continue
        link = _resolve(url, href)
        if not link or extract_domain(link) != site:
            continue
        path = unquote(urlsplit(link).path).replace("-", " ").replace("_", " ")
        signature = path + " " + text
        for priority, pattern in enumerate((_CAREER, _CONTACT, _ABOUT)):
            if pattern.search(signature):
                candidates[link] = min(priority, candidates.get(link, priority))
                break
    return sorted((priority, link) for link, priority in candidates.items())
