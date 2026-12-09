"""Lectura acotada del feed Atom y sus imágenes originales."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from html.parser import HTMLParser
from time import monotonic
from urllib.error import URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from defusedxml import ElementTree

from jobbot.cit.extract import is_advertisement

BLOG = "bolsadetrabajocitmdp.blogspot.com"
BLOGGER_FEED_PATH = "/feeds/5332311520890653722/posts/default"
FEED = f"https://{BLOG}/feeds/posts/default?max-results=25&orderby=updated"
_ATOM = {"a": "http://www.w3.org/2005/Atom"}
FEED_LIMIT = 4 * 1024 * 1024
IMAGE_LIMIT = 8 * 1024 * 1024


def allowed_url(url: str, *, image: bool = False) -> bool:
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        if parts.scheme != "https" or parts.netloc.lower() != host:
            return False
    except ValueError:
        return False
    if image:
        return host == "blogger.googleusercontent.com" or bool(re.fullmatch(r"[1-4]\.bp\.blogspot\.com", host))
    return (
        host == BLOG and (parts.path == "/feeds/posts/default" or bool(re.fullmatch(r"/\d{4}/\d{2}/[^/]+\.html", parts.path)))
        or host == "www.blogger.com" and parts.path == BLOGGER_FEED_PATH
    )


class _Redirects(HTTPRedirectHandler):
    def __init__(self, image: bool):
        self.image = image

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not allowed_url(newurl, image=self.image):
            raise URLError("redirección a un origen ajeno al feed")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def download(url: str, *, image: bool = False) -> bytes:
    if not allowed_url(url, image=image):
        raise URLError("origen ajeno al feed")
    limit = IMAGE_LIMIT if image else FEED_LIMIT
    deadline = monotonic() + 25
    opener = build_opener(_Redirects(image))
    request = Request(url, headers={"User-Agent": "JobBot CIT/1.0"})
    with opener.open(request, timeout=10) as response:
        size = response.headers.get("Content-Length")
        if size and size.isdecimal() and int(size) > limit:
            raise ValueError("La respuesta supera el límite de descarga")
        chunks = bytearray()
        while len(chunks) <= limit:
            if monotonic() > deadline:
                raise TimeoutError("La descarga superó el tiempo máximo")
            chunk = response.read1(min(65536, limit + 1 - len(chunks)))
            if not chunk:
                return bytes(chunks)
            chunks.extend(chunk)
    raise ValueError("La respuesta supera el límite de descarga")


class _PostContent(HTMLParser):
    def __init__(self, url: str):
        super().__init__()
        self.url = url
        self.parts: list[str] = []
        self.images: list[str] = []
        self.link = ""
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag in {"script", "style"}:
            self.hidden += 1
        if self.hidden:
            return
        if tag in {"p", "div", "li", "br", "h2", "h3"}:
            self.parts.append("\n")
        if tag == "a":
            self.link = attributes.get("href") or ""
        if tag == "img":
            for candidate in (self.link, attributes.get("src") or ""):
                url = urljoin(self.url, candidate)
                if allowed_url(url, image=True):
                    self.images.append(url)
                    break

    def handle_endtag(self, tag):
        if tag in {"script", "style"} and self.hidden:
            self.hidden -= 1
        if self.hidden:
            return
        if tag in {"p", "div", "li", "h2", "h3"}:
            self.parts.append("\n")
        if tag == "a":
            if re.fullmatch(r"mailto:[^?&#\s]+", self.link, re.IGNORECASE):
                self.parts.append(f" {self.link[7:]} ")
            self.link = ""

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


@dataclass(frozen=True, slots=True)
class Post:
    source_id: str
    url: str
    title: str
    published: int
    updated: int
    text: str
    images: tuple[str, ...]

    @property
    def advertisement(self) -> bool:
        return is_advertisement(f"{self.title}\n{self.text}")


def _timestamp(value: str) -> int:
    date = datetime.fromisoformat(value)
    if date.tzinfo is None:
        raise ValueError("Fecha de entrada sin zona horaria")
    return int(date.timestamp() * 1_000_000)


def read_page(url: str) -> tuple[list[Post], str | None]:
    try:
        root = ElementTree.fromstring(download(url))
    except ElementTree.ParseError as exc:
        raise ValueError("El feed CIT devolvió XML inválido") from exc
    if root.tag != f"{{{_ATOM['a']}}}feed":
        raise ValueError("La respuesta no es un feed Atom")
    posts = []
    for entry in root.findall("a:entry", _ATOM):
        source_id = entry.findtext("a:id", namespaces=_ATOM)
        source_url = entry.find('a:link[@rel="alternate"]', _ATOM)
        published = entry.findtext("a:published", namespaces=_ATOM)
        updated = entry.findtext("a:updated", namespaces=_ATOM)
        if not source_id or source_url is None or not published or not updated:
            raise ValueError("Entrada Atom sin identificador, enlace o fechas")
        href = source_url.get("href", "")
        if not allowed_url(href) or urlsplit(href).hostname != BLOG:
            raise ValueError("Enlace de entrada ajeno al blog CIT")
        content = _PostContent(href)
        content.feed(entry.findtext("a:content", default="", namespaces=_ATOM))
        content.close()
        posts.append(Post(
            source_id, href, entry.findtext("a:title", default="", namespaces=_ATOM),
            _timestamp(published), _timestamp(updated), "".join(content.parts).strip(),
            tuple(dict.fromkeys(content.images)),
        ))
    next_link = root.find('a:link[@rel="next"]', _ATOM)
    return posts, next_link.get("href") if next_link is not None else None
