"""Lee fichas públicas de la sección Socios, sin consultar sus enlaces."""

import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from jobbot.scraper.public_origins import DIRECTORY_URL
from jobbot.utils.domain import extract_domain, normalize_http_url


class _Headings(HTMLParser):
    def __init__(self, *, sibling_links=False):
        super().__init__()
        self.tag = ""
        self.parts = []
        self.headings = []
        self.hidden = ""
        self.anchor = ""
        self.links = []
        self.sibling_links = sibling_links

    def handle_starttag(self, tag, attrs):
        if not self.hidden and tag in {"script", "style", "template"}:
            self.hidden = tag
        if not self.hidden and tag == "a":
            self.anchor = dict(attrs).get("href") or ""
            if self.tag and self.anchor:
                self.links.append(self.anchor)
            elif self.sibling_links and self.anchor and self.headings:
                self.headings[-1][2].append(self.anchor)
        if not self.hidden and tag in {"h1", "h2", "h3"}:
            self.tag, self.parts = tag, []
            self.links = [self.anchor] if self.anchor else []

    def handle_data(self, data):
        if self.tag and not self.hidden:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if tag == self.hidden:
            self.hidden = ""
        if tag == "a":
            self.anchor = ""
        if not self.hidden and tag == self.tag:
            self.headings.append((tag, " ".join("".join(self.parts).split()), self.links))
            self.tag = ""


def _member_headings(html, *, sibling_links=False):
    parser = _Headings(sibling_links=sibling_links)
    parser.feed(html)
    parser.close()
    headings = []
    started = False
    for level, label, links in parser.headings:
        if level == "h1":
            if started:
                break
            started = label.casefold() == "socios"
        elif started and level == "h2" and label.casefold().startswith("¿por qué asociarse?"):
            if headings:
                return headings
            break
        elif started and label and len(label) <= 250:
            headings.append((label, links))
    raise ValueError("Cambió el formato del directorio de socios ATICMA.")


def members(html):
    names = {}
    totals = set()
    for label, links in _member_headings(html):
        if not links and (total := re.fullmatch(r"total de socios:\s*([0-9]{1,6})", label.casefold())):
            totals.add(int(total[1]))
            continue
        profile, company_url = "", ""
        for link in links:
            url = normalize_http_url(urljoin(DIRECTORY_URL, link))
            if not url.startswith("https://"):
                continue
            if extract_domain(url) == extract_domain(DIRECTORY_URL):
                path = urlsplit(url).path.rstrip("/")
                if path.startswith("/socios/") and "/" not in path.removeprefix("/socios/"):
                    profile = profile or url
            else:
                company_url = company_url or url
        key = label.casefold()
        name, old_profile, old_company_url = names.get(key, (label, "", ""))
        names[key] = (name, old_profile or profile, old_company_url or company_url)
    if totals and totals != {len(names)}:
        raise ValueError("El total publicado no coincide con las fichas del directorio ATICMA.")
    return list(names.values()), bool(totals)


def corporate_domains(html):
    from .loader import extract_domain as company_domain

    hosts = set()
    for _, links in _member_headings(html, sibling_links=True):
        for link in links:
            try:
                host = company_domain(urljoin(DIRECTORY_URL, link))
            except ValueError:
                continue
            if host and host != extract_domain(DIRECTORY_URL):
                hosts.add(host)
    if not hosts:
        raise ValueError("No se reconocieron enlaces corporativos en ATICMA.")
    return hosts
