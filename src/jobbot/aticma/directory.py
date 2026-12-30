"""Lee fichas públicas de la sección Socios, sin consultar sus enlaces."""

import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from jobbot.scraper.public_origins import DIRECTORY_URL
from jobbot.utils.domain import extract_domain, normalize_http_url


class _Directory(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tag = ""
        self.parts = []
        self.headings = []
        self.hidden = ""
        self.list_depth = 0
        self.card_depth = 0
        self.card_links = []
        self.links = []
        self.is_member = False

    def handle_starttag(self, tag, attrs):
        if self.hidden:
            return
        if tag in {"script", "style", "template"}:
            self.hidden = tag
            return
        attrs = dict(attrs)
        classes = (attrs.get("class") or "").split()
        if tag == "ul" and (self.list_depth or "socios" in classes):
            self.list_depth += 1
        if tag == "li" and self.list_depth:
            if self.card_depth:
                self.card_depth += 1
            elif self.list_depth == 1 and "socio" in classes:
                self.card_depth = 1
                self.card_links = []
        if tag in {"h1", "h2", "h3"}:
            self.tag, self.parts = tag, []
            self.is_member = self.card_depth == 1 and "socio__nombre" in classes
            self.links = self.card_links if self.is_member else []
        if tag == "a" and self.card_depth == 1 and (href := attrs.get("href")):
            if "socio__web" in classes:
                self.card_links.append((href, True))
            elif self.tag and self.is_member:
                self.card_links.append((href, False))

    def handle_data(self, data):
        if self.tag and not self.hidden:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if self.hidden:
            if tag == self.hidden:
                self.hidden = ""
            return
        if tag == "li" and self.card_depth:
            self.card_depth -= 1
        if tag == "ul" and self.list_depth:
            self.list_depth -= 1
            if not self.list_depth:
                self.card_depth = 0
        if tag == self.tag:
            self.headings.append((tag, " ".join("".join(self.parts).split()), self.links, self.is_member))
            self.tag = ""


def _member_headings(html):
    parser = _Directory()
    parser.feed(html)
    parser.close()
    headings = []
    started = False
    found_member = False
    for level, label, links, is_member in parser.headings:
        if level == "h1":
            if started:
                break
            started = label.casefold() == "socios"
        elif started and level == "h2" and label.casefold().startswith("¿por qué asociarse?"):
            if found_member:
                return headings
            break
        elif started and is_member and label and len(label) <= 250:
            headings.append((label, links))
            found_member = True
        elif started and re.fullmatch(r"total de socios:\s*([0-9]{1,6})", label.casefold()):
            headings.append((label, []))
    raise ValueError("Cambió el formato del directorio de socios ATICMA.")


def members(html):
    names = {}
    totals = set()
    for label, links in _member_headings(html):
        if not links and (total := re.fullmatch(r"total de socios:\s*([0-9]{1,6})", label.casefold())):
            totals.add(int(total[1]))
            continue
        profile, company_url = "", ""
        for link, is_website in links:
            url = normalize_http_url(urljoin(DIRECTORY_URL, link))
            if not url.startswith("https://"):
                continue
            if extract_domain(url) == extract_domain(DIRECTORY_URL):
                path = urlsplit(url).path.rstrip("/")
                if path.startswith("/socios/") and "/" not in path.removeprefix("/socios/"):
                    profile = profile or url
            elif is_website:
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
    for _, links in _member_headings(html):
        for link, is_website in links:
            if not is_website:
                continue
            try:
                host = company_domain(urljoin(DIRECTORY_URL, link))
            except ValueError:
                continue
            if host and host != extract_domain(DIRECTORY_URL):
                hosts.add(host)
    if not hosts:
        raise ValueError("No se reconocieron enlaces corporativos en ATICMA.")
    return hosts
