"""Parse up to one bounded page of public HTML without rendering it."""

from dataclasses import dataclass, field
from html.parser import HTMLParser


_BLOCK = frozenset({
    "address", "article", "aside", "br", "dd", "div", "dt", "footer", "h1", "h2",
    "h3", "h4", "h5", "h6", "header", "hr", "li", "main", "nav", "p", "section",
    "td", "th", "title", "tr",
})
_HIDDEN = frozenset({"script", "style", "template", "noscript"})
_VOID = frozenset({"area", "base", "br", "col", "embed", "hr", "img", "input", "link",
                   "meta", "param", "source", "track", "wbr"})


@dataclass(slots=True)
class PageText:
    blocks: list[str] = field(default_factory=list)
    hrefs: list[str] = field(default_factory=list)
    json_ld: list[str] = field(default_factory=list)
    description: str = ""
    has_form: bool = False

    @property
    def text(self) -> str:
        return " ".join(self.blocks)


class _PageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.page = PageText()
        self._hidden: list[str] = []
        self._ld = False
        self._data: list[str] = []

    def _flush(self) -> None:
        value = " ".join("".join(self._data).split())
        if value:
            self.page.blocks.append(value)
        self._data.clear()

    def handle_starttag(self, tag, attrs) -> None:
        attrs = dict(attrs)
        if self._hidden:
            # Only track nested containers that can hide further markup.
            if tag == "template" or tag == self._hidden[-1]:
                self._hidden.append(tag)
            return
        if tag in _HIDDEN or (tag not in _VOID and "hidden" in attrs):
            self._flush()
            self._hidden.append(tag)
            self._ld = tag == "script" and attrs.get("type") == "application/ld+json"
            return
        if tag in _BLOCK:
            self._flush()
        if tag == "a" and (href := attrs.get("href")):
            self.page.hrefs.append(href)
        if tag == "meta" and (attrs.get("name") or "").casefold() == "description":
            self.page.description = (attrs.get("content") or "")[:600]
        if tag == "form":
            self.page.has_form = True

    def handle_endtag(self, tag) -> None:
        if self._hidden:
            if self._hidden[-1] == tag:
                self._hidden.pop()
                if not self._hidden:
                    self._ld = False
            return
        if tag in _BLOCK:
            self._flush()

    def handle_data(self, data) -> None:
        if self._ld and len(data) <= 128_000:
            self.page.json_ld.append(data)
        if not self._hidden:
            self._data.append(data)

    def handle_startendtag(self, tag, attrs) -> None:
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def close(self) -> None:
        super().close()
        self._flush()


def parse_page(html: str) -> PageText:
    parser = _PageParser()
    try:
        parser.feed(html[:1_000_000])
        parser.close()
    except AssertionError:
        # HTMLParser rechaza algunas declaraciones malformadas. Un prefijo
        # truncado no permite atestiguar ni contactos ni avisos del documento.
        return PageText()
    return parser.page
