"""Lee únicamente los nombres publicados en la sección Socios."""

from html.parser import HTMLParser


class _Headings(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tag = ""
        self.parts = []
        self.headings = []
        self.hidden = ""

    def handle_starttag(self, tag, attrs):
        if not self.hidden and tag in {"script", "style", "template"}:
            self.hidden = tag
        if not self.hidden and tag in {"h1", "h2", "h3"}:
            self.tag, self.parts = tag, []

    def handle_data(self, data):
        if self.tag and not self.hidden:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if tag == self.hidden:
            self.hidden = ""
        if not self.hidden and tag == self.tag:
            self.headings.append((tag, " ".join("".join(self.parts).split())))
            self.tag = ""


def member_names(html):
    parser = _Headings()
    parser.feed(html)
    parser.close()
    names = {}
    started = False
    for level, label in parser.headings:
        if level == "h1":
            if started:
                break
            started = label.casefold() == "socios"
        elif started and level == "h2" and label.casefold().startswith("¿por qué asociarse?"):
            if names:
                return list(names.values())
            break
        elif started and label and len(label) <= 250:
            names.setdefault(label.casefold(), label)
    raise ValueError("Cambió el formato del directorio de socios ATICMA.")
