#set document(title: {{ DOCUMENT_TITLE }})
#set page(
  paper: "a4",
  margin: (top: 1.5cm, bottom: 1.4cm, left: 1.45cm, right: 1.45cm),
  footer: context {
    let total = counter(page).final().first()
    if total > 1 {
      align(center, text(9pt, fill: rgb("#555555"))[Página #counter(page).display("1") de #total])
    }
  },
)
#set text(font: "IBM Plex Sans", size: 12pt, lang: "es", region: "AR", fill: rgb("#1a1a1a"))
#set par(justify: false, leading: 0.76em)
#set list(tight: false, indent: 4pt, body-indent: 5pt, spacing: 6pt)

#let accent = rgb({{ ACCENT }})
#let secondary = rgb("#484848")
#let section(title, body) = {
  block(
    sticky: true, above: 22pt, below: 9pt, width: 100%,
    stack(
      spacing: 4pt,
      text(10.5pt, fill: accent, weight: "bold", tracking: 0.48pt)[#upper(title)],
      line(length: 100%, stroke: 0.75pt + accent),
    ),
  )
  body
}

#let entry(name, period, detail, body) = {
  let title = text(weight: "bold", name)
  let header = if period == "" {
    title
  } else {
    grid(
      columns: (1fr, auto), gutter: 9pt,
      title, text(size: 10pt, fill: secondary, period),
    )
  }
  block(
    breakable: false, width: 100%, above: 14pt, below: 12pt,
    stack(
      header,
      if detail != "" { 3pt },
      if detail != "" { text(size: 10pt, fill: secondary, detail) },
      if body != [] { 5pt },
      body,
    ),
  )
}

#let contact = text(
  size: 10.5pt,
  fill: secondary,
  grid(
    columns: (auto, auto, auto),
    column-gutter: 22pt,
    link({{ EMAIL_URI }}, text({{ EMAIL_TEXT }})),
    text({{ TELEFONO }}),
    text({{ UBICACION }}),
  ),
)

#let web-links = {{ WEB_LINKS }}
#let target-role = {{ PUESTO_OBJETIVO }}
#let header = stack(
  text(size: 28pt, weight: "bold", {{ NOMBRE }}),
  18pt,
  text(size: 16pt, fill: accent, weight: "medium", {{ TITULO }}),
  if target-role != "" { 4pt },
  if target-role != "" { text(size: 10.5pt, fill: secondary, target-role) },
  15pt,
  contact,
  if web-links.len() > 0 { 11pt },
  if web-links.len() > 0 {
    text(size: 10.5pt, fill: secondary, stack(
      dir: ltr,
      spacing: 22pt,
      ..web-links.map(pair => link(pair.at(0), text(pair.at(1)))),
    ))
  },
)

#block(breakable: false, width: 100%)[
  #if {{ FOTO }} == none {
    header
  } else {
    grid(
      columns: (1fr, 3.5cm), gutter: 12pt, header,
      box(clip: true, radius: 8pt, width: 3.5cm, height: 3.5cm)[
        #image({{ FOTO }}, width: 3.5cm, height: 3.5cm, fit: "cover", alt: "Foto de perfil")
      ],
    )
  }
  #if {{ CARNET }} != "" {
    v(5pt)
    text(size: 10pt, fill: accent, {{ CARNET }})
  }
]

#if {{ DEMO }} {
  text(10pt, weight: "bold", fill: accent)[DEMOSTRACIÓN · No usar para postular]
}

#section[Perfil profesional][{{ SUMMARY }}]

{{ SECTIONS }}
