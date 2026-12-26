"""Public search primitives, independent of the campaign coordinator."""

PORTALES_EXCLUIDOS: frozenset[str] = frozenset(
    {
        "bumeran.com.ar",
        "zonajobs.com.ar",
        "computrabajo.com.ar",
        "indeed.com",
        "indeed.com.ar",
        "linkedin.com",
        "reempleos.com.ar",
        "arg.trabajando.com",
        "empleos.clarin.com",
        "jobbol.com",
        "aptitud.com.ar",
        "gruporia.com",
        "randstad.com.ar",
        "adecco.com.ar",
        "manpower.com.ar",
        "infojobs.net",
        "ziprecruiter.com",
        "glassdoor.com",
        "monster.com",
        "facebook.com",
        "instagram.com",
        "twitter.com",
        "x.com",
        "youtube.com",
        "google.com",
        "google.com.ar",
        "wikipedia.org",
        "mercadolibre.com.ar",
        "mercadopago.com",
        "tiktok.com",
        "whatsapp.com",
        "paginas-amarillas.com.ar",
        "ar.computrabajo.com",
        "jobted.com.ar",
        "jobted.com",
        "paginasamarillas.com.ar",
        "infoisinfo-ar.com",
        "infoisinfo.com.ar",
        "adecco.com",
        "inta.gob.ar",
        "conicet.gov.ar",
        "uba.ar",
        "unlp.edu.ar",
        "buscojobs.com",
        "buscojobs.com.ar",
        "bacap.com.ar",
        "revistacentral.com.ar",
        "domain.com",
        "example.com",
        "abc.xyz",
        "edu.ar",
        "mdp.edu.ar",
        "ufasta.edu.ar",
        "caece.edu.ar",
        "atlantida.edu.ar",
    }
)


def _es_portal_excluido(dominio: str) -> bool:
    return any(dominio == p or dominio.endswith("." + p) for p in PORTALES_EXCLUIDOS)


def _ddgs_text_sync(query: str, max_results: int) -> list[dict]:
    from ddgs import DDGS

    return DDGS(timeout=8).text(
        query,
        backend="duckduckgo",
        region="ar-es",
        max_results=max_results,
    )
