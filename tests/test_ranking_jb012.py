"""Regression tests for whole-word roles in reposición and administración."""

import pytest

from jobbot.ranking import normalize_profile, rank


def rank_role(role):
    return rank(
        {"role": role, "days": 1, "origins": [{"location": "Mar del Plata"}]},
        normalize_profile({}),
    )


def role_status(result):
    return next(reason["status"] for reason in result["reasons"] if reason["criterion"] == "puesto")


@pytest.mark.parametrize(
    ("singular", "plural"),
    [
        ("Repositor", "Repositores"),
        ("Repositora", "Repositoras"),
        ("Administrativo", "Administrativos"),
        ("Administrativa", "Administrativas"),
    ],
)
def test_singular_and_plural_have_equal_positive_match(singular, plural):
    singular_rank = rank_role(singular)
    plural_rank = rank_role(plural)

    assert role_status(singular_rank) == role_status(plural_rank) == "cumplido"
    assert singular_rank["score"] == plural_rank["score"] == 54
    assert singular_rank["score_coverage"] == plural_rank["score_coverage"]


@pytest.mark.parametrize(
    "title",
    [
        "Subrepositor",
        "Subrepositoras",
        "Repositorasx",
        "Preadministrativa",
        "Preadministrativas",
        "Administrativos2",
    ],
)
def test_partial_words_stay_incompatible(title):
    result = rank_role(title)

    assert role_status(result) == "incompatible"
    assert result["score"] == 23
