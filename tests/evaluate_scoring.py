"""Run with PYTHONPATH pointing to the checkout being measured."""

import json
import logging
import statistics
import timeit
from pathlib import Path

from jobbot.scoring.engine import analizar_empresa
from jobbot.scraper.extractor import analyze_company_html


def main():
    logging.disable(logging.CRITICAL)
    path = Path(__file__).with_name("fixtures") / "scoring_cases.json"
    cases = json.loads(path.read_text(encoding="utf-8"))
    predictions = [analyze_company_html(html) for _, html, _, _ in cases]
    labelled = list(zip(cases, predictions, strict=True))
    tp = sum(expected and result.has_openings for (_, _, expected, _), result in labelled)
    fp = sum(not expected and result.has_openings for (_, _, expected, _), result in labelled)
    fn = sum(expected and not result.has_openings for (_, _, expected, _), result in labelled)
    tn = len(cases) - tp - fp - fn
    precision = tp / (tp + fp)
    recall = tp / (tp + fn)
    f1 = 2 * tp / (2 * tp + fp + fn)
    profile_exact = sum(code == result.job_profile for (_, _, _, code), result in labelled)
    print(f"n={len(cases)} TP={tp} FP={fp} FN={fn} TN={tn}")
    print(f"precision={precision:.4f} recall={recall:.4f} F1={f1:.4f} perfiles={profile_exact}")
    for (name, _, expected, code), result in labelled:
        if (expected, code) != (result.has_openings, result.job_profile):
            print(name, result.has_openings, result.job_profile)

    for analyze in (analyze_company_html, analizar_empresa):
        def batch(evaluate=analyze):
            return [evaluate(html) for _, html, _, _ in cases]

        batch()
        samples = timeit.repeat(batch, number=100, repeat=5)
        print(f"{analyze.__name__} {10 * statistics.median(samples):.3f} ms por lote")


if __name__ == "__main__":
    main()
