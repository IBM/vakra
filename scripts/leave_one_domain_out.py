#!/usr/bin/env python3
"""Recompute Table 3 completion rates after omitting each domain.

Run: python3 vakra/scripts/leave_one_domain_out.py --output-dir /tmp/vakra-lodo
Uses the compact error-analysis JSONs, not the WITH_ trace files. The five
settings are SEL, SLOT, Dashboard, multi-hop, and multi-source; SEL and SLOT
are the two reported strata of capability 1. Percentages are micro-averages
of dialogue_score. For capability 4, a question gets weight 2 only when its
final question_type contains both API and RAG; all others get weight 1. This
matches most published rounded scores; some supplied reports differ from the
paper, so inspect baseline.csv before interpreting results.
Rank comparisons use unrounded values and require identical (domain, UUID)
sets across models within each setting. Missing scores count as zero, matching
the evaluator denominator; counts are recorded in the manifest. Ties are explicit and never called
flips. This is a sensitivity analysis, not a confidence interval.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from fractions import Fraction
from itertools import combinations
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SETTINGS = {
    'bi_sel': ('evaluator/error_analysis_cap1', 'bi_apis_', '(SEL)'),
    'bi_slot': ('evaluator/error_analysis_cap1', 'bi_apis_', '(SLOT)'),
    'dashboard': ('evaluator/error_analysis_cap2', 'dashboard_apis_', None),
    'multihop': ('evaluator/error_analysis_cap3', 'multihop_', None),
    'multisource': ('evaluator/error_analysis_cap4_policy_updated', 'multiturn_', None),
}


def write_csv(path, rows, fields):
    with path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def score(rows):
    if not rows:
        return None
    return sum((s * w for s, w in rows), Fraction()) / sum(w for _, w in rows)


def pct(value):
    return '' if value is None else f'{float(value) * 100:.6f}'


def order(a, b):
    return 'a>b' if a > b else 'a<b' if a < b else 'tie'


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', type=Path, default=ROOT, help='Workspace root (default: inferred from script path)')
    parser.add_argument('--output-dir', type=Path, required=True, help='Directory for CSV and manifest output')
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    baselines, omissions, domain_rows, pairs, summaries = [], [], [], [], []
    manifest = {'method': 'dialogue_score micro-average; final question_type API+RAG weighted twice in multisource', 'settings': {}}
    for setting, (directory, prefix, subgroup) in SETTINGS.items():
        paths = sorted((args.root / directory).glob(prefix + '*.json'))
        if not paths:
            raise SystemExit(f'No reports found for {setting} in {args.root / directory}')
        models = {}
        missing_scores = {}
        for path in paths:
            model = path.stem[len(prefix):]
            with path.open(encoding='utf-8') as f:
                records = json.load(f)
            if not isinstance(records, list):
                raise ValueError(f'{path}: expected a list')
            items = {}
            missing_scores[model] = 0
            for item in records:
                if subgroup and item.get('question_type') != subgroup:
                    continue
                domain, uuid, value = item.get('domain'), item.get('uuid'), item.get('dialogue_score')
                if not isinstance(domain, str) or not domain or not isinstance(uuid, str) or not uuid:
                    raise ValueError(f'{path}: missing domain or UUID')
                if value is None:
                    missing_scores[model] += 1
                    value = 0
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
                    raise ValueError(f'{path}: invalid dialogue_score for {domain}/{uuid}: {value!r}')
                key = (domain, uuid)
                if key in items:
                    raise ValueError(f'{path}: duplicate {key}')
                typ = item.get('question_type')
                if not isinstance(typ, str):
                    raise ValueError(f'{path}: missing question_type for {key}')
                weight = 2 if setting == 'multisource' and 'API' in typ and 'RAG' in typ else 1
                items[key] = (Fraction(str(value)), weight, typ)
            if not items:
                raise ValueError(f'{path}: no records in {setting}')
            models[model] = items
        first = next(iter(models))
        reference = models[first]
        for model, items in models.items():
            if items.keys() != reference.keys():
                missing, extra = reference.keys() - items.keys(), items.keys() - reference.keys()
                raise ValueError(f'{setting}: {model} differs from {first}: {len(missing)} missing, {len(extra)} extra; refusing unpaired rankings')
            for key in items:
                if items[key][1:] != reference[key][1:]:
                    raise ValueError(f'{setting}: inconsistent question type/weight for {key}: {model} vs {first}')
        domains = sorted({domain for domain, _ in reference})
        if len(domains) < 2:
            raise ValueError(f'{setting}: at least two domains are required')
        manifest['settings'][setting] = {'models': list(models), 'domains': domains, 'examples_per_model': len(reference), 'missing_scores_counted_as_zero': missing_scores, 'files': [str(p.relative_to(args.root)) for p in paths]}
        scores = {}
        for model, items in models.items():
            grouped = defaultdict(list)
            for (domain, _), (s, weight, _) in items.items():
                grouped[domain].append((s, weight))
            total = [x for rows in grouped.values() for x in rows]
            base = score(total)
            scores[model] = {'baseline': base}
            baselines.append(dict(setting=setting, model=model, n=len(total), domains=len(domains), weight_sum=sum(w for _, w in total), score_pct=pct(base)))
            for domain in domains:
                drows = grouped[domain]
                remaining = [x for name, rows in grouped.items() if name != domain for x in rows]
                after = score(remaining)
                scores[model][domain] = after
                domain_rows.append(dict(setting=setting, domain=domain, model=model, n=len(drows), weight_sum=sum(w for _, w in drows), score_pct=pct(score(drows))))
                omissions.append(dict(setting=setting, omitted_domain=domain, model=model, omitted_n=len(drows), remaining_n=len(remaining), remaining_weight=sum(w for _, w in remaining), baseline_pct=pct(base), score_pct=pct(after), change_pp=pct(after-base)))
            changes = [(abs(scores[model][d] - base), d) for d in domains]
            maximum = max(x[0] for x in changes)
            summaries.append(dict(setting=setting, model=model, baseline_pct=pct(base), min_loo_pct=pct(min(scores[model][d] for d in domains)), max_loo_pct=pct(max(scores[model][d] for d in domains)), max_abs_change_pp=pct(maximum), most_influential_domains=';'.join(d for c, d in changes if c == maximum)))
        for a, b in combinations(sorted(models), 2):
            before = order(scores[a]['baseline'], scores[b]['baseline'])
            for domain in domains:
                after = order(scores[a][domain], scores[b][domain])
                pairs.append(dict(setting=setting, omitted_domain=domain, model_a=a, model_b=b, baseline_order=before, loo_order=after, flip=int(before != 'tie' and after != 'tie' and before != after), baseline_gap_pp=pct(scores[a]['baseline']-scores[b]['baseline']), loo_gap_pp=pct(scores[a][domain]-scores[b][domain])))
    for name, rows in [('baseline', baselines), ('leave_one_domain_out', omissions), ('domain_scores', domain_rows), ('pairwise_rankings', pairs), ('model_sensitivity', summaries)]:
        write_csv(args.output_dir / f'{name}.csv', rows, list(rows[0]))
    with (args.output_dir / 'manifest.json').open('w', encoding='utf-8') as f:
        json.dump(manifest, f, indent=2, sort_keys=True)
        f.write('\n')
    print(f'Wrote results to {args.output_dir}; {len(baselines)} baselines, {len(omissions)} omissions, {sum(row["flip"] for row in pairs)} strict pairwise flips.')


if __name__ == '__main__':
    main()
