#!/usr/bin/env python3
"""Prepare and run the capability-4 oracle-document experiment serially."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = Path('/Users/ankita/M3/v14/internal/test/capability_4_multiturn')


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


def prepare(data_root, output_root):
    manifest = []
    all_input = sorted((data_root / 'input').glob('*.json'))
    if not all_input:
        raise ValueError(f'No input files in {data_root / "input"}')
    for input_path in all_input:
        items = read_json(input_path)
        selected = []
        for item in items:
            types = re.findall(r'\(([^()]*)\)', item.get('type', ''))
            if item.get('additional_instructions') == '' and types and 'RAG-API' in types[-1]:
                selected.append(item)
        if not selected:
            continue
        gt_path = data_root / 'output' / input_path.name
        groundtruth = read_json(gt_path)
        references = {}
        for row in groundtruth:
            references.setdefault(row['uuid'], []).append(row)
        prepared, filtered_gt = [], []
        for item in selected:
            uuid = item['uuid']
            matches = references.get(uuid, [])
            if len(matches) != 1 or item['domain'] != input_path.stem:
                raise ValueError(f'{uuid}: expected one domain-matched reference')
            gt = matches[0]
            turns = item['dialogue']['turns']
            gt_turns = gt.get('output', [])
            if not turns or not gt_turns or turns[-1]['turn_id'] != gt_turns[-1]['turn_id'] or turns[-1]['query'] != gt_turns[-1]['query']:
                raise ValueError(f'{uuid}: final turn mismatch')
            if turns[-1].get('answer'):
                raise ValueError(f'{uuid}: input contains a final answer')
            if gt.get('additional_instructions') != '':
                raise ValueError(f'{uuid}: reference is not non-policy')
            seq = gt_turns[-1].get('sequence', {})
            calls, responses = seq.get('tool_call', []), seq.get('tool_response', [])
            if len(calls) != len(responses):
                raise ValueError(f'{uuid}: reference call/response mismatch')
            indices = [i for i, call in enumerate(calls) if call.get('name', '').startswith('query_')]
            if not indices or not any(any(not c.get('name', '').startswith('query_') for c in calls[i+1:]) for i in indices):
                raise ValueError(f'{uuid}: missing retrieval followed by API')
            docs = []
            for i in indices:
                chunks = responses[i]
                if not isinstance(chunks, list) or not chunks:
                    raise ValueError(f'{uuid}: empty reference documents')
                for chunk in chunks:
                    if not isinstance(chunk, dict) or not isinstance(chunk.get('text'), str) or not chunk['text'].strip():
                        raise ValueError(f'{uuid}: invalid reference document')
                    docs.append({'text': chunk['text'], 'chunk_id': chunk.get('chunk_id'), 'source_tool': calls[i]['name']})
            prepared.append({**item, 'oracle_documents': docs})
            filtered_gt.append(gt)
            manifest.append({'uuid': uuid, 'domain': item['domain'], 'turn_id': turns[-1]['turn_id'],
                             'type': item['type'], 'document_count': len(docs),
                             'document_sha256': hashlib.sha256(json.dumps(docs, sort_keys=True, ensure_ascii=False).encode()).hexdigest()})
        write_json(output_root / 'data' / 'input' / input_path.name, prepared)
        write_json(output_root / 'groundtruth' / input_path.name, filtered_gt)
    if not manifest or len({(x['domain'], x['uuid']) for x in manifest}) != len(manifest):
        raise ValueError('Empty selection or duplicate UUIDs')
    write_json(output_root / 'manifest.json', {'source': str(data_root.resolve()), 'reference': str((data_root / 'output').resolve()), 'count': len(manifest), 'samples': manifest})
    return manifest


def summarize(model_dir, manifest):
    evaluation = read_json(model_dir / 'evaluation.json')
    errors = read_json(model_dir / 'evaluation.errors.json')
    by_sample = {}
    for domain, result in evaluation.get('domains', {}).items():
        for dialogue in result.get('dialogues', []):
            by_sample[(domain, dialogue['uuid'])] = dialogue
    rows = []
    for sample in manifest:
        domain, uuid = sample['domain'], sample['uuid']
        predictions = read_json(model_dir / 'predictions' / f'{domain}.json')
        prediction = next(p for p in predictions if p['uuid'] == uuid)
        dialogue = by_sample.get((domain, uuid))
        sample_errors = errors.get('domains', {}).get(domain, {}).get('samples', {}).get(uuid, {}).get('errors', [])
        unresolved = [e for e in sample_errors if not e.get('resolved') and
                      (e.get('type') != 'ground_truth_tool_call' or not e.get('recovered'))]
        details = dialogue['details']['per_turn'][0]['metadata'] if dialogue else {}
        status = ('runner_error' if prediction.get('status') != 'success' else
                  'evaluation_error' if unresolved or not dialogue else 'scored')
        rows.append({'uuid': uuid, 'domain': domain, 'status': status,
                     'answer_score': details.get('answer_score'),
                     'groundedness_score': details.get('groundedness_score'),
                     'combined_score': dialogue.get('score') if dialogue else None,
                     'errors': unresolved, 'runner_error': prediction.get('error', '')})
    scored = [r for r in rows if r['status'] == 'scored']
    correct = sum(r['answer_score'] == 1.0 for r in scored)
    result = {'selected': len(rows), 'scored': len(scored), 'answer_correct': correct,
              'answer_correct_rate_among_scored': correct / len(scored) if scored else None,
              'runner_errors': sum(r['status'] == 'runner_error' for r in rows),
              'evaluation_errors': sum(r['status'] == 'evaluation_error' for r in rows),
              'domains': {domain: {'selected': sum(r['domain'] == domain for r in rows),
                                   'scored': sum(r['domain'] == domain for r in scored),
                                   'answer_correct': sum(r['domain'] == domain and r['answer_score'] == 1.0 for r in scored)}
                          for domain in sorted({r['domain'] for r in rows})},
              'samples': rows}
    write_json(model_dir / 'experiment_summary.json', result)


def run(args, manifest):
    models = [('gpt-5.5', 'azure/gpt-5.5', '1.0'),
              ('gemini-3-flash-preview', 'gcp/gemini-3-flash-preview', '0.0'),
              ('glm-5', 'aws/glm-5', '0.0')]
    domains = sorted({row['domain'] for row in manifest})
    env = os.environ.copy()
    env['CAPABILITY_4_DIR'] = str((args.output / 'data').resolve())
    expected_by_domain = {domain: {x['uuid'] for x in manifest if x['domain'] == domain} for domain in domains}
    def check_predictions(path, domain):
        rows = read_json(path)
        expected = expected_by_domain[domain]
        if len(rows) != len(expected) or {x['uuid'] for x in rows} != expected:
            raise ValueError(f'{path}: incomplete or mismatched prediction set')
        hashes = {x['uuid']: x['document_sha256'] for x in manifest if x['domain'] == domain}
        for row in rows:
            docs = row.get('oracle_documents')
            digest = hashlib.sha256(json.dumps(docs, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
            if not docs or digest != hashes[row['uuid']]:
                raise ValueError(f'{path}: oracle documents differ from manifest for {row["uuid"]}')
    for label, model, temperature in models:
        model_dir = args.output / label
        predictions = model_dir / 'predictions'
        eval_path = model_dir / 'evaluation.json'
        command = [sys.executable, str(ROOT / 'benchmark_runner.py'), '--capability_id', '4', '--provider', 'litellm', '--model', model,
                   '--temperature', temperature, '--output', str(predictions), '--mcp-config', args.mcp_config]
        existing = [d for d in domains if (predictions / f'{d}.json').exists()]
        for domain in existing:
            check_predictions(predictions / f'{domain}.json', domain)
        if len(existing) == len(domains):
            print(f'Reusing complete {label} predictions', flush=True)
        else:
            print(f'Running {label} benchmark ({len(existing)} domains already complete)', flush=True)
            subprocess.run(command, cwd=ROOT, env=env, check=True)
        for domain in domains:
            pred_path = predictions / f'{domain}.json'
            check_predictions(pred_path, domain)
        command = [sys.executable, str(ROOT / 'evaluator' / 'evaluator.py'), '--capability_name', 'capability_multiturn',
                   '--gt_root', str(args.output / 'groundtruth'), '--pred_root', str(predictions), '--output', str(eval_path),
                   '--mcp-config', args.mcp_config, '--tool-backend', args.tool_backend, '--k', str(args.k), '--domains', *domains]
        print(f'Running {label} evaluator', flush=True)
        subprocess.run(command, cwd=ROOT, env=env, check=True)
        summarize(model_dir, manifest)
        print(f'Finished {label}: {eval_path}', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root', type=Path, default=DEFAULT_DATA)
    parser.add_argument('--output', required=True, type=Path, help='New experiment directory')
    parser.add_argument('--prepare-only', action='store_true')
    parser.add_argument('--resume', action='store_true', help='Resume a previously prepared experiment directory')
    parser.add_argument('--mcp-config', help='MCP configuration override for both runner and evaluator')
    parser.add_argument('--tool-backend', choices=('local', 'code-engine'), default='local')
    parser.add_argument('--k', type=int, default=3)
    args = parser.parse_args()
    if args.mcp_config is None:
        name = 'mcp_connection_config.ce.yaml' if args.tool_backend == 'code-engine' else 'mcp_connection_config.yaml'
        args.mcp_config = str(ROOT / 'benchmark' / name)
    args.output = args.output.expanduser().resolve()
    if args.output.exists() and not args.resume:
        parser.error('Output directory already exists; choose a fresh path')
    if args.resume and not args.output.is_dir():
        parser.error('--resume requires an existing experiment directory')
    if args.resume and args.prepare_only:
        parser.error('--resume cannot be combined with --prepare-only')
    if not args.prepare_only and args.tool_backend == 'code-engine':
        sys.path.insert(0, str(ROOT))
        from dotenv import load_dotenv
        from benchmark.mcp_client import HTTP_MODES, load_mcp_config, resolve_http_url
        load_dotenv(ROOT / '.env', override=False)
        cfg = load_mcp_config(args.mcp_config).get(4)
        if cfg is None or cfg.mode not in HTTP_MODES:
            parser.error('Code Engine requires an HTTP capability 4 MCP configuration')
        try:
            resolve_http_url(cfg, 'validation')
        except ValueError as exc:
            parser.error(str(exc))
    if args.resume:
        manifest_data = read_json(args.output / 'manifest.json')
        manifest = manifest_data['samples']
        if not manifest or manifest_data.get('count') != len(manifest):
            raise ValueError('Invalid experiment manifest')
        for domain in sorted({x['domain'] for x in manifest}):
            expected = {x['uuid']: x['document_sha256'] for x in manifest if x['domain'] == domain}
            inputs = read_json(args.output / 'data' / 'input' / f'{domain}.json')
            refs = read_json(args.output / 'groundtruth' / f'{domain}.json')
            if len(inputs) != len(expected) or len(refs) != len(expected) or {x['uuid'] for x in inputs} != set(expected) or {x['uuid'] for x in refs} != set(expected):
                raise ValueError(f'{domain}: prepared data does not match manifest')
            for row in inputs:
                digest = hashlib.sha256(json.dumps(row.get('oracle_documents'), sort_keys=True, ensure_ascii=False).encode()).hexdigest()
                if digest != expected[row['uuid']]:
                    raise ValueError(f'{domain}/{row["uuid"]}: prepared documents do not match manifest')
        print(f'Resuming {len(manifest)} prepared samples in {args.output}', flush=True)
    else:
        manifest = prepare(args.data_root, args.output)
        print(f'Prepared {len(manifest)} samples in {args.output}', flush=True)
    if not args.prepare_only:
        run(args, manifest)


if __name__ == '__main__':
    main()
