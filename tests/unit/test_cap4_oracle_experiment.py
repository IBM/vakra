import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'evaluator'))
sys.path.insert(0, str(ROOT))
from scripts.cap4_oracle_experiment import prepare
from scorer import TurnScorer, TurnScorerConfig


def _write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def _sample():
    item = {'uuid': 'id', 'domain': 'books', 'num_turns': 1,
            'type': '(API-RAG-API)', 'additional_instructions': '',
            'dialogue': {'turns': [{'turn_id': 0, 'query': 'question'}]}}
    gt = {'uuid': 'id', 'domain': 'books', 'additional_instructions': '', 'output': [
        {'turn_id': 0, 'query': 'question', 'answer': 'secret final answer', 'sequence': {
            'tool_call': [{'name': 'query_books', 'arguments': {'question': 'secret gold query'}},
                          {'name': 'lookup', 'arguments': {'key': 'secret API argument'}}],
            'tool_response': [[{'text': 'document text', 'chunk_id': 'c1'}], ['secret API response']]}}]}
    return item, gt


def test_prepare_filters_and_exposes_only_documents(tmp_path):
    item, gt = _sample()
    policy = {**item, 'uuid': 'policy', 'additional_instructions': 'constraint'}
    earlier = {**item, 'uuid': 'earlier', 'type': '(RAG-API)(API)'}
    _write(tmp_path / 'source/input/books.json', [item, policy, earlier])
    _write(tmp_path / 'source/output/books.json', [gt])
    manifest = prepare(tmp_path / 'source', tmp_path / 'experiment')
    assert len(manifest) == 1
    prepared = json.loads((tmp_path / 'experiment/data/input/books.json').read_text())
    assert prepared[0]['oracle_documents'] == [{'text': 'document text', 'chunk_id': 'c1', 'source_tool': 'query_books'}]
    assert 'secret' not in json.dumps(prepared)


def test_prepare_rejects_unaligned_reference(tmp_path):
    item, gt = _sample()
    gt['output'][0]['sequence']['tool_response'].pop()
    _write(tmp_path / 'source/input/books.json', [item])
    _write(tmp_path / 'source/output/books.json', [gt])
    with pytest.raises(ValueError, match='mismatch'):
        prepare(tmp_path / 'source', tmp_path / 'experiment')


def test_oracle_scoring_checks_answer_and_passes_documents_to_grounding():
    class Judge:
        def __init__(self, score): self.score, self.inputs = score, []
        def judge(self, inp):
            self.inputs.append(inp)
            return SimpleNamespace(score=self.score, explanation='judged')
    correctness, grounding = Judge(1), Judge(1)
    scorer = TurnScorer(TurnScorerConfig('capability_multiturn', 'books'), correctness, grounding, Judge(1))
    score, details = scorer.compare('question', '', 'expected', 'answer', [], [], [], ['api response'],
                                     [{'text': 'document text'}])
    assert score == 1 and details['answer_score'] == 1
    assert grounding.inputs[0].pred_tool_responses == ['api response', ['document text']]
    assert correctness.inputs[0].pred_tool_responses == ['api response']
    correctness.score = 0
    score, details = scorer.compare('question', '', 'expected', 'wrong', [], [], [], [], [{'text': 'document text'}])
    assert score == 0 and details['answer_score'] == 0 and len(grounding.inputs) == 1


def test_serial_launcher_passes_code_engine_config_to_both_stages(tmp_path, monkeypatch):
    from scripts import cap4_oracle_experiment as experiment
    import hashlib
    calls = []
    docs = [{'text': 'document'}]
    digest = hashlib.sha256(json.dumps(docs, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    monkeypatch.setattr(experiment.subprocess, 'run', lambda cmd, **kwargs: calls.append(cmd))
    monkeypatch.setattr(experiment, 'read_json', lambda path: [{'uuid': 'id', 'oracle_documents': docs}])
    monkeypatch.setattr(experiment, 'summarize', lambda *args: None)
    args = SimpleNamespace(output=tmp_path, mcp_config='remote.yaml', tool_backend='code-engine', k=3)
    experiment.run(args, [{'uuid': 'id', 'domain': 'books', 'document_sha256': digest}])
    assert len(calls) == 6
    assert [calls[i][calls[i].index('--model') + 1] for i in (0, 2, 4)] == [
        'azure/gpt-5.5', 'gcp/gemini-3-flash-preview', 'aws/glm-5']
    for command in calls:
        assert command[command.index('--mcp-config') + 1] == 'remote.yaml'
    for command in calls[1::2]:
        assert command[command.index('--tool-backend') + 1] == 'code-engine'


def test_resume_reuses_complete_predictions_and_checks_oracle_hash(tmp_path, monkeypatch):
    import hashlib
    from scripts import cap4_oracle_experiment as experiment
    docs = [{'text': 'reference'}]
    digest = hashlib.sha256(json.dumps(docs, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    manifest = [{'uuid': 'id', 'domain': 'books', 'document_sha256': digest}]
    for label in ('gpt-5.5', 'gemini-3-flash-preview', 'glm-5'):
        _write(tmp_path / label / 'predictions' / 'books.json', [{'uuid': 'id', 'oracle_documents': docs}])
    calls = []
    monkeypatch.setattr(experiment.subprocess, 'run', lambda cmd, **kwargs: calls.append(cmd))
    monkeypatch.setattr(experiment, 'summarize', lambda *args: None)
    args = SimpleNamespace(output=tmp_path, mcp_config='remote.yaml', tool_backend='code-engine', k=3)
    experiment.run(args, manifest)
    assert len(calls) == 3
    assert all('evaluator.py' in cmd[1] for cmd in calls)
    _write(tmp_path / 'gpt-5.5/predictions/books.json', [{'uuid': 'id', 'oracle_documents': [{'text': 'wrong'}]}])
    with pytest.raises(ValueError, match='oracle documents differ'):
        experiment.run(args, manifest)
