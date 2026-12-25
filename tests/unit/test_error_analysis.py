"""A recorded agent error must not abort analysis of the other predictions."""
import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "error_analysis_script.py"


def run_analysis(tmp_path, prediction):
    def write(path, rows):
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(rows), encoding="utf-8")

    def dialogue(uuid, output):
        return {"uuid": uuid, "domain": "trains", "output": output}

    def turn(query):
        return {"turn_id": 0, "query": query, "answer": query, "sequence": {"tool_call": []}}

    good = dialogue("ok", [turn("first")])
    write(tmp_path / "input" / "trains.json", [{"uuid": "ok"}, {"uuid": "failed"}])
    write(tmp_path / "gt" / "trains.json", [good, dialogue("failed", [turn("second")])])
    write(tmp_path / "pred" / "trains.json", [good, dialogue("failed", []) | prediction])
    write(tmp_path / "results.json", {"domains": {"trains": {"dialogues": []}}})
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--input-dir", str(tmp_path / "input"),
         "--gt-output-dir", str(tmp_path / "gt"), "--prediction-dir", str(tmp_path / "pred"),
         "--results-file", str(tmp_path / "results.json"), "--output-file", str(tmp_path / "report.json")],
        capture_output=True, text=True,
    )


def test_empty_error_keeps_both_reports_and_the_original_reason(tmp_path):
    error = {"status": "error", "error": "agent timed out", "output": []}
    result = run_analysis(tmp_path, error)
    assert result.returncode == 0, result.stderr
    for name in ("report.json", "WITH_report.json"):
        good, failed = json.loads((tmp_path / name).read_text(encoding="utf-8"))
        assert good["uuid"] == "ok" and good["pred_answer"] == "first"
        assert failed["uuid"] == "failed" and failed["pred_answer"] is None
        assert any("agent timed out" in message for message in failed["log_errors"])
        if name == "WITH_report.json":
            assert failed["prediction"] == {"uuid": "failed", "domain": "trains", **error}


@pytest.mark.parametrize("prediction", [
    {"status": "success", "output": []},
    {"status": "error", "output": None},
])
def test_invalid_turns_are_not_accepted_as_recorded_failures(tmp_path, prediction):
    result = run_analysis(tmp_path, prediction)
    assert result.returncode != 0
    assert "must contain a non-empty 'output' list" in result.stderr
