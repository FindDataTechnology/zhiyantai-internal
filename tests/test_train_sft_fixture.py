from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_train_sft_verify_fixture_runs_offline():
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts/finetune/train_sft.py"), "verify", "--fixture"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    out = proc.stdout
    assert "VERIFY PASSED (fixture)" in out
    assert "judge_c" in out and "drafter_a" in out
    assert "mismatch=0" in out and "shape_bad=0" in out


def test_qwen_training_config_templates_are_valid_and_distinct():
    base = REPO_ROOT / "scripts/finetune/configs"
    templates = {}
    for name in ("qwen3-8b-qlora.json", "qwen3.8-27b-qlora.json"):
        doc = json.loads((base / name).read_text(encoding="utf-8"))
        assert doc["schema"] == "facet.sft_training_config/1"
        assert doc["method"] == "qlora"
        assert doc["max_seq_len"] == 4096
        templates[name] = doc
    eight = templates["qwen3-8b-qlora.json"]
    heavy = templates["qwen3.8-27b-qlora.json"]
    assert eight["base_model"] == "Qwen/Qwen3-8B"
    assert eight["hardware"]["min_gpu_memory_gb"] == 24
    assert eight["hardware"]["recommended_gpu_memory_gb"] == 48
    assert heavy["base_model"] == "Qwen/Qwen3.8-27B"
    assert heavy["tokenizer"] == "Qwen/Qwen3-8B"
    assert heavy["hardware"]["min_gpu_memory_gb"] == 80
    assert "heavy judge" in heavy["role"]
