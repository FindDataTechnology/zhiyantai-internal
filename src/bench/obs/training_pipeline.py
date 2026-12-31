"""End-to-end training loop pipeline.

One command that chains the existing bench_obs training-loop subcommands:

    prepare-training-job -> run-training-job -> export/validate eval set
    -> run-eval -> apply-eval-gate

Each stage is executed as a subprocess of the existing CLI so stage validation,
error codes and side-effect boundaries are reused verbatim.  The pipeline only
binds stage identities and digests into ``OUT/pipeline_manifest.json``
(schema ``bench-observation-training-pipeline.v1``), fails fast on the first
failing stage and supports deterministic, idempotent re-runs on the same OUT.
"""

from __future__ import annotations

import json
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, Optional

from src.bench.obs import training_loop as _loop

PIPELINE_MANIFEST_SCHEMA = "bench-observation-training-pipeline.v1"
PIPELINE_INPUTS_SCHEMA = "bench-observation-training-pipeline-inputs.v1"
PIPELINE_MANIFEST_FILE = "pipeline_manifest.json"
PIPELINE_STAGES = ("prepare", "train", "eval_set", "eval", "gate")
PIPELINE_STAGE_FILES = {
    "prepare": ("training_job.json",),
    "train": ("training_run.json",),
    "eval_set": ("eval_set.jsonl", "eval_set_manifest.json"),
    "eval": ("eval_run.json", "eval_report.json"),
    "gate": ("gate_result.json",),
}
PIPELINE_STAGE_DONE_STATUSES = {
    "prepare": {"completed"},
    "train": {"completed"},
    "eval_set": {"exported", "validated"},
    "eval": {"completed"},
    "gate": {"passed", "blocked"},
}
PIPELINE_STAGE_ALLOWED_STATUSES = {
    "prepare": {"pending", "completed", "failed"},
    "train": {"pending", "completed", "failed"},
    "eval_set": {"pending", "exported", "validated", "failed"},
    "eval": {"pending", "completed", "failed"},
    "gate": {"pending", "passed", "blocked", "failed"},
}
PIPELINE_TRAINER_LABEL = "pipeline-trainer"
PIPELINE_EVALUATOR_LABEL = "pipeline-evaluator"
PIPELINE_EXIT_CODE_2_CODES = {"USAGE", "CONFIG_INVALID", "GATE_CONFIG_INVALID"}
PIPELINE_POLICY = {
    "schema": "bench-observation-training-pipeline-policy.v1",
    "stage_order": list(PIPELINE_STAGES),
    "stage_files": {stage: list(files) for stage, files in PIPELINE_STAGE_FILES.items()},
    "fail_fast": True,
    "reuse_policy": "input_digest_match_then_stage_digest_verification",
    "stage_digest": "sha256(canonical_json({filename: sha256(file_bytes)}))",
    "input_digest": "sha256(canonical_json(input_binding))",
    "labels": {"trainer": PIPELINE_TRAINER_LABEL, "evaluator": PIPELINE_EVALUATOR_LABEL},
    "gate_baseline": "registry_active_report",
}
BENCH_OBS_CLI = Path(__file__).resolve().parents[3] / "scripts" / "bench_obs.py"
_ACTIVE_ERROR_TAIL_CHARS = 2000

_MANIFEST_KEYS = frozenset(
    {
        "schema",
        "pipeline_id",
        "status",
        "failed_stage",
        "error",
        "input_digest",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "job_id",
        "config_hash",
        "run_id",
        "adapter_id",
        "adapter_digest",
        "eval_set_digest",
        "eval_set_manifest_sha256",
        "eval_run_id",
        "report_id",
        "gate_id",
        "active_before",
        "active_after",
        "inputs",
        "stages",
        "policy",
    }
)
_INPUTS_KEYS = frozenset(
    {
        "package_dir",
        "config_path",
        "gate_path",
        "registry_dir",
        "eval_set_dir",
        "trainer_command_digest",
        "evaluator_command_digest",
        "gate_config_digest",
    }
)
_STAGE_ENTRY_KEYS = frozenset({"status", "dir", "digest"})
_PACKAGE_BINDING_KEYS = ("package_id", "dataset_id", "package_manifest_sha256")


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def _digest(value: Any) -> str:
    return _loop._sha256_text(_loop._canonical_json(value))


def _parse_command(value: Any, label: str) -> list[str]:
    if not isinstance(value, str):
        raise _loop.TrainingLoopError("USAGE", f"{label} command must be a string")
    try:
        argv = shlex.split(value)
    except ValueError as exc:
        raise _loop.TrainingLoopError(
            "USAGE", f"{label} command is not valid shell syntax: {exc}"
        ) from exc
    if not argv:
        raise _loop.TrainingLoopError("USAGE", f"{label} command must not be empty")
    return argv


def _load_config(config_path: Path) -> tuple[dict[str, Any], str, int]:
    raw = _loop._read_json(config_path, "CONFIG_INVALID", "training config")
    return _loop._validate_training_config(raw)


def _load_gate(gate_path: Path) -> tuple[dict[str, Any], str]:
    raw = _loop._read_json(gate_path, "GATE_CONFIG_INVALID", "gate config")
    normalized = _loop._validate_gate_config(raw)
    return normalized, _digest(normalized)


def _stage_files_map(
    stage_dir: Path, names: tuple[str, ...], *, missing_code: str
) -> dict[str, str]:
    files: dict[str, str] = {}
    for name in names:
        path = stage_dir / name
        try:
            if not path.is_file():
                raise FileNotFoundError(f"missing stage artifact: {path}")
            files[name] = _loop._sha256_file(path)
        except OSError as exc:
            raise _loop.TrainingLoopError(
                missing_code,
                f"stage artifact missing or unreadable: {path}",
                {"file": name, "error": str(exc)},
            ) from exc
    return files


def _stage_digest(
    stage_dir: Path, names: tuple[str, ...], *, missing_code: str
) -> tuple[str, dict[str, str]]:
    files = _stage_files_map(stage_dir, names, missing_code=missing_code)
    return _digest(files), files


def _run_subcommand(argv: list[str]) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            [sys.executable, str(BENCH_OBS_CLI), *argv],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
    except OSError as exc:
        raise _loop.TrainingLoopError(
            "PIPELINE_STAGE_FAILED", f"cannot start bench_obs CLI: {exc}"
        ) from exc


def _parse_stderr_error(stderr: str) -> Optional[dict[str, Any]]:
    if not stderr:
        return None
    lines = [line for line in stderr.splitlines() if line.strip()]
    for line in reversed(lines):
        if ": " not in line:
            continue
        _prefix, _sep, payload = line.partition(": ")
        try:
            doc = json.loads(payload)
        except Exception:  # noqa: BLE001 - not a structured error line
            continue
        if isinstance(doc, dict) and isinstance(doc.get("code"), str) and doc["code"]:
            error: dict[str, Any] = {
                "code": doc["code"],
                "message": str(doc.get("message", "")),
            }
            if doc.get("details") is not None:
                error["details"] = doc["details"]
            return error
    return None


def _stage_error_from_process(
    stage: str, subcommand: str, proc: subprocess.CompletedProcess
) -> _loop.TrainingLoopError:
    parsed = _parse_stderr_error(proc.stderr or "")
    if parsed is not None:
        return _loop.TrainingLoopError(
            parsed["code"], parsed["message"], parsed.get("details")
        )
    return _loop.TrainingLoopError(
        "PIPELINE_STAGE_FAILED",
        f"{subcommand} exited with code {proc.returncode}",
        {
            "stage": stage,
            "exit_code": proc.returncode,
            "stderr_tail": (proc.stderr or "")[-_ACTIVE_ERROR_TAIL_CHARS:],
        },
    )


def pipeline_exit_code(exc: _loop.TrainingLoopError) -> int:
    return 2 if exc.code in PIPELINE_EXIT_CODE_2_CODES else 1


# ---------------------------------------------------------------------------
# Input binding and manifest skeleton
# ---------------------------------------------------------------------------


def _build_input_binding(
    *,
    admission: dict[str, Any],
    config_hash: str,
    package_dir: Path,
    config_path: Path,
    gate_path: Path,
    registry_dir: Path,
    eval_set_dir: Path,
    trainer_command_digest: str,
    evaluator_command_digest: str,
    gate_config_digest: str,
) -> tuple[dict[str, Any], dict[str, Any], str, str]:
    binding = {
        "schema": PIPELINE_INPUTS_SCHEMA,
        "package_id": admission.get("package_id"),
        "dataset_id": admission.get("dataset_id"),
        "package_manifest_sha256": admission.get("package_manifest_sha256"),
        "config_hash": config_hash,
        "package_dir": str(package_dir),
        "config_path": str(config_path),
        "gate_path": str(gate_path),
        "registry_dir": str(registry_dir),
        "eval_set_dir": str(eval_set_dir),
        "trainer_command_digest": trainer_command_digest,
        "evaluator_command_digest": evaluator_command_digest,
        "gate_config_digest": gate_config_digest,
    }
    input_digest = _digest(binding)
    pipeline_id = "obs-pipeline-" + input_digest[:16]
    inputs_block = {
        "package_dir": binding["package_dir"],
        "config_path": binding["config_path"],
        "gate_path": binding["gate_path"],
        "registry_dir": binding["registry_dir"],
        "eval_set_dir": binding["eval_set_dir"],
        "trainer_command_digest": trainer_command_digest,
        "evaluator_command_digest": evaluator_command_digest,
        "gate_config_digest": gate_config_digest,
    }
    return binding, inputs_block, input_digest, pipeline_id


def _empty_stages() -> dict[str, dict[str, Any]]:
    return {stage: {"status": "pending", "dir": None, "digest": None} for stage in PIPELINE_STAGES}


def _new_manifest(
    *, inputs_block: dict[str, Any], input_digest: str, pipeline_id: str
) -> dict[str, Any]:
    return {
        "schema": PIPELINE_MANIFEST_SCHEMA,
        "pipeline_id": pipeline_id,
        "status": "failed",
        "failed_stage": None,
        "error": None,
        "input_digest": input_digest,
        "package_id": None,
        "dataset_id": None,
        "package_manifest_sha256": None,
        "job_id": None,
        "config_hash": None,
        "run_id": None,
        "adapter_id": None,
        "adapter_digest": None,
        "eval_set_digest": None,
        "eval_set_manifest_sha256": None,
        "eval_run_id": None,
        "report_id": None,
        "gate_id": None,
        "active_before": None,
        "active_after": None,
        "inputs": inputs_block,
        "stages": _empty_stages(),
        "policy": PIPELINE_POLICY,
    }


_STAGE_BINDING_FIELDS = {
    "prepare": ("package_id", "dataset_id", "package_manifest_sha256", "job_id", "config_hash"),
    "train": ("run_id", "adapter_id", "adapter_digest"),
    "eval_set": ("eval_set_manifest_sha256",),
    "eval": ("eval_set_digest", "eval_run_id", "report_id"),
    "gate": ("gate_id", "active_before", "active_after"),
}


def _reset_stage_bindings(manifest: dict[str, Any], stage: str) -> None:
    for field in _STAGE_BINDING_FIELDS[stage]:
        manifest[field] = None


# ---------------------------------------------------------------------------
# Existing manifest validation and reuse verification
# ---------------------------------------------------------------------------


def _invalid_manifest(message: str, details: Optional[dict[str, Any]] = None) -> _loop.TrainingLoopError:
    return _loop.TrainingLoopError("PIPELINE_MANIFEST_INVALID", message, details)


def _validate_manifest_shape(doc: dict[str, Any]) -> None:
    if set(doc.keys()) != _MANIFEST_KEYS:
        raise _invalid_manifest(
            "pipeline manifest keys do not match the v1 contract",
            {"missing": sorted(_MANIFEST_KEYS - set(doc.keys())), "extra": sorted(set(doc.keys()) - _MANIFEST_KEYS)},
        )
    if not isinstance(doc.get("input_digest"), str) or not doc["input_digest"]:
        raise _invalid_manifest("pipeline manifest input_digest must be a non-empty string")
    inputs = doc.get("inputs")
    if not isinstance(inputs, dict) or set(inputs.keys()) != _INPUTS_KEYS:
        raise _invalid_manifest("pipeline manifest inputs block must have exactly 8 keys")
    status = doc.get("status")
    if status not in ("completed", "gate_blocked", "failed"):
        raise _invalid_manifest(f"pipeline manifest status is invalid: {status!r}")
    stages = doc.get("stages")
    if not isinstance(stages, dict) or set(stages.keys()) != set(PIPELINE_STAGES):
        raise _invalid_manifest("pipeline manifest stages must contain exactly the five pipeline stages")
    seen_unfinished = False
    done_count = 0
    for stage in PIPELINE_STAGES:
        entry = stages.get(stage)
        if not isinstance(entry, dict) or set(entry.keys()) != _STAGE_ENTRY_KEYS:
            raise _invalid_manifest(f"stage entry is malformed: {stage}")
        entry_status = entry.get("status")
        if entry_status not in PIPELINE_STAGE_ALLOWED_STATUSES[stage]:
            raise _invalid_manifest(
                f"stage status is invalid: {stage}", {"stage": stage, "status": entry_status}
            )
        dir_value = entry.get("dir")
        digest_value = entry.get("digest")
        if dir_value is not None and (not isinstance(dir_value, str) or not dir_value):
            raise _invalid_manifest(f"stage dir is invalid: {stage}")
        if digest_value is not None and (not isinstance(digest_value, str) or not digest_value):
            raise _invalid_manifest(f"stage digest is invalid: {stage}")
        is_done = entry_status in PIPELINE_STAGE_DONE_STATUSES[stage]
        if entry_status == "pending":
            if dir_value is not None or digest_value is not None:
                raise _invalid_manifest(f"pending stage must have null dir and digest: {stage}")
        elif entry_status == "failed":
            if digest_value is not None or dir_value is None:
                raise _invalid_manifest(f"failed stage must record dir and null digest: {stage}")
        else:
            if digest_value is None or dir_value is None:
                raise _invalid_manifest(f"done stage must record dir and digest: {stage}")
        if is_done:
            if seen_unfinished:
                raise _invalid_manifest("done stage appears after an unfinished stage")
            done_count += 1
        else:
            seen_unfinished = True

    failed_stage = doc.get("failed_stage")
    error = doc.get("error")
    if status == "completed" or status == "gate_blocked":
        if failed_stage is not None or error is not None:
            raise _invalid_manifest("completed/gate_blocked manifest must have null failed_stage and error")
        if done_count != len(PIPELINE_STAGES):
            raise _invalid_manifest("completed/gate_blocked manifest requires all stages done")
        expected_gate = "passed" if status == "completed" else "blocked"
        if stages["gate"]["status"] != expected_gate:
            raise _invalid_manifest(
                f"manifest status={status} requires stages.gate.status={expected_gate}"
            )
    else:
        if failed_stage not in PIPELINE_STAGES:
            raise _invalid_manifest("failed manifest must name a valid failed_stage")
        if done_count >= len(PIPELINE_STAGES) or PIPELINE_STAGES[done_count] != failed_stage:
            raise _invalid_manifest("failed_stage must be the first unfinished stage")
        if stages[failed_stage]["status"] != "failed" or stages[failed_stage]["digest"] is not None:
            raise _invalid_manifest("failed_stage entry must have status=failed and digest=null")
        for later in PIPELINE_STAGES[done_count + 1 :]:
            if stages[later]["status"] != "pending":
                raise _invalid_manifest(f"stages after failed_stage must be pending: {later}")
        if not isinstance(error, dict):
            raise _invalid_manifest("failed manifest must carry an error object")
        if not isinstance(error.get("code"), str) or not error["code"]:
            raise _invalid_manifest("failed manifest error.code must be a non-empty string")
        if not isinstance(error.get("message"), str):
            raise _invalid_manifest("failed manifest error.message must be a string")


def _read_existing_manifest(out_abs: Path) -> Optional[dict[str, Any]]:
    path = out_abs / PIPELINE_MANIFEST_FILE
    if not path.exists():
        return None
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise _invalid_manifest(f"pipeline manifest is not valid JSON: {exc}") from exc
    if not isinstance(doc, dict):
        raise _invalid_manifest("pipeline manifest must be a JSON object")
    if doc.get("schema") != PIPELINE_MANIFEST_SCHEMA:
        raise _invalid_manifest(
            f"pipeline manifest schema mismatch: {doc.get('schema')!r}"
        )
    _validate_manifest_shape(doc)
    return doc


def _canonical_stage_dir(stage: str, out_abs: Path, eval_abs: Path) -> Path:
    if stage == "eval_set":
        return eval_abs
    return out_abs / stage


def _verify_train_adapter_artifacts(train_dir: Path) -> None:
    run_path = train_dir / "training_run.json"
    try:
        run = json.loads(run_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            f"training_run.json is not readable JSON: {exc}",
            {"stage": "train", "reason": "training_run_invalid"},
        ) from exc
    if not isinstance(run, dict):
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            "training_run.json must be a JSON object",
            {"stage": "train", "reason": "training_run_invalid"},
        )
    adapter_block = run.get("adapter")
    adapter_dir_value = run.get("adapter_dir")
    if not isinstance(adapter_block, dict) or not isinstance(adapter_dir_value, str):
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            "training_run.json adapter binding is malformed",
            {"stage": "train", "reason": "training_run_invalid"},
        )
    canonical_adapter = train_dir / "adapter"
    try:
        normalized = _loop._normalize_path(adapter_dir_value)
    except Exception as exc:  # noqa: BLE001
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            f"training_run.adapter_dir is invalid: {exc}",
            {"stage": "train", "reason": "adapter_dir_invalid"},
        ) from exc
    if normalized != canonical_adapter:
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            "training_run.adapter_dir does not match the pipeline adapter directory",
            {
                "stage": "train",
                "reason": "adapter_dir_mismatch",
                "expected": str(canonical_adapter),
                "actual": str(normalized),
            },
        )
    try:
        files, digest = _loop._adapter_files(canonical_adapter)
    except _loop.TrainingLoopError as exc:
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            f"adapter directory verification failed: {exc}",
            {"stage": "train", "reason": exc.code},
        ) from exc
    if adapter_block.get("adapter_digest") != digest or adapter_block.get("files") != files:
        raise _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            "adapter directory files do not match training_run.adapter",
            {
                "stage": "train",
                "reason": "adapter_files_mismatch",
                "expected_digest": adapter_block.get("adapter_digest"),
                "actual_digest": digest,
            },
        )


def _verify_reused_artifacts(existing: dict[str, Any], *, out_abs: Path, eval_abs: Path) -> None:
    stages = existing["stages"]
    for stage in PIPELINE_STAGES:
        entry = stages[stage]
        if entry["digest"] is None:
            continue
        canonical = _canonical_stage_dir(stage, out_abs, eval_abs)
        if entry["dir"] != str(canonical):
            raise _loop.TrainingLoopError(
                "PIPELINE_ARTIFACT_TAMPERED",
                f"stage directory does not match canonical path: {stage}",
                {
                    "stage": stage,
                    "field": "dir",
                    "expected": str(canonical),
                    "actual": entry["dir"],
                },
            )
        actual_digest, _files = _stage_digest(
            canonical,
            PIPELINE_STAGE_FILES[stage],
            missing_code="PIPELINE_ARTIFACT_TAMPERED",
        )
        if actual_digest != entry["digest"]:
            raise _loop.TrainingLoopError(
                "PIPELINE_ARTIFACT_TAMPERED",
                f"stage artifact digest mismatch: {stage}",
                {"stage": stage, "expected": entry["digest"], "actual": actual_digest},
            )
        if stage == "train":
            _verify_train_adapter_artifacts(canonical)


# ---------------------------------------------------------------------------
# Stage executors
# ---------------------------------------------------------------------------


def _fail_stage(ctx: dict[str, Any], stage: str, error: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    manifest["status"] = "failed"
    manifest["failed_stage"] = stage
    manifest["error"] = error
    manifest["stages"][stage] = {
        "status": "failed",
        "dir": str(_canonical_stage_dir(stage, ctx["out_abs"], ctx["eval_abs"])),
        "digest": None,
    }


def _active_projection_or_fallback(registry_abs: Path, fallback: Any) -> Any:
    try:
        return _loop._active_projection(_loop._read_registry(registry_abs)["active"])
    except _loop.TrainingLoopError:
        return fallback


def _run_prepare(ctx: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    stage_dir = ctx["out_abs"] / "prepare"
    proc = _run_subcommand(
        [
            "prepare-training-job",
            "--package",
            str(ctx["package_abs"]),
            "--config",
            str(ctx["config_abs"]),
            "--out",
            str(stage_dir),
        ]
    )
    if proc.returncode != 0:
        err = _stage_error_from_process("prepare", "prepare-training-job", proc)
        _fail_stage(ctx, "prepare", err.as_dict())
        return
    try:
        job = _loop._read_json(
            stage_dir / "training_job.json", "PIPELINE_STAGE_FAILED", "training job manifest"
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "prepare", exc.as_dict())
        return
    package_block = job.get("package") if isinstance(job.get("package"), dict) else {}
    manifest["package_id"] = package_block.get("package_id")
    manifest["dataset_id"] = package_block.get("dataset_id")
    manifest["package_manifest_sha256"] = package_block.get("package_manifest_sha256")
    manifest["job_id"] = job.get("job_id")
    manifest["config_hash"] = job.get("config_hash")
    try:
        digest, _files = _stage_digest(
            stage_dir,
            PIPELINE_STAGE_FILES["prepare"],
            missing_code="PIPELINE_STAGE_FAILED",
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "prepare", exc.as_dict())
        return
    manifest["stages"]["prepare"] = {
        "status": "completed",
        "dir": str(stage_dir),
        "digest": digest,
    }


def _run_train(ctx: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    out_abs = ctx["out_abs"]
    stage_dir = out_abs / "train"
    proc = _run_subcommand(
        [
            "run-training-job",
            "--job",
            str(out_abs / "prepare"),
            "--adapter-dir",
            str(stage_dir / "adapter"),
            "--trainer-command",
            ctx["trainer_command"],
            "--trainer-label",
            PIPELINE_TRAINER_LABEL,
            "--out",
            str(stage_dir),
        ]
    )
    if proc.returncode != 0:
        err = _stage_error_from_process("train", "run-training-job", proc)
        _fail_stage(ctx, "train", err.as_dict())
        return
    try:
        run = _loop._read_json(
            stage_dir / "training_run.json", "PIPELINE_STAGE_FAILED", "training run record"
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "train", exc.as_dict())
        return
    if run.get("config_hash") != manifest.get("config_hash"):
        err = _loop.TrainingLoopError(
            "PIPELINE_ARTIFACT_TAMPERED",
            "training_run.config_hash does not match training_job.config_hash",
            {
                "stage": "train",
                "expected": manifest.get("config_hash"),
                "actual": run.get("config_hash"),
            },
        )
        _fail_stage(ctx, "train", err.as_dict())
        return
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    manifest["run_id"] = run.get("run_id")
    manifest["adapter_id"] = adapter.get("adapter_id")
    manifest["adapter_digest"] = adapter.get("adapter_digest")
    try:
        digest, _files = _stage_digest(
            stage_dir,
            PIPELINE_STAGE_FILES["train"],
            missing_code="PIPELINE_STAGE_FAILED",
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "train", exc.as_dict())
        return
    manifest["stages"]["train"] = {
        "status": "completed",
        "dir": str(stage_dir),
        "digest": digest,
    }


def _run_eval_set(ctx: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    eval_abs = ctx["eval_abs"]
    package_abs = ctx["package_abs"]
    admission = ctx["admission"]
    if not eval_abs.exists():
        proc = _run_subcommand(
            ["export-eval-set", "--package", str(package_abs), "--out", str(eval_abs)]
        )
        if proc.returncode != 0:
            err = _stage_error_from_process("eval_set", "export-eval-set", proc)
            _fail_stage(ctx, "eval_set", err.as_dict())
            return
        try:
            digest, files = _stage_digest(
                eval_abs,
                PIPELINE_STAGE_FILES["eval_set"],
                missing_code="PIPELINE_STAGE_FAILED",
            )
        except _loop.TrainingLoopError as exc:
            _fail_stage(ctx, "eval_set", exc.as_dict())
            return
        manifest["eval_set_manifest_sha256"] = files["eval_set_manifest.json"]
        manifest["stages"]["eval_set"] = {
            "status": "exported",
            "dir": str(eval_abs),
            "digest": digest,
        }
        return

    manifest_path = eval_abs / "eval_set_manifest.json"
    try:
        frozen = _loop._read_json(manifest_path, "EVAL_SET_INVALID", "eval set manifest")
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "eval_set", exc.as_dict())
        return
    expected = {key: admission.get(key) for key in _PACKAGE_BINDING_KEYS}
    actual = {key: frozen.get(key) for key in _PACKAGE_BINDING_KEYS}
    mismatched = [key for key in _PACKAGE_BINDING_KEYS if actual[key] != expected[key]]
    if mismatched:
        err = _loop.TrainingLoopError(
            "EVAL_SET_PACKAGE_MISMATCH",
            "frozen eval set does not belong to the admitted package",
            {"mismatched": mismatched, "expected": expected, "actual": actual},
        )
        _fail_stage(ctx, "eval_set", err.as_dict())
        return
    proc = _run_subcommand(
        ["validate-eval-set", "--package", str(package_abs), "--eval-set", str(eval_abs)]
    )
    validation: Any = None
    if (proc.stdout or "").strip():
        try:
            validation = json.loads(proc.stdout)
        except Exception:  # noqa: BLE001
            validation = None
    if proc.returncode == 0:
        if not (isinstance(validation, dict) and validation.get("valid") is True):
            err = _loop.TrainingLoopError(
                "PIPELINE_STAGE_FAILED",
                "validate-eval-set did not report valid=true",
                {
                    "stage": "eval_set",
                    "exit_code": proc.returncode,
                    "stderr_tail": (proc.stderr or "")[-_ACTIVE_ERROR_TAIL_CHARS:],
                },
            )
            _fail_stage(ctx, "eval_set", err.as_dict())
            return
        try:
            digest, _files = _stage_digest(
                eval_abs,
                PIPELINE_STAGE_FILES["eval_set"],
                missing_code="PIPELINE_STAGE_FAILED",
            )
        except _loop.TrainingLoopError as exc:
            _fail_stage(ctx, "eval_set", exc.as_dict())
            return
        manifest["stages"]["eval_set"] = {
            "status": "validated",
            "dir": str(eval_abs),
            "digest": digest,
        }
        return
    if (
        isinstance(validation, dict)
        and validation.get("valid") is False
        and isinstance(validation.get("errors"), list)
    ):
        errors = validation.get("errors") or []
        codes = [entry.get("code") for entry in errors if isinstance(entry, dict)]
        chosen = None
        for candidate in ("EVAL_SET_LEAKAGE", "PACKAGE_INVALID", "EVAL_SET_INVALID"):
            if candidate in codes:
                chosen = candidate
                break
        if chosen is None:
            chosen = "EVAL_SET_INVALID"
        message = None
        for entry in errors:
            if isinstance(entry, dict) and entry.get("code") == chosen and entry.get("message"):
                message = str(entry["message"])
                break
        if not message:
            message = f"eval set validation failed: {validation.get('failed_checks')}"
        err = _loop.TrainingLoopError(
            chosen,
            message,
            {
                "failed_checks": validation.get("failed_checks") or [],
                "errors": errors,
            },
        )
        _fail_stage(ctx, "eval_set", err.as_dict())
        return
    err = _stage_error_from_process("eval_set", "validate-eval-set", proc)
    _fail_stage(ctx, "eval_set", err.as_dict())


def _run_eval(ctx: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    out_abs = ctx["out_abs"]
    stage_dir = out_abs / "eval"
    proc = _run_subcommand(
        [
            "run-eval",
            "--run",
            str(out_abs / "train"),
            "--eval-set",
            str(ctx["eval_abs"]),
            "--evaluator-command",
            ctx["evaluator_command"],
            "--evaluator-label",
            PIPELINE_EVALUATOR_LABEL,
            "--out",
            str(stage_dir),
        ]
    )
    if proc.returncode != 0:
        err = _stage_error_from_process("eval", "run-eval", proc)
        _fail_stage(ctx, "eval", err.as_dict())
        return
    try:
        eval_run = _loop._read_json(
            stage_dir / "eval_run.json", "PIPELINE_STAGE_FAILED", "eval run record"
        )
        eval_report = _loop._read_json(
            stage_dir / "eval_report.json", "PIPELINE_STAGE_FAILED", "eval report"
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "eval", exc.as_dict())
        return
    if (
        eval_run.get("report_id") != eval_report.get("report_id")
        or eval_run.get("eval_set_digest") != eval_report.get("eval_set_digest")
    ):
        err = _loop.TrainingLoopError(
            "EVAL_REPORT_INVALID",
            "eval_run.json and eval_report.json are inconsistent",
            {
                "stage": "eval",
                "run_report_id": eval_run.get("report_id"),
                "report_report_id": eval_report.get("report_id"),
                "run_eval_set_digest": eval_run.get("eval_set_digest"),
                "report_eval_set_digest": eval_report.get("eval_set_digest"),
            },
        )
        _fail_stage(ctx, "eval", err.as_dict())
        return
    try:
        digest, _files = _stage_digest(
            stage_dir,
            PIPELINE_STAGE_FILES["eval"],
            missing_code="PIPELINE_STAGE_FAILED",
        )
    except _loop.TrainingLoopError as exc:
        _fail_stage(ctx, "eval", exc.as_dict())
        return
    manifest["eval_run_id"] = eval_run.get("eval_run_id")
    manifest["report_id"] = eval_report.get("report_id")
    manifest["eval_set_digest"] = eval_report.get("eval_set_digest")
    manifest["stages"]["eval"] = {
        "status": "completed",
        "dir": str(stage_dir),
        "digest": digest,
    }


def _run_gate(ctx: dict[str, Any]) -> None:
    manifest = ctx["manifest"]
    out_abs = ctx["out_abs"]
    registry_abs = ctx["registry_abs"]
    stage_dir = out_abs / "gate"
    result_path = stage_dir / "gate_result.json"
    try:
        registry = _loop._read_registry(registry_abs)
        active_before = _loop._active_projection(registry.get("active"))
    except _loop.TrainingLoopError as exc:
        manifest["active_before"] = None
        manifest["active_after"] = None
        _fail_stage(ctx, "gate", exc.as_dict())
        return
    manifest["active_before"] = active_before
    proc = _run_subcommand(
        [
            "apply-eval-gate",
            "--registry",
            str(registry_abs),
            "--run",
            str(out_abs / "train"),
            "--report",
            str(out_abs / "eval" / "eval_report.json"),
            "--gate",
            str(ctx["gate_abs"]),
            "--out",
            str(result_path),
        ]
    )
    parsed_stdout: Any = None
    if (proc.stdout or "").strip():
        try:
            parsed_stdout = json.loads(proc.stdout)
        except Exception:  # noqa: BLE001
            parsed_stdout = None
    gate_result: Any = None
    if result_path.is_file():
        try:
            gate_result = json.loads(result_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            gate_result = None
    passed_stdout = isinstance(parsed_stdout, dict) and parsed_stdout.get("passed") is True
    blocked_stdout = isinstance(parsed_stdout, dict) and parsed_stdout.get("passed") is False
    if proc.returncode == 0 and passed_stdout and isinstance(gate_result, dict):
        try:
            digest, _files = _stage_digest(
                stage_dir,
                PIPELINE_STAGE_FILES["gate"],
                missing_code="PIPELINE_STAGE_FAILED",
            )
        except _loop.TrainingLoopError as exc:
            manifest["active_after"] = _active_projection_or_fallback(registry_abs, active_before)
            _fail_stage(ctx, "gate", exc.as_dict())
            return
        manifest["gate_id"] = gate_result.get("gate_id")
        manifest["active_after"] = _active_projection_or_fallback(registry_abs, active_before)
        manifest["stages"]["gate"] = {
            "status": "passed",
            "dir": str(stage_dir),
            "digest": digest,
        }
        manifest["status"] = "completed"
        manifest["failed_stage"] = None
        manifest["error"] = None
        return
    if (
        proc.returncode == 1
        and blocked_stdout
        and isinstance(gate_result, dict)
        and gate_result.get("passed") is False
    ):
        try:
            digest, _files = _stage_digest(
                stage_dir,
                PIPELINE_STAGE_FILES["gate"],
                missing_code="PIPELINE_STAGE_FAILED",
            )
        except _loop.TrainingLoopError as exc:
            manifest["active_after"] = _active_projection_or_fallback(registry_abs, active_before)
            _fail_stage(ctx, "gate", exc.as_dict())
            return
        manifest["gate_id"] = gate_result.get("gate_id")
        manifest["active_after"] = _active_projection_or_fallback(registry_abs, active_before)
        manifest["stages"]["gate"] = {
            "status": "blocked",
            "dir": str(stage_dir),
            "digest": digest,
        }
        manifest["status"] = "gate_blocked"
        manifest["failed_stage"] = None
        manifest["error"] = None
        return
    parsed_error = _parse_stderr_error(proc.stderr or "")
    if parsed_error is not None:
        err = _loop.TrainingLoopError(
            parsed_error["code"], parsed_error["message"], parsed_error.get("details")
        )
    else:
        err = _loop.TrainingLoopError(
            "PIPELINE_STAGE_FAILED",
            f"apply-eval-gate exited with code {proc.returncode}",
            {
                "stage": "gate",
                "exit_code": proc.returncode,
                "stderr_tail": (proc.stderr or "")[-_ACTIVE_ERROR_TAIL_CHARS:],
            },
        )
    manifest["active_after"] = _active_projection_or_fallback(registry_abs, active_before)
    _fail_stage(ctx, "gate", err.as_dict())


_STAGE_RUNNERS = {
    "prepare": _run_prepare,
    "train": _run_train,
    "eval_set": _run_eval_set,
    "eval": _run_eval,
    "gate": _run_gate,
}


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------


def run_training_pipeline(
    *,
    package_dir: str | Path,
    config_path: str | Path,
    eval_set_dir: str | Path,
    trainer_command: str,
    evaluator_command: str,
    gate_path: str | Path,
    registry_dir: str | Path,
    out_dir: str | Path,
) -> tuple[dict[str, Any], bool]:
    """Run (or resume / verify) the five-stage training pipeline for one OUT."""
    # 1. Preflight validation, strictly ordered; nothing under OUT is created
    #    or modified until every preflight check has passed.
    config_abs = _loop._normalize_path(config_path)
    gate_abs = _loop._normalize_path(gate_path)
    registry_abs = _loop._normalize_path(registry_dir)
    eval_abs = _loop._normalize_path(eval_set_dir)
    package_abs = _loop._normalize_path(package_dir)
    out_abs = _loop._normalize_path(out_dir)

    _canonical_config, config_hash, _seed = _load_config(config_abs)
    _normalized_gate, gate_config_digest = _load_gate(gate_abs)
    trainer_argv = _parse_command(trainer_command, "trainer")
    evaluator_argv = _parse_command(evaluator_command, "evaluator")
    trainer_command_digest = _digest(trainer_argv)
    evaluator_command_digest = _digest(evaluator_argv)
    admission = _loop.admit_training_package(package_abs, require_ready=True)

    _binding, inputs_block, input_digest, pipeline_id = _build_input_binding(
        admission=admission,
        config_hash=config_hash,
        package_dir=package_abs,
        config_path=config_abs,
        gate_path=gate_abs,
        registry_dir=registry_abs,
        eval_set_dir=eval_abs,
        trainer_command_digest=trainer_command_digest,
        evaluator_command_digest=evaluator_command_digest,
        gate_config_digest=gate_config_digest,
    )

    existing = _read_existing_manifest(out_abs)
    reused: set[str] = set()
    if existing is not None:
        if existing.get("input_digest") != input_digest:
            raise _loop.TrainingLoopError(
                "PIPELINE_INPUT_CHANGED",
                "pipeline inputs changed for an existing output directory",
                {
                    "out_dir": str(out_abs),
                    "expected_input_digest": existing.get("input_digest"),
                    "actual_input_digest": input_digest,
                    "expected_pipeline_id": existing.get("pipeline_id"),
                    "actual_pipeline_id": pipeline_id,
                },
            )
        _verify_reused_artifacts(existing, out_abs=out_abs, eval_abs=eval_abs)
        if existing["status"] in ("completed", "gate_blocked"):
            return existing, True
        manifest = json.loads(json.dumps(existing))
        reused = {
            stage
            for stage in PIPELINE_STAGES
            if manifest["stages"][stage]["status"]
            in PIPELINE_STAGE_DONE_STATUSES[stage]
            and manifest["stages"][stage]["digest"] is not None
        }
    else:
        manifest = _new_manifest(
            inputs_block=inputs_block,
            input_digest=input_digest,
            pipeline_id=pipeline_id,
        )

    manifest["status"] = None
    manifest["failed_stage"] = None
    manifest["error"] = None
    ctx: dict[str, Any] = {
        "manifest": manifest,
        "out_abs": out_abs,
        "eval_abs": eval_abs,
        "package_abs": package_abs,
        "config_abs": config_abs,
        "gate_abs": gate_abs,
        "registry_abs": registry_abs,
        "admission": admission,
        "trainer_command": trainer_command,
        "evaluator_command": evaluator_command,
    }

    # 2. Stage execution in order, fail-fast; done stages are reused as-is.
    for stage in PIPELINE_STAGES:
        if stage in reused:
            continue
        manifest["stages"][stage] = {"status": "pending", "dir": None, "digest": None}
        _reset_stage_bindings(manifest, stage)
        try:
            _STAGE_RUNNERS[stage](ctx)
        except _loop.TrainingLoopError as exc:
            _fail_stage(ctx, stage, exc.as_dict())
        if manifest["status"] == "failed":
            break

    # 3. Persist manifest (fresh success, resumed success or failed state).
    _loop._write_json(out_abs / PIPELINE_MANIFEST_FILE, manifest)
    return manifest, False