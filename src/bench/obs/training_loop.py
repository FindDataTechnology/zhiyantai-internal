"""Training / evaluation / adapter registry loop over validated training packages.

This module closes the contract side of ``ability-training`` O5 without
pretending to be a GPU training platform:

1. ``build_training_job`` admits a package only after ``validate-package`` says
   it is valid and the recorded readiness gate says it is ready; it then writes
   a deterministic job manifest binding package_id / dataset_id / file digests /
   config hash / seed.
2. ``run_training_job`` executes an external trainer command (or consumes a
   prebuilt adapter directory for contract smoke tests), re-verifies that the
   admitted package did not change, and records adapter file digests plus a
   deterministic run record.  Real QLoRA/SFT training stays outside this module.
3. ``build_eval_report`` aggregates per-sample evaluator output over a fixed
   eval set into overall and per-ability metrics, preserving sample counts and
   explicit null/missing signals (missing metrics are never guessed or zeroed).
4. ``evaluate_adapter_gate`` evaluates absolute and drop-vs-baseline thresholds
   and returns named failure reasons.
5. ``apply_adapter_gate`` / ``rollback_adapter`` maintain an append-only
   adapter registry: blocked candidates never move the active pointer and keep
   the previous active binding as rollback basis; promoted adapters record the
   exact package_id / dataset_id / input digests / config hash / seed / eval
   report they came from.

No wall-clock timestamps are stored in deterministic records; ids are derived
from canonical JSON hashes so the same inputs reproduce the same evidence chain.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import shlex
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable, Optional

from src.bench.obs import export as obs_export

TRAINING_JOB_SCHEMA = "bench-observation-training-job.v1"
TRAINING_RUN_SCHEMA = "bench-observation-training-run.v1"
EVAL_REPORT_SCHEMA = "bench-observation-eval-report.v1"
ADAPTER_GATE_RESULT_SCHEMA = "bench-observation-adapter-gate.v1"
ADAPTER_RECORD_SCHEMA = "bench-observation-adapter.v1"
ADAPTER_REGISTRY_SCHEMA = "bench-observation-adapter-registry.v1"

TRAINING_JOB_POLICY = {
    "scope": "admit only validated + readiness-ready training packages; no training is started for blocked/invalid packages",
    "binding": "job_id deterministically hashes package_id, dataset_id, package_manifest_sha256, manifest file sha256 map, config hash and seed; no wall-clock timestamp is stored",
    "seed": "seed must be an integer and is stored verbatim; config hash covers the full canonical config object",
}
TRAINING_RUN_POLICY = {
    "scope": "run an external trainer command against the admitted package, or record a prebuilt adapter directory for contract smoke",
    "binding": "run_id deterministically hashes job_id + adapter digest; adapter_id derives from adapter digest; package evidence is re-verified before running",
    "adapter_digest": "sha256 over canonical sorted relative-path -> file sha256 map of every file in the adapter directory",
}
EVAL_REPORT_POLICY = {
    "scope": "aggregate per-sample evaluator output over one fixed eval set; does not call models or invent labels",
    "metrics": "overall and per-ability metric entries carry value (mean of numeric observations or null), n (numeric observations), null (explicit nulls), absent (result rows without that metric key); missing eval samples are listed explicitly",
    "identity": "report binds run_id / adapter_id / adapter_digest / package_id / dataset_id / eval_set digest; report_id deterministically hashes these fields and the aggregated metrics",
}
ADAPTER_GATE_POLICY = {
    "scope": "explicit thresholds over an eval report; no implicit defaults and no score fabrication",
    "thresholds": "each configured metric supports min, max, and max_drop (drop vs baseline report); max_drop is only enforced when a baseline report is available",
    "missing_values": "a thresholded metric whose value is null/missing fails with a named metric_missing/ability_metric_missing reason; min_samples_per_ability checks fixed eval-set samples per ability",
    "baseline": "when a baseline report is supplied it must cover the same eval-set digest; missing baseline metric fails with baseline_metric_missing",
}
ADAPTER_REGISTRY_POLICY = {
    "scope": "append-only adapter records + audit trail with a single active pointer",
    "blocked": "a blocked gate never moves active.json; the audit event records named failure reasons and the preserved active binding as rollback_basis",
    "promotion": "a passing gate registers the immutable adapter record, moves active.json to the new adapter and records the previous active adapter",
    "rollback": "rollback only moves active.json to a previously registered adapter and appends an audit event; old adapter records are never deleted",
}


class TrainingLoopError(ValueError):
    """Named validation/admission/runner error for the training loop."""

    def __init__(self, code: str, message: str, details: Any = None):
        super().__init__(message)
        self.code = code
        self.details = details

    def as_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": str(self),
            **({"details": self.details} if self.details is not None else {}),
        }


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _sha256_file(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _jsonl_canonical_digest(rows: Iterable[dict[str, Any]]) -> str:
    return _sha256_text("".join(_canonical_json(row) + "\n" for row in rows))


def _write_json(path: Path, document: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _read_json(path: Path, code: str, label: str) -> dict[str, Any]:
    if not path.exists():
        raise TrainingLoopError(code, f"{label} does not exist: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise TrainingLoopError(code, f"{label} is not valid JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise TrainingLoopError(code, f"{label} must be a JSON object")
    return value


def _read_jsonl(path: Path, code: str, label: str) -> list[dict[str, Any]]:
    if not path.exists():
        raise TrainingLoopError(code, f"{label} does not exist: {path}")
    rows: list[dict[str, Any]] = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except Exception as exc:  # noqa: BLE001
            raise TrainingLoopError(code, f"{label} line {line_no} is not valid JSON: {exc}") from exc
        if not isinstance(value, dict):
            raise TrainingLoopError(code, f"{label} line {line_no} must be a JSON object")
        rows.append(value)
    return rows


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _round6(value: float) -> float:
    return round(float(value), 6)


def _normalize_path(value: str | Path) -> Path:
    return Path(value).expanduser().resolve()


def _resolve_job_dir(job: str | Path) -> Path:
    path = Path(job).expanduser().resolve()
    return path.parent if path.is_file() else path


def _resolve_run_dir(run: str | Path) -> Path:
    path = Path(run).expanduser().resolve()
    return path.parent if path.is_file() else path


# ---------------------------------------------------------------------------
# 1. Package admission + training job manifest
# ---------------------------------------------------------------------------


def admit_training_package(
    package_dir: str | Path, *, require_ready: bool = True
) -> dict[str, Any]:
    """Validate a package and enforce the recorded readiness gate before training."""
    package_path = _normalize_path(package_dir)
    manifest_path = package_path / "package_manifest.json"
    if not package_path.is_dir() or not manifest_path.exists():
        raise TrainingLoopError(
            "PACKAGE_MISSING", f"training package manifest missing: {manifest_path}"
        )
    validation = obs_export.validate_training_package(package_path)
    if not validation.get("valid"):
        raise TrainingLoopError(
            "PACKAGE_INVALID",
            f"training package invalid: {validation.get('failed_checks')}",
            {"failed_checks": validation.get("failed_checks"), "warnings": validation.get("warnings")},
        )
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    readiness = manifest.get("readiness")
    if require_ready:
        if not isinstance(readiness, dict):
            raise TrainingLoopError(
                "PACKAGE_NOT_READY",
                "training package has no readiness block; refuse to admit for training",
                {"reason": "readiness_block_missing"},
            )
        if readiness.get("ready") is not True or readiness.get("status") not in (
            "ready",
            "ready_with_warnings",
        ):
            raise TrainingLoopError(
                "PACKAGE_NOT_READY",
                "training package readiness gate is not ready: "
                f"{readiness.get('failed_blockers') or readiness.get('status')}",
                {
                    "status": readiness.get("status"),
                    "ready": readiness.get("ready"),
                    "failed_blockers": readiness.get("failed_blockers") or [],
                },
            )
        if isinstance(readiness.get("failed_blockers"), list) and readiness["failed_blockers"]:
            raise TrainingLoopError(
                "PACKAGE_NOT_READY",
                "training package readiness lists failed blockers: "
                f"{readiness['failed_blockers']}",
                {"failed_blockers": readiness["failed_blockers"]},
            )
    files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    input_files_sha256 = {
        str(relative): str(entry.get("sha256"))
        for relative, entry in sorted(files.items())
        if isinstance(entry, dict)
    }
    source = manifest.get("source") if isinstance(manifest.get("source"), dict) else {}
    counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
    if int(counts.get("total_rows") or 0) < 1:
        raise TrainingLoopError(
            "PACKAGE_EMPTY", "training package has zero training rows", {"counts": counts}
        )
    return {
        "valid": True,
        "package_dir": str(package_path),
        "package_id": manifest.get("package_id"),
        "dataset_id": source.get("dataset_id"),
        "source_manifest_digest": source.get("manifest_digest"),
        "package_manifest_sha256": _sha256_bytes(manifest_bytes),
        "input_files_sha256": input_files_sha256,
        "counts": counts,
        "readiness": {
            "status": readiness.get("status") if isinstance(readiness, dict) else None,
            "ready": readiness.get("ready") if isinstance(readiness, dict) else None,
            "failed_blockers": list(readiness.get("failed_blockers") or [])
            if isinstance(readiness, dict)
            else None,
            "warnings_count": len(readiness.get("warnings") or [])
            if isinstance(readiness, dict)
            else None,
        },
        "validation": {
            "valid": validation.get("valid"),
            "failed_checks": validation.get("failed_checks") or [],
            "warnings": validation.get("warnings") or [],
        },
    }


def _validate_training_config(config: Any) -> tuple[dict[str, Any], str, int]:
    if not isinstance(config, dict):
        raise TrainingLoopError("CONFIG_INVALID", "training config must be a JSON object")
    base_model = config.get("base_model")
    if not isinstance(base_model, str) or not base_model.strip():
        raise TrainingLoopError("CONFIG_INVALID", "training config requires non-empty base_model")
    seed = config.get("seed")
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise TrainingLoopError("CONFIG_INVALID", "training config requires integer seed")
    hyperparameters = config.get("hyperparameters")
    if hyperparameters is not None and not isinstance(hyperparameters, dict):
        raise TrainingLoopError("CONFIG_INVALID", "training config hyperparameters must be an object")
    canonical = json.loads(_canonical_json(config))
    config_hash = _sha256_text(_canonical_json(canonical))
    return canonical, config_hash, seed


def build_training_job(
    package_dir: str | Path,
    config: dict[str, Any],
    out_dir: str | Path,
    *,
    require_ready: bool = True,
    generated_at: Optional[str] = None,
) -> dict[str, Any]:
    """Admit a ready package and write a deterministic training job manifest."""
    canonical_config, config_hash, seed = _validate_training_config(config)
    admission = admit_training_package(package_dir, require_ready=require_ready)
    evidence = {
        "package_id": admission["package_id"],
        "dataset_id": admission["dataset_id"],
        "source_manifest_digest": admission["source_manifest_digest"],
        "package_manifest_sha256": admission["package_manifest_sha256"],
        "input_files_sha256": admission["input_files_sha256"],
        "config_hash": config_hash,
        "seed": seed,
    }
    job_id = "obs-job-" + _sha256_text(
        _canonical_json(
            {
                "schema": TRAINING_JOB_SCHEMA,
                "package_id": evidence["package_id"],
                "dataset_id": evidence["dataset_id"],
                "package_manifest_sha256": evidence["package_manifest_sha256"],
                "input_files_sha256": evidence["input_files_sha256"],
                "config_hash": evidence["config_hash"],
                "seed": evidence["seed"],
            }
        )
    )[:16]
    document: dict[str, Any] = {
        "schema": TRAINING_JOB_SCHEMA,
        "job_id": job_id,
        "status": "admitted",
        "package": {
            "package_id": admission["package_id"],
            "dataset_id": admission["dataset_id"],
            "package_manifest_sha256": admission["package_manifest_sha256"],
            "readiness": admission["readiness"],
            "counts": admission["counts"],
        },
        "package_dir": admission["package_dir"],
        "config": canonical_config,
        "config_hash": config_hash,
        "seed": seed,
        "evidence": evidence,
        "policy": TRAINING_JOB_POLICY,
    }
    if generated_at:
        document["generated_at"] = generated_at
    out_path = _normalize_path(out_dir)
    # Callers may pass either a directory or the job JSON file path.
    if out_path.suffix == ".json":
        job_path = out_path
    else:
        job_path = out_path / "training_job.json"
    _write_json(job_path, document)
    return {**document, "job_path": str(job_path)}


def _load_training_job(job_dir: str | Path) -> tuple[dict[str, Any], Path]:
    raw = Path(job_dir).expanduser().resolve()
    job_path = raw if raw.is_file() else raw / "training_job.json"
    job = _read_json(job_path, "JOB_MISSING", "training job manifest")
    if job.get("schema") != TRAINING_JOB_SCHEMA:
        raise TrainingLoopError("JOB_INVALID", f"unexpected training job schema: {job.get('schema')}")
    return job, job_path


def _package_evidence_from_admission(admission: dict[str, Any]) -> dict[str, Any]:
    return {
        "package_id": admission["package_id"],
        "dataset_id": admission["dataset_id"],
        "source_manifest_digest": admission["source_manifest_digest"],
        "package_manifest_sha256": admission["package_manifest_sha256"],
        "input_files_sha256": admission["input_files_sha256"],
    }


def _assert_job_package_unchanged(job: dict[str, Any], package_dir: str | Path | None) -> dict[str, Any]:
    actual_package = package_dir or job.get("package_dir")
    if not actual_package:
        raise TrainingLoopError("JOB_INVALID", "training job has no package_dir")
    admission = admit_training_package(actual_package, require_ready=True)
    expected = job.get("evidence") if isinstance(job.get("evidence"), dict) else {}
    actual = {**_package_evidence_from_admission(admission), "config_hash": job.get("config_hash"), "seed": job.get("seed")}
    mismatched = sorted(key for key in actual if expected.get(key) != actual[key])
    if mismatched:
        raise TrainingLoopError(
            "PACKAGE_CHANGED",
            f"package evidence changed since job admission: {mismatched}",
            {"mismatched": mismatched},
        )
    return admission


# ---------------------------------------------------------------------------
# 2. Training run record
# ---------------------------------------------------------------------------


def _adapter_files(adapter_dir: Path) -> tuple[dict[str, dict[str, Any]], str]:
    if not adapter_dir.is_dir():
        raise TrainingLoopError("ADAPTER_MISSING", f"adapter directory does not exist: {adapter_dir}")
    files: dict[str, dict[str, Any]] = {}
    for path in sorted(adapter_dir.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        relative = path.relative_to(adapter_dir).as_posix()
        raw = path.read_bytes()
        files[relative] = {"sha256": _sha256_bytes(raw), "bytes": len(raw)}
    if not files:
        raise TrainingLoopError("ADAPTER_EMPTY", f"adapter directory has no files: {adapter_dir}")
    digest = _sha256_text(_canonical_json({name: entry["sha256"] for name, entry in files.items()}))
    return files, digest


def _verify_run_adapter(run: dict[str, Any]) -> None:
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    adapter_dir = run.get("adapter_dir")
    if not adapter_dir:
        raise TrainingLoopError("RUN_INVALID", "training run has no adapter_dir")
    files, digest = _adapter_files(Path(adapter_dir))
    if digest != adapter.get("adapter_digest"):
        raise TrainingLoopError(
            "ADAPTER_MUTATED",
            "adapter directory digest no longer matches training run record",
            {"expected": adapter.get("adapter_digest"), "actual": digest},
        )
    if files != adapter.get("files"):
        raise TrainingLoopError("ADAPTER_MUTATED", "adapter file list no longer matches training run record")


def _load_training_run(run_dir: str | Path) -> dict[str, Any]:
    raw = Path(run_dir).expanduser().resolve()
    run_path = raw if raw.is_file() else raw / "training_run.json"
    run = _read_json(run_path, "RUN_MISSING", "training run record")
    if run.get("schema") != TRAINING_RUN_SCHEMA:
        raise TrainingLoopError("RUN_INVALID", f"unexpected training run schema: {run.get('schema')}")
    return run


def run_training_job(
    job_dir: str | Path,
    *,
    package_dir: str | Path | None = None,
    adapter_dir: str | Path | None = None,
    trainer_command: str | list[str] | None = None,
    out_dir: str | Path | None = None,
    timeout: Optional[float] = None,
    env: Optional[dict[str, str]] = None,
    trainer_label: Optional[str] = None,
) -> dict[str, Any]:
    """Execute the admitted job with an external trainer or record a prebuilt adapter."""
    job, job_path = _load_training_job(job_dir)
    admission = _assert_job_package_unchanged(job, package_dir)
    actual_package_dir = str(_normalize_path(package_dir or job["package_dir"]))
    if adapter_dir is None:
        raise TrainingLoopError("USAGE", "run_training_job requires adapter_dir or trainer_command")
    adapter_path = _normalize_path(adapter_dir)
    if trainer_command is not None:
        if isinstance(trainer_command, str):
            command = shlex.split(trainer_command)
        elif isinstance(trainer_command, list) and all(isinstance(x, str) for x in trainer_command):
            command = list(trainer_command)
        else:
            raise TrainingLoopError("USAGE", "trainer_command must be a string or string list")
        if not command:
            raise TrainingLoopError("USAGE", "trainer_command must not be empty")
        adapter_path.mkdir(parents=True, exist_ok=True)
        child_env = dict(os.environ if env is None else env)
        child_env.update(
            {
                "BENCH_OBS_JOB_ID": str(job.get("job_id")),
                "BENCH_OBS_JOB_FILE": str(job_path),
                "BENCH_OBS_PACKAGE_DIR": actual_package_dir,
                "BENCH_OBS_ADAPTER_DIR": str(adapter_path),
                "BENCH_OBS_CONFIG_HASH": str(job.get("config_hash")),
                "BENCH_OBS_SEED": str(job.get("seed")),
            }
        )
        try:
            completed = subprocess.run(
                command,
                env=child_env,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except Exception as exc:  # noqa: BLE001 - subprocess/timeout errors
            raise TrainingLoopError("TRAINER_FAILED", f"trainer command failed to start: {exc}") from exc
        if completed.returncode != 0:
            raise TrainingLoopError(
                "TRAINER_FAILED",
                f"trainer command exited with code {completed.returncode}",
                {"exit_code": completed.returncode, "stderr": (completed.stderr or "")[-2000:]},
            )
        trainer = {
            "mode": "command",
            "command": command,
            "label": trainer_label or command[0],
            "exit_code": completed.returncode,
        }
    else:
        trainer = {
            "mode": "prebuilt",
            "command": None,
            "label": trainer_label or "prebuilt",
            "exit_code": 0,
        }
    files, adapter_digest = _adapter_files(adapter_path)
    adapter_id = "obs-adapter-" + adapter_digest[:16]
    run_id = "obs-run-" + _sha256_text(
        _canonical_json(
            {
                "schema": TRAINING_RUN_SCHEMA,
                "job_id": job.get("job_id"),
                "adapter_digest": adapter_digest,
            }
        )
    )[:16]
    evidence = {
        "job_id": job.get("job_id"),
        "package_id": admission["package_id"],
        "dataset_id": admission["dataset_id"],
        "package_manifest_sha256": admission["package_manifest_sha256"],
        "input_files_sha256": admission["input_files_sha256"],
        "config_hash": job.get("config_hash"),
        "seed": job.get("seed"),
        "adapter_id": adapter_id,
        "adapter_digest": adapter_digest,
    }
    document: dict[str, Any] = {
        "schema": TRAINING_RUN_SCHEMA,
        "run_id": run_id,
        "job_id": job.get("job_id"),
        "status": "completed",
        "package": {
            "package_id": admission["package_id"],
            "dataset_id": admission["dataset_id"],
            "package_manifest_sha256": admission["package_manifest_sha256"],
            "input_files_sha256": admission["input_files_sha256"],
        },
        "config_hash": job.get("config_hash"),
        "seed": job.get("seed"),
        "adapter": {
            "adapter_id": adapter_id,
            "adapter_digest": adapter_digest,
            "files": files,
        },
        "adapter_dir": str(adapter_path),
        "trainer": trainer,
        "evidence": evidence,
        "policy": TRAINING_RUN_POLICY,
    }
    out_path = _normalize_path(out_dir) if out_dir is not None else _resolve_job_dir(job_dir)
    run_path = out_path if out_path.suffix == ".json" else out_path / "training_run.json"
    _write_json(run_path, document)
    return {**document, "run_path": str(run_path)}


# ---------------------------------------------------------------------------
# 3. Fixed eval-set report
# ---------------------------------------------------------------------------


def _ability_key(row: dict[str, Any]) -> str:
    ability_id = row.get("ability_id")
    if not isinstance(ability_id, str) or not ability_id.strip():
        raise TrainingLoopError(
            "EVAL_SET_INVALID", "eval set row requires non-empty string ability_id"
        )
    version = row.get("ability_version")
    if version is None or (isinstance(version, str) and not version.strip()):
        return ability_id.strip()
    if not isinstance(version, str):
        raise TrainingLoopError("EVAL_SET_INVALID", "eval set ability_version must be a string")
    return f"{ability_id.strip()}@{version.strip()}"


def load_eval_set(path: str | Path) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, Any]]:
    eval_path = _normalize_path(path)
    rows = _read_jsonl(eval_path, "EVAL_SET_INVALID", "eval set")
    if not rows:
        raise TrainingLoopError("EVAL_SET_INVALID", "eval set must contain at least one row")
    by_key: dict[str, dict[str, Any]] = {}
    normalized: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        sample_key = row.get("sample_key")
        if not isinstance(sample_key, str) or not sample_key.strip():
            raise TrainingLoopError("EVAL_SET_INVALID", f"eval set row {index} requires non-empty sample_key")
        if sample_key in by_key:
            raise TrainingLoopError("EVAL_SET_INVALID", f"duplicate eval set sample_key: {sample_key}")
        ability = _ability_key(row)
        by_key[sample_key] = {**row, "ability_key": ability}
        normalized.append({**row, "ability_key": ability})
    digest = _jsonl_canonical_digest(normalized)
    meta = {
        "digest": digest,
        "rows": len(normalized),
        "abilities": sorted({row["ability_key"] for row in normalized}),
        "samples_by_ability": dict(sorted(Counter(row["ability_key"] for row in normalized).items())),
    }
    return normalized, by_key, meta


def _load_eval_results(
    path: str | Path, eval_by_key: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    rows = _read_jsonl(_normalize_path(path), "EVAL_RESULTS_INVALID", "eval results")
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        sample_key = row.get("sample_key")
        if not isinstance(sample_key, str) or not sample_key.strip():
            raise TrainingLoopError("EVAL_RESULTS_INVALID", f"eval result row {index} requires non-empty sample_key")
        if sample_key in seen:
            raise TrainingLoopError("EVAL_RESULTS_INVALID", f"duplicate eval result sample_key: {sample_key}")
        if sample_key not in eval_by_key:
            raise TrainingLoopError("EVAL_RESULTS_INVALID", f"eval result sample_key not in eval set: {sample_key}")
        seen.add(sample_key)
        metrics = row.get("metrics")
        if not isinstance(metrics, dict):
            raise TrainingLoopError("EVAL_RESULTS_INVALID", f"eval result {sample_key} requires metrics object")
        cleaned: dict[str, Optional[float]] = {}
        for name, value in metrics.items():
            if not isinstance(name, str) or not name.strip():
                raise TrainingLoopError("EVAL_RESULTS_INVALID", f"eval result {sample_key} has invalid metric name")
            if value is None:
                cleaned[name] = None
            elif _is_number(value):
                cleaned[name] = float(value)
            else:
                raise TrainingLoopError(
                    "EVAL_RESULTS_INVALID",
                    f"eval result {sample_key} metric {name} must be a finite number or null",
                )
        out.append({"sample_key": sample_key, "metrics": cleaned})
    return out


def _summarize_metric_rows(
    result_rows: list[dict[str, Any]], metric_names: list[str]
) -> dict[str, dict[str, Any]]:
    summary: dict[str, dict[str, Any]] = {}
    for name in metric_names:
        values: list[float] = []
        null_count = 0
        absent_count = 0
        for row in result_rows:
            metrics = row["metrics"]
            if name not in metrics:
                absent_count += 1
                continue
            value = metrics[name]
            if value is None:
                null_count += 1
            else:
                values.append(float(value))
        summary[name] = {
            "value": _round6(sum(values) / len(values)) if values else None,
            "n": len(values),
            "null": null_count,
            "absent": absent_count,
        }
    return summary


def build_eval_report(
    run_dir: str | Path,
    eval_set_path: str | Path,
    results_path: str | Path,
    out_path: str | Path | None = None,
) -> dict[str, Any]:
    """Aggregate per-sample results over a fixed eval set into a bound report."""
    run = _load_training_run(run_dir)
    _verify_run_adapter(run)
    eval_rows, eval_by_key, eval_meta = load_eval_set(eval_set_path)
    result_rows = _load_eval_results(results_path, eval_by_key)
    result_by_key = {row["sample_key"]: row for row in result_rows}
    missing_keys = sorted(set(eval_by_key) - set(result_by_key))
    metric_names = sorted({name for row in result_rows for name in row["metrics"]})
    overall = _summarize_metric_rows(result_rows, metric_names)
    results_by_ability: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in result_rows:
        ability = eval_by_key[row["sample_key"]]["ability_key"]
        results_by_ability[ability].append(row)
    sample_counts = Counter(row["ability_key"] for row in eval_rows)
    by_ability: dict[str, dict[str, Any]] = {}
    for ability in sorted(set(sample_counts) | set(results_by_ability)):
        ability_rows = results_by_ability.get(ability, [])
        by_ability[ability] = {
            "samples": int(sample_counts.get(ability, 0)),
            "results": len(ability_rows),
            "metrics": _summarize_metric_rows(ability_rows, metric_names),
        }
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    core = {
        "run_id": run.get("run_id"),
        "job_id": run.get("job_id"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "package_manifest_sha256": package.get("package_manifest_sha256"),
        "config_hash": run.get("config_hash"),
        "seed": run.get("seed"),
        "adapter_id": adapter.get("adapter_id"),
        "adapter_digest": adapter.get("adapter_digest"),
        "eval_set_digest": eval_meta["digest"],
        "metrics": overall,
        "by_ability": by_ability,
    }
    report_id = "obs-eval-" + _sha256_text(
        _canonical_json({"schema": EVAL_REPORT_SCHEMA, **core})
    )[:16]
    report: dict[str, Any] = {
        "schema": EVAL_REPORT_SCHEMA,
        "report_id": report_id,
        **core,
        "eval_set": {
            "digest": eval_meta["digest"],
            "rows": eval_meta["rows"],
            "abilities": eval_meta["abilities"],
        },
        "sample_count": len(eval_rows),
        "result_count": len(result_rows),
        "missing_sample_count": len(missing_keys),
        "missing_sample_keys": missing_keys,
        "metrics": overall,
        "by_ability": by_ability,
        "policy": EVAL_REPORT_POLICY,
    }
    destination = _normalize_path(out_path) if out_path is not None else _resolve_run_dir(run_dir) / "eval_report.json"
    _write_json(destination, report)
    return {**report, "report_path": str(destination)}


# ---------------------------------------------------------------------------
# 4. Gate policy evaluation
# ---------------------------------------------------------------------------


def _validate_gate_config(gate_config: Any) -> dict[str, Any]:
    if not isinstance(gate_config, dict):
        raise TrainingLoopError("GATE_CONFIG_INVALID", "gate config must be a JSON object")
    metrics = gate_config.get("metrics")
    if not isinstance(metrics, dict) or not metrics:
        raise TrainingLoopError("GATE_CONFIG_INVALID", "gate config requires non-empty metrics object")
    normalized_metrics: dict[str, dict[str, float]] = {}
    for metric, rules in metrics.items():
        if not isinstance(metric, str) or not metric.strip():
            raise TrainingLoopError("GATE_CONFIG_INVALID", "gate metric name must be non-empty string")
        if not isinstance(rules, dict) or not rules:
            raise TrainingLoopError("GATE_CONFIG_INVALID", f"gate metric {metric} requires threshold rules")
        unknown = sorted(set(rules) - {"min", "max", "max_drop"})
        if unknown:
            raise TrainingLoopError(
                "GATE_CONFIG_INVALID",
                f"gate metric {metric} has unsupported threshold keys: {unknown}",
            )
        cleaned: dict[str, float] = {}
        for key, value in rules.items():
            if not _is_number(value):
                raise TrainingLoopError(
                    "GATE_CONFIG_INVALID",
                    f"gate metric {metric}.{key} must be a finite number",
                )
            cleaned[key] = float(value)
        if "min" in cleaned and "max" in cleaned and cleaned["min"] > cleaned["max"]:
            raise TrainingLoopError("GATE_CONFIG_INVALID", f"gate metric {metric} min > max")
        if "max_drop" in cleaned and cleaned["max_drop"] < 0:
            raise TrainingLoopError("GATE_CONFIG_INVALID", f"gate metric {metric} max_drop must be >= 0")
        normalized_metrics[metric.strip()] = cleaned
    min_samples = gate_config.get("min_samples_per_ability", 0)
    if not isinstance(min_samples, int) or isinstance(min_samples, bool) or min_samples < 0:
        raise TrainingLoopError(
            "GATE_CONFIG_INVALID", "min_samples_per_ability must be a non-negative integer"
        )
    return {
        "metrics": normalized_metrics,
        "min_samples_per_ability": min_samples,
    }


def _metric_reasons(
    *,
    scope: str,
    metric: str,
    rules: dict[str, float],
    candidate: Optional[dict[str, Any]],
    baseline: Optional[dict[str, Any]],
    baseline_provided: bool,
) -> list[dict[str, Any]]:
    reasons: list[dict[str, Any]] = []
    metric_label = f"{scope}:{metric}"
    value = candidate.get("value") if isinstance(candidate, dict) else None
    if value is None:
        code = "ability_metric_missing" if scope.startswith("ability:") else "metric_missing"
        reasons.append(
            {
                "code": code,
                "scope": scope,
                "metric": metric,
                "message": f"{metric_label} has no numeric observations",
                "value": None,
            }
        )
        return reasons
    value_f = float(value)
    if "min" in rules and value_f < rules["min"]:
        reasons.append(
            {
                "code": "below_min",
                "scope": scope,
                "metric": metric,
                "message": f"{metric_label}={value_f} < min {rules['min']}",
                "value": value_f,
                "threshold": rules["min"],
            }
        )
    if "max" in rules and value_f > rules["max"]:
        reasons.append(
            {
                "code": "above_max",
                "scope": scope,
                "metric": metric,
                "message": f"{metric_label}={value_f} > max {rules['max']}",
                "value": value_f,
                "threshold": rules["max"],
            }
        )
    if "max_drop" in rules and baseline_provided:
        base_value = baseline.get("value") if isinstance(baseline, dict) else None
        if base_value is None:
            reasons.append(
                {
                    "code": "baseline_metric_missing",
                    "scope": scope,
                    "metric": metric,
                    "message": f"baseline {metric_label} has no numeric observations",
                    "value": value_f,
                }
            )
        else:
            drop = float(base_value) - value_f
            if drop > rules["max_drop"] + 1e-9:
                reasons.append(
                    {
                        "code": "drop_exceeds",
                        "scope": scope,
                        "metric": metric,
                        "message": f"{metric_label} drop {_round6(drop)} > max_drop {rules['max_drop']}",
                        "value": value_f,
                        "baseline": float(base_value),
                        "threshold": rules["max_drop"],
                    }
                )
    return reasons


def evaluate_adapter_gate(
    report: dict[str, Any],
    gate_config: dict[str, Any],
    *,
    baseline_report: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Evaluate configured thresholds and return a deterministic gate result."""
    if not isinstance(report, dict) or report.get("schema") != EVAL_REPORT_SCHEMA:
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report schema mismatch")
    config = _validate_gate_config(gate_config)
    if baseline_report is not None:
        if not isinstance(baseline_report, dict) or baseline_report.get("schema") != EVAL_REPORT_SCHEMA:
            raise TrainingLoopError("EVAL_REPORT_INVALID", "baseline report schema mismatch")
        if baseline_report.get("eval_set", {}).get("digest") != report.get("eval_set", {}).get("digest"):
            raise TrainingLoopError(
                "BASELINE_EVAL_SET_MISMATCH",
                "baseline report eval_set digest differs from candidate report",
            )
    reasons: list[dict[str, Any]] = []
    checks: list[dict[str, Any]] = []
    report_metrics = report.get("metrics") if isinstance(report.get("metrics"), dict) else {}
    baseline_metrics = (
        baseline_report.get("metrics")
        if isinstance(baseline_report, dict) and isinstance(baseline_report.get("metrics"), dict)
        else {}
    )
    baseline_provided = baseline_report is not None
    for metric in sorted(config["metrics"]):
        rules = config["metrics"][metric]
        scope_reasons = _metric_reasons(
            scope="overall",
            metric=metric,
            rules=rules,
            candidate=report_metrics.get(metric),
            baseline=baseline_metrics.get(metric),
            baseline_provided=baseline_provided,
        )
        reasons.extend(scope_reasons)
        checks.append(
            {
                "scope": "overall",
                "metric": metric,
                "passed": not scope_reasons,
                "rules": rules,
                "value": (report_metrics.get(metric) or {}).get("value") if isinstance(report_metrics.get(metric), dict) else None,
            }
        )
    report_by_ability = report.get("by_ability") if isinstance(report.get("by_ability"), dict) else {}
    baseline_by_ability = (
        baseline_report.get("by_ability")
        if isinstance(baseline_report, dict) and isinstance(baseline_report.get("by_ability"), dict)
        else {}
    )
    min_samples = int(config["min_samples_per_ability"] or 0)
    for ability in sorted(report_by_ability):
        entry = report_by_ability.get(ability) if isinstance(report_by_ability.get(ability), dict) else {}
        samples = int(entry.get("samples") or 0)
        if min_samples and samples < min_samples:
            reasons.append(
                {
                    "code": "ability_min_samples",
                    "scope": f"ability:{ability}",
                    "metric": None,
                    "message": f"ability:{ability} samples={samples} < min_samples_per_ability {min_samples}",
                    "value": samples,
                    "threshold": min_samples,
                }
            )
        ability_metrics = entry.get("metrics") if isinstance(entry.get("metrics"), dict) else {}
        base_entry = baseline_by_ability.get(ability) if isinstance(baseline_by_ability.get(ability), dict) else {}
        base_metrics = base_entry.get("metrics") if isinstance(base_entry.get("metrics"), dict) else {}
        for metric in sorted(config["metrics"]):
            rules = config["metrics"][metric]
            scope_reasons = _metric_reasons(
                scope=f"ability:{ability}",
                metric=metric,
                rules=rules,
                candidate=ability_metrics.get(metric),
                baseline=base_metrics.get(metric),
                baseline_provided=baseline_provided and ability in baseline_by_ability,
            )
            if baseline_provided and ability not in baseline_by_ability:
                scope_reasons.append(
                    {
                        "code": "baseline_ability_missing",
                        "scope": f"ability:{ability}",
                        "metric": metric,
                        "message": f"baseline report has no ability:{ability}",
                        "value": None,
                    }
                )
            reasons.extend(scope_reasons)
            checks.append(
                {
                    "scope": f"ability:{ability}",
                    "metric": metric,
                    "passed": not scope_reasons,
                    "rules": rules,
                    "value": (ability_metrics.get(metric) or {}).get("value")
                    if isinstance(ability_metrics.get(metric), dict)
                    else None,
                }
            )
    gate_core = {
        "report_id": report.get("report_id"),
        "adapter_id": report.get("adapter_id"),
        "adapter_digest": report.get("adapter_digest"),
        "package_id": report.get("package_id"),
        "dataset_id": report.get("dataset_id"),
        "baseline_report_id": baseline_report.get("report_id") if isinstance(baseline_report, dict) else None,
        "config": gate_config,
        "reasons": reasons,
    }
    gate_id = "obs-gate-" + _sha256_text(
        _canonical_json({"schema": ADAPTER_GATE_RESULT_SCHEMA, **gate_core})
    )[:16]
    return {
        "schema": ADAPTER_GATE_RESULT_SCHEMA,
        "gate_id": gate_id,
        "passed": not reasons,
        "reasons": reasons,
        "checks": checks,
        "config": gate_config,
        "report_id": report.get("report_id"),
        "adapter_id": report.get("adapter_id"),
        "adapter_digest": report.get("adapter_digest"),
        "package_id": report.get("package_id"),
        "dataset_id": report.get("dataset_id"),
        "baseline_report_id": baseline_report.get("report_id") if isinstance(baseline_report, dict) else None,
        "policy": ADAPTER_GATE_POLICY,
    }


# ---------------------------------------------------------------------------
# 5. Adapter registry (append-only records + active pointer)
# ---------------------------------------------------------------------------


def _registry_paths(registry_dir: str | Path) -> dict[str, Path]:
    root = _normalize_path(registry_dir)
    return {
        "root": root,
        "adapters": root / "adapters",
        "reports": root / "eval-reports",
        "gates": root / "gates",
        "active": root / "active.json",
        "audit": root / "audit.jsonl",
    }


def _read_registry(registry_dir: str | Path) -> dict[str, Any]:
    paths = _registry_paths(registry_dir)
    active = None
    if paths["active"].exists():
        active = _read_json(paths["active"], "REGISTRY_INVALID", "active adapter pointer")
        if active.get("schema") != ADAPTER_REGISTRY_SCHEMA:
            raise TrainingLoopError("REGISTRY_INVALID", "active adapter pointer schema mismatch")
    adapters: list[dict[str, Any]] = []
    if paths["adapters"].is_dir():
        for path in sorted(paths["adapters"].glob("*.json")):
            record = _read_json(path, "REGISTRY_INVALID", "adapter record")
            if record.get("schema") != ADAPTER_RECORD_SCHEMA:
                raise TrainingLoopError("REGISTRY_INVALID", f"adapter record schema mismatch: {path.name}")
            adapters.append(record)
    audit: list[dict[str, Any]] = []
    if paths["audit"].exists():
        for line in paths["audit"].read_text(encoding="utf-8").splitlines():
            if line.strip():
                audit.append(json.loads(line))
    return {"paths": paths, "active": active, "adapters": adapters, "audit": audit}


def _append_audit(registry_dir: str | Path, event: dict[str, Any]) -> dict[str, Any]:
    paths = _registry_paths(registry_dir)
    paths["root"].mkdir(parents=True, exist_ok=True)
    with paths["audit"].open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
    return event


def _active_projection(active: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if not isinstance(active, dict):
        return None
    return {
        key: active.get(key)
        for key in (
            "adapter_id",
            "adapter_digest",
            "run_id",
            "job_id",
            "package_id",
            "dataset_id",
            "eval_report_id",
            "gate_id",
        )
    }


def apply_adapter_gate(
    registry_dir: str | Path,
    run_dir: str | Path,
    report_path: str | Path,
    gate_path: str | Path,
    *,
    baseline_report_path: str | Path | None = None,
    out_path: str | Path | None = None,
) -> dict[str, Any]:
    """Evaluate an adapter's report and promote it only when every threshold passes."""
    paths = _registry_paths(registry_dir)
    run = _load_training_run(run_dir)
    _verify_run_adapter(run)
    report = _read_json(_normalize_path(report_path), "EVAL_REPORT_INVALID", "eval report")
    if report.get("schema") != EVAL_REPORT_SCHEMA:
        raise TrainingLoopError("EVAL_REPORT_INVALID", f"unexpected eval report schema: {report.get('schema')}")
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    if report.get("run_id") != run.get("run_id") or report.get("adapter_digest") != adapter.get("adapter_digest"):
        raise TrainingLoopError(
            "EVAL_REPORT_MISMATCH",
            "eval report does not belong to this run/adapter digest",
            {
                "run_id": run.get("run_id"),
                "adapter_digest": adapter.get("adapter_digest"),
                "report_run_id": report.get("run_id"),
                "report_adapter_digest": report.get("adapter_digest"),
            },
        )
    if (
        report.get("package_id") != package.get("package_id")
        or report.get("dataset_id") != package.get("dataset_id")
    ):
        raise TrainingLoopError("EVAL_REPORT_MISMATCH", "eval report package/dataset binding mismatch")
    gate_config = _read_json(_normalize_path(gate_path), "GATE_CONFIG_INVALID", "gate config")
    registry = _read_registry(registry_dir)
    active = registry["active"]
    baseline_report: Optional[dict[str, Any]] = None
    if baseline_report_path is not None:
        baseline_report = _read_json(
            _normalize_path(baseline_report_path), "EVAL_REPORT_INVALID", "baseline eval report"
        )
        if baseline_report.get("schema") != EVAL_REPORT_SCHEMA:
            raise TrainingLoopError("EVAL_REPORT_INVALID", "baseline report schema mismatch")
    elif active is not None and active.get("adapter_id") != adapter.get("adapter_id"):
        stored_report = paths["reports"] / f"{active.get('eval_report_id')}.json"
        baseline_report = _read_json(stored_report, "REGISTRY_INVALID", "active eval report")
    gate = evaluate_adapter_gate(report, gate_config, baseline_report=baseline_report)
    paths["gates"].mkdir(parents=True, exist_ok=True)
    gate_file = paths["gates"] / f"{gate['gate_id']}.json"
    if gate_file.exists():
        existing_gate = _read_json(gate_file, "REGISTRY_INVALID", "gate record")
        if existing_gate != gate:
            raise TrainingLoopError("GATE_RECORD_CONFLICT", f"gate record conflict: {gate_file.name}")
    else:
        _write_json(gate_file, gate)
    report_digest = _sha256_text(_canonical_json(report))
    paths["reports"].mkdir(parents=True, exist_ok=True)
    report_file = paths["reports"] / f"{report.get('report_id')}.json"
    if report_file.exists():
        existing_report = json.loads(report_file.read_text(encoding="utf-8"))
        if _sha256_text(_canonical_json(existing_report)) != report_digest:
            raise TrainingLoopError("EVAL_REPORT_CONFLICT", f"eval report conflict: {report_file.name}")
    else:
        _write_json(report_file, report)
    audit_events = registry["audit"]
    next_seq = (max((int(event.get("seq") or 0) for event in audit_events), default=0)) + 1
    previous_active = _active_projection(active)
    if not gate["passed"]:
        last_event = audit_events[-1] if audit_events else None
        if (
            isinstance(last_event, dict)
            and last_event.get("event") == "promotion_blocked"
            and last_event.get("gate_id") == gate["gate_id"]
            and _active_projection(active) == previous_active
        ):
            audit_event = last_event
        else:
            audit_event = {
                "seq": next_seq,
                "event": "promotion_blocked",
                "gate_id": gate["gate_id"],
                "adapter_id": adapter.get("adapter_id"),
                "adapter_digest": adapter.get("adapter_digest"),
                "run_id": run.get("run_id"),
                "package_id": package.get("package_id"),
                "dataset_id": package.get("dataset_id"),
                "eval_report_id": report.get("report_id"),
                "reasons": gate["reasons"],
                "preserved_active": previous_active,
                "rollback_basis": previous_active,
            }
            _append_audit(registry_dir, audit_event)
        result = {
            "ok": True,
            "applied": False,
            "passed": False,
            "gate": gate,
            "active": active,
            "audit_event": audit_event,
            "adapter": None,
            "previous_active": previous_active,
            "out_path": str(gate_file),
        }
        if out_path is not None:
            _write_json(_normalize_path(out_path), gate)
        return result
    adapter_id = adapter.get("adapter_id")
    record = {
        "schema": ADAPTER_RECORD_SCHEMA,
        "adapter_id": adapter_id,
        "adapter_digest": adapter.get("adapter_digest"),
        "run_id": run.get("run_id"),
        "job_id": run.get("job_id"),
        "package": {
            "package_id": package.get("package_id"),
            "dataset_id": package.get("dataset_id"),
            "package_manifest_sha256": package.get("package_manifest_sha256"),
            "input_files_sha256": package.get("input_files_sha256"),
        },
        "config_hash": run.get("config_hash"),
        "seed": run.get("seed"),
        "eval_report_id": report.get("report_id"),
        "eval_report_digest": report_digest,
        "gate_id": gate["gate_id"],
        "gate_passed": True,
        "adapter_files": adapter.get("files"),
        "policy": ADAPTER_REGISTRY_POLICY,
    }
    paths["adapters"].mkdir(parents=True, exist_ok=True)
    record_file = paths["adapters"] / f"{adapter_id}.json"
    if record_file.exists():
        existing_record = _read_json(record_file, "REGISTRY_INVALID", "adapter record")
        if existing_record != record:
            raise TrainingLoopError("ADAPTER_RECORD_CONFLICT", f"adapter record conflict: {adapter_id}")
    else:
        _write_json(record_file, record)
    if (
        isinstance(active, dict)
        and active.get("adapter_id") == adapter_id
        and active.get("eval_report_id") == report.get("report_id")
        and active.get("package_id") == package.get("package_id")
    ):
        result = {
            "ok": True,
            "applied": True,
            "passed": True,
            "gate": gate,
            "adapter": record,
            "active": active,
            "previous_active": previous_active,
            "audit_event": None,
            "unchanged": True,
            "out_path": str(gate_file),
        }
        if out_path is not None:
            _write_json(_normalize_path(out_path), gate)
        return result
    new_active = {
        "schema": ADAPTER_REGISTRY_SCHEMA,
        "adapter_id": adapter_id,
        "adapter_digest": adapter.get("adapter_digest"),
        "run_id": run.get("run_id"),
        "job_id": run.get("job_id"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "eval_report_id": report.get("report_id"),
        "gate_id": gate["gate_id"],
        "previous_adapter_id": active.get("adapter_id") if isinstance(active, dict) else None,
        "seq": next_seq,
    }
    _write_json(paths["active"], new_active)
    audit_event = {
        "seq": next_seq,
        "event": "adapter_promoted" if isinstance(active, dict) else "adapter_registered",
        "adapter_id": adapter_id,
        "adapter_digest": adapter.get("adapter_digest"),
        "run_id": run.get("run_id"),
        "job_id": run.get("job_id"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "config_hash": run.get("config_hash"),
        "seed": run.get("seed"),
        "eval_report_id": report.get("report_id"),
        "gate_id": gate["gate_id"],
        "previous_adapter_id": active.get("adapter_id") if isinstance(active, dict) else None,
        "rollback_basis": previous_active,
    }
    _append_audit(registry_dir, audit_event)
    result = {
        "ok": True,
        "applied": True,
        "passed": True,
        "gate": gate,
        "adapter": record,
        "active": new_active,
        "previous_active": previous_active,
        "audit_event": audit_event,
        "unchanged": False,
        "out_path": str(gate_file),
    }
    if out_path is not None:
        _write_json(_normalize_path(out_path), gate)
    return result


def rollback_adapter(
    registry_dir: str | Path,
    *,
    to_adapter_id: str | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """Move active pointer to a previously registered adapter (default: previous active)."""
    registry = _read_registry(registry_dir)
    active = registry["active"]
    if not isinstance(active, dict):
        raise TrainingLoopError("NO_ACTIVE_ADAPTER", "adapter registry has no active adapter")
    target_id = to_adapter_id or active.get("previous_adapter_id")
    if not target_id:
        raise TrainingLoopError("NO_ROLLBACK_TARGET", "no previous adapter recorded for rollback")
    current_id = active.get("adapter_id")
    if target_id == current_id:
        raise TrainingLoopError("ROLLBACK_TARGET_SAME", f"adapter is already active: {target_id}")
    paths = _registry_paths(registry_dir)
    target_record = _read_json(
        paths["adapters"] / f"{target_id}.json", "ROLLBACK_TARGET_MISSING", "target adapter record"
    )
    audit_events = registry["audit"]
    next_seq = (max((int(event.get("seq") or 0) for event in audit_events), default=0)) + 1
    new_active = {
        "schema": ADAPTER_REGISTRY_SCHEMA,
        "adapter_id": target_record.get("adapter_id"),
        "adapter_digest": target_record.get("adapter_digest"),
        "run_id": target_record.get("run_id"),
        "job_id": target_record.get("job_id"),
        "package_id": (target_record.get("package") or {}).get("package_id"),
        "dataset_id": (target_record.get("package") or {}).get("dataset_id"),
        "eval_report_id": target_record.get("eval_report_id"),
        "gate_id": target_record.get("gate_id"),
        "previous_adapter_id": current_id,
        "rolled_back_from": current_id,
        "seq": next_seq,
    }
    _write_json(paths["active"], new_active)
    audit_event = {
        "seq": next_seq,
        "event": "adapter_rolled_back",
        "from_adapter_id": current_id,
        "to_adapter_id": target_id,
        "adapter_digest": target_record.get("adapter_digest"),
        "package_id": new_active["package_id"],
        "dataset_id": new_active["dataset_id"],
        "eval_report_id": target_record.get("eval_report_id"),
        "reason": reason,
    }
    _append_audit(registry_dir, audit_event)
    return {
        "ok": True,
        "rolled_back": True,
        "active": new_active,
        "rolled_back_from": current_id,
        "audit_event": audit_event,
    }


def validate_adapter_registry(registry_dir: str | Path) -> dict[str, Any]:
    """Verify registry records, report/gate bindings, active pointer and audit sequence."""
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: Any = None) -> None:
        entry: dict[str, Any] = {"name": name, "ok": bool(ok)}
        if detail is not None:
            entry["detail"] = detail
        checks.append(entry)

    try:
        registry = _read_registry(registry_dir)
    except TrainingLoopError as exc:
        return {
            "valid": False,
            "failed_checks": ["registry_parse"],
            "checks": [{"name": "registry_parse", "ok": False, "detail": exc.as_dict()}],
            "warnings": [],
        }
    paths = registry["paths"]
    add("registry_parse", True)
    for record in registry["adapters"]:
        adapter_id = record.get("adapter_id")
        add(f"adapter_id_matches_filename:{adapter_id}", (paths["adapters"] / f"{adapter_id}.json").exists())
        report_file = paths["reports"] / f"{record.get('eval_report_id')}.json"
        report = None
        if report_file.exists():
            try:
                report = json.loads(report_file.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                report = None
        add(
            f"adapter_eval_report_present:{adapter_id}",
            isinstance(report, dict) and report.get("schema") == EVAL_REPORT_SCHEMA,
        )
        add(
            f"adapter_eval_report_digest:{adapter_id}",
            isinstance(report, dict)
            and _sha256_text(_canonical_json(report)) == record.get("eval_report_digest"),
        )
        gate_file = paths["gates"] / f"{record.get('gate_id')}.json"
        gate = json.loads(gate_file.read_text(encoding="utf-8")) if gate_file.exists() else None
        add(
            f"adapter_gate_passed:{adapter_id}",
            isinstance(gate, dict) and gate.get("passed") is True,
        )
    active = registry["active"]
    if isinstance(active, dict):
        target = paths["adapters"] / f"{active.get('adapter_id')}.json"
        add("active_adapter_exists", target.exists())
        if target.exists():
            record = json.loads(target.read_text(encoding="utf-8"))
            add("active_adapter_digest_matches", record.get("adapter_digest") == active.get("adapter_digest"))
            add(
                "active_package_matches",
                (record.get("package") or {}).get("package_id") == active.get("package_id")
                and (record.get("package") or {}).get("dataset_id") == active.get("dataset_id"),
            )
            add("active_eval_report_matches", record.get("eval_report_id") == active.get("eval_report_id"))
        seqs = [event.get("seq") for event in registry["audit"]]
        add("audit_seq_monotonic", seqs == list(range(1, len(seqs) + 1)), seqs)
    failed = [check["name"] for check in checks if not check["ok"]]
    return {
        "valid": not failed,
        "failed_checks": failed,
        "checks": checks,
        "warnings": [],
        "active": active,
        "adapter_count": len(registry["adapters"]),
        "audit_count": len(registry["audit"]),
    }


def registry_status(registry_dir: str | Path) -> dict[str, Any]:
    validation = validate_adapter_registry(registry_dir)
    registry = _read_registry(registry_dir)
    return {
        "schema": "bench-observation-adapter-registry-status.v1",
        "registry_dir": str(_normalize_path(registry_dir)),
        "valid": validation.get("valid"),
        "failed_checks": validation.get("failed_checks") or [],
        "active": registry["active"],
        "adapters": [
            {
                "adapter_id": record.get("adapter_id"),
                "adapter_digest": record.get("adapter_digest"),
                "run_id": record.get("run_id"),
                "package_id": (record.get("package") or {}).get("package_id"),
                "dataset_id": (record.get("package") or {}).get("dataset_id"),
                "eval_report_id": record.get("eval_report_id"),
            }
            for record in registry["adapters"]
        ],
        "audit": registry["audit"],
    }