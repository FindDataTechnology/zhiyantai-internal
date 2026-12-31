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
import re
import shlex
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable, Optional

from src.bench.obs import export as obs_export

TRAINING_JOB_SCHEMA = "bench-observation-training-job.v1"
TRAINING_RUN_SCHEMA = "bench-observation-training-run.v1"
ADAPTER_MANIFEST_SCHEMA = "bench-observation-adapter-manifest.v1"
EVAL_REPORT_SCHEMA = "bench-observation-eval-report.v1"
EVAL_RUN_SCHEMA = "bench-observation-eval-run.v1"
ADAPTER_GATE_RESULT_SCHEMA = "bench-observation-adapter-gate.v1"
ADAPTER_RECORD_SCHEMA = "bench-observation-adapter.v1"
ADAPTER_REGISTRY_SCHEMA = "bench-observation-adapter-registry.v1"
ACTIVE_ADAPTER_SCHEMA = "bench-observation-active-adapter.v1"
ADAPTER_PROVENANCE_KEYS = (
    "base_model",
    "base_model_revision",
    "tokenizer",
    "tokenizer_revision",
    "adapter_format",
    "peft_config",
)
ADAPTER_ACTIVE_PROVENANCE_KEYS = (
    "base_model",
    "base_model_revision",
    "adapter_format",
    "adapter_manifest_digest",
)
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

TRAINING_JOB_POLICY = {
    "scope": "admit only validated + readiness-ready training packages; no training is started for blocked/invalid packages",
    "binding": "job_id deterministically hashes package_id, dataset_id, package_manifest_sha256, manifest file sha256 map, config hash and seed; no wall-clock timestamp is stored",
    "seed": "seed must be an integer and is stored verbatim; config hash covers the full canonical config object",
    "provenance": "config must declare non-empty base_model, base_model_revision and adapter_format (optional tokenizer/tokenizer_revision: non-empty string or null)",
}
TRAINING_RUN_POLICY = {
    "scope": "run an external trainer command against the admitted package, or record a prebuilt adapter directory for contract smoke",
    "binding": "run_id deterministically hashes job_id + adapter digest; adapter_id derives from adapter digest; package evidence is re-verified before running",
    "adapter_digest": "sha256 over canonical sorted relative-path -> file sha256 map of every file in the adapter directory",
    "adapter_manifest": "adapter_manifest.json (schema=bench-observation-adapter-manifest.v1) is required in the adapter directory; its raw sha256 is adapter_manifest_digest and its provenance must match the job config",
}
EVAL_REPORT_POLICY = {
    "scope": "aggregate per-sample evaluator output over one fixed eval set; does not call models or invent labels",
    "metrics": "overall and per-ability metric entries carry value (mean of numeric observations or null), n (numeric observations), null (explicit nulls), absent (result rows without that metric key); missing eval samples are listed explicitly",
    "identity": "report binds run_id / adapter_id / adapter_digest / package_id / dataset_id / eval_set digest; report_id deterministically hashes these fields and the aggregated metrics",
}
EVAL_RUN_POLICY = {
    "scope": "execute an external evaluator command against one training run/adapter and one frozen held-out eval set; never invents metrics or labels and never retries",
    "inputs": "the evaluator receives BENCH_OBS_RUN_DIR, BENCH_OBS_ADAPTER_DIR, BENCH_OBS_EVAL_SET_FILE, BENCH_OBS_RESULTS_FILE, BENCH_OBS_RUN_ID and BENCH_OBS_ADAPTER_ID and must write per-sample results JSONL to BENCH_OBS_RESULTS_FILE",
    "integrity": "validate-eval-set leakage checks run before the evaluator starts; the adapter file list/digest is re-verified after the evaluator exits and any change fails with ADAPTER_MUTATED; failures never write or overwrite eval_run.json or eval_report.json",
    "identity": "eval_run_id, command_digest and results_digest deterministically bind run/adapter/package/eval-set digests, the evaluator label, argv and result bytes; no timestamps or host info are stored",
}
EVAL_SET_MANIFEST_SCHEMA = "bench-observation-eval-set-manifest.v1"
EVAL_SET_EXPORT_SCHEMA = "bench-observation-eval-set-export.v1"
EVAL_SET_VALIDATION_SCHEMA = "bench-observation-eval-set-validation.v1"
EVAL_SET_MANIFEST_FILE = "eval_set_manifest.json"
EVAL_SET_FILE = "eval_set.jsonl"
EVAL_SET_POLICY = {
    "source": "rows are projected only from splits/test.jsonl of a validate-package-valid and readiness-ready training package",
    "serialization": "eval_set.jsonl rows carry exactly sample_key, ability_id, ability_version, sorted by sample_key ascending and serialized as canonical JSON with one trailing newline per row",
    "content": "training content (messages/response/prompt) is never copied into the eval set or manifest; no timestamps, absolute paths or host info are stored",
    "integrity": "eval_set.sha256 covers raw eval_set.jsonl bytes; eval_set.digest is the canonical load_eval_set digest; train/validation leakage is rejected by validate-eval-set (EVAL_SET_LEAKAGE)",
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
    base_model_revision = config.get("base_model_revision")
    if not isinstance(base_model_revision, str) or not base_model_revision.strip():
        raise TrainingLoopError(
            "CONFIG_INVALID", "training config requires non-empty base_model_revision"
        )
    adapter_format = config.get("adapter_format")
    if not isinstance(adapter_format, str) or not adapter_format.strip():
        raise TrainingLoopError("CONFIG_INVALID", "training config requires non-empty adapter_format")
    for optional in ("tokenizer", "tokenizer_revision"):
        value = config.get(optional)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise TrainingLoopError(
                "CONFIG_INVALID",
                f"training config {optional} must be a non-empty string or null",
            )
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


def _is_sha256_hex(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA256_HEX_RE.match(value))


def _validate_adapter_manifest(
    adapter_dir: Path, job_config: dict[str, Any]
) -> dict[str, Any]:
    manifest_path = adapter_dir / "adapter_manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID",
            f"adapter manifest missing or not a regular file: {manifest_path}",
        )
    raw = manifest_path.read_bytes()
    try:
        manifest = json.loads(raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID", f"adapter manifest is not valid JSON: {exc}"
        ) from exc
    if not isinstance(manifest, dict):
        raise TrainingLoopError("ADAPTER_MANIFEST_INVALID", "adapter manifest must be a JSON object")
    if manifest.get("schema") != ADAPTER_MANIFEST_SCHEMA:
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID",
            f"adapter manifest schema mismatch: {manifest.get('schema')}",
            {"expected": ADAPTER_MANIFEST_SCHEMA, "actual": manifest.get("schema")},
        )
    for field in ("base_model", "base_model_revision", "adapter_format"):
        value = manifest.get(field)
        if not isinstance(value, str) or not value.strip():
            raise TrainingLoopError(
                "ADAPTER_MANIFEST_INVALID",
                f"adapter manifest requires non-empty {field}",
                {"field": field},
            )
        if job_config.get(field) != value:
            raise TrainingLoopError(
                "ADAPTER_MANIFEST_INVALID",
                f"adapter manifest {field} does not match training job config",
                {"field": field, "job": job_config.get(field), "manifest": value},
            )
    for optional in ("tokenizer", "tokenizer_revision"):
        value = manifest.get(optional)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise TrainingLoopError(
                "ADAPTER_MANIFEST_INVALID",
                f"adapter manifest {optional} must be a non-empty string or null",
                {"field": optional},
            )
        job_value = job_config.get(optional)
        if isinstance(job_value, str) and job_value.strip() and value != job_value:
            raise TrainingLoopError(
                "ADAPTER_MANIFEST_INVALID",
                f"adapter manifest {optional} does not match training job config",
                {"field": optional, "job": job_value, "manifest": value},
            )
    peft_config = manifest.get("peft_config")
    if peft_config is not None and not isinstance(peft_config, dict):
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID", "adapter manifest peft_config must be a JSON object or null"
        )
    return {
        "adapter_manifest_digest": _sha256_bytes(raw),
        "adapter_provenance": {
            "base_model": manifest["base_model"],
            "base_model_revision": manifest["base_model_revision"],
            "tokenizer": manifest.get("tokenizer"),
            "tokenizer_revision": manifest.get("tokenizer_revision"),
            "adapter_format": manifest["adapter_format"],
            "peft_config": manifest.get("peft_config"),
        },
    }


def _validate_run_provenance(run: dict[str, Any]) -> dict[str, Any]:
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    files = adapter.get("files") if isinstance(adapter.get("files"), dict) else {}
    manifest_digest = run.get("adapter_manifest_digest")
    if not _is_sha256_hex(manifest_digest):
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID",
            "training run record has no valid adapter_manifest_digest",
        )
    provenance = run.get("adapter_provenance")
    if not isinstance(provenance, dict):
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID", "training run record has no adapter_provenance object"
        )
    missing = [key for key in ADAPTER_PROVENANCE_KEYS if key not in provenance]
    if missing:
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID",
            f"training run adapter_provenance is incomplete: {missing}",
            {"missing_keys": missing},
        )
    for field in ("base_model", "base_model_revision", "adapter_format"):
        value = provenance.get(field)
        if not isinstance(value, str) or not value.strip():
            raise TrainingLoopError(
                "ADAPTER_MANIFEST_INVALID",
                f"training run adapter_provenance requires non-empty {field}",
                {"field": field},
            )
    manifest_entry = files.get("adapter_manifest.json")
    if not isinstance(manifest_entry, dict) or manifest_entry.get("sha256") != manifest_digest:
        raise TrainingLoopError(
            "ADAPTER_MANIFEST_INVALID",
            "adapter_manifest_digest does not match adapter.files['adapter_manifest.json'].sha256",
            {
                "adapter_manifest_digest": manifest_digest,
                "adapter_file_sha256": manifest_entry.get("sha256")
                if isinstance(manifest_entry, dict)
                else None,
            },
        )
    return provenance


def _verify_run_adapter(run: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], str]:
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    adapter_dir = run.get("adapter_dir")
    if not isinstance(adapter_dir, str) or not adapter_dir.strip():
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
    return files, digest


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
    if not adapter_path.is_dir():
        raise TrainingLoopError("ADAPTER_MISSING", f"adapter directory does not exist: {adapter_path}")
    job_config = job.get("config") if isinstance(job.get("config"), dict) else {}
    manifest_info = _validate_adapter_manifest(adapter_path, job_config)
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
        "adapter_manifest_digest": manifest_info["adapter_manifest_digest"],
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
        "adapter_manifest_digest": manifest_info["adapter_manifest_digest"],
        "adapter_provenance": manifest_info["adapter_provenance"],
        "adapter_dir": str(adapter_path),
        "package_dir": actual_package_dir,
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


def _assemble_eval_report_document(
    run: dict[str, Any],
    eval_rows: list[dict[str, Any]],
    eval_by_key: dict[str, dict[str, Any]],
    eval_meta: dict[str, Any],
    frozen: Optional[dict[str, Any]],
    result_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Pure aggregation + report_id hashing shared by build-eval-report and run-eval."""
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
    eval_set_block: dict[str, Any] = {
        "digest": eval_meta["digest"],
        "rows": eval_meta["rows"],
        "abilities": eval_meta["abilities"],
    }
    if frozen is not None:
        core["eval_set_manifest_sha256"] = frozen["manifest_sha256"]
        eval_set_block.update(
            {
                "manifest_sha256": frozen["manifest_sha256"],
                "package_id": frozen["package_id"],
                "dataset_id": frozen["dataset_id"],
                "package_manifest_sha256": frozen["package_manifest_sha256"],
                "split": frozen["split"],
            }
        )
    report_id = "obs-eval-" + _sha256_text(
        _canonical_json({"schema": EVAL_REPORT_SCHEMA, **core})
    )[:16]
    return {
        "schema": EVAL_REPORT_SCHEMA,
        "report_id": report_id,
        **core,
        "eval_set": eval_set_block,
        "sample_count": len(eval_rows),
        "result_count": len(result_rows),
        "missing_sample_count": len(missing_keys),
        "missing_sample_keys": missing_keys,
        "metrics": overall,
        "by_ability": by_ability,
        "policy": EVAL_REPORT_POLICY,
    }


def build_eval_report(
    run_dir: str | Path,
    eval_set_path: str | Path,
    results_path: str | Path,
    out_path: str | Path | None = None,
) -> dict[str, Any]:
    """Aggregate per-sample results over a fixed eval set into a bound report."""
    run = _load_training_run(run_dir)
    _verify_run_adapter(run)
    normalized_eval_path = _normalize_path(eval_set_path)
    frozen: Optional[dict[str, Any]] = None
    if normalized_eval_path.is_dir():
        eval_rows, eval_by_key, eval_meta, frozen = _load_frozen_eval_set_for_report(
            normalized_eval_path, run
        )
    else:
        eval_rows, eval_by_key, eval_meta = load_eval_set(eval_set_path)
    result_rows = _load_eval_results(results_path, eval_by_key)
    report = _assemble_eval_report_document(
        run, eval_rows, eval_by_key, eval_meta, frozen, result_rows
    )
    destination = _normalize_path(out_path) if out_path is not None else _resolve_run_dir(run_dir) / "eval_report.json"
    _write_json(destination, report)
    return {**report, "report_path": str(destination)}


# ---------------------------------------------------------------------------
# 3b. Frozen held-out eval set: deterministic export + validation
# ---------------------------------------------------------------------------


def _eval_check(name: str, ok: bool, detail: Optional[str] = None) -> dict[str, Any]:
    entry: dict[str, Any] = {"name": name, "ok": bool(ok)}
    if detail is not None:
        entry["detail"] = detail
    return entry


def _require_ready_package_for_eval_export(
    package_dir: str | Path,
) -> tuple[Path, dict[str, Any], bytes, dict[str, Any]]:
    package_path = _normalize_path(package_dir)
    manifest_path = package_path / "package_manifest.json"
    if not package_path.is_dir() or not manifest_path.exists():
        raise TrainingLoopError(
            "PACKAGE_MISSING", f"training package manifest missing: {manifest_path}"
        )
    validation = obs_export.validate_training_package(package_path)
    if validation.get("valid") is not True:
        raise TrainingLoopError(
            "PACKAGE_INVALID",
            f"training package invalid: {validation.get('failed_checks')}",
            {
                "failed_checks": validation.get("failed_checks"),
                "warnings": validation.get("warnings"),
            },
        )
    manifest_bytes = manifest_path.read_bytes()
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise TrainingLoopError(
            "PACKAGE_INVALID", f"training package manifest is not valid JSON: {exc}"
        ) from exc
    if not isinstance(manifest, dict):
        raise TrainingLoopError("PACKAGE_INVALID", "training package manifest must be a JSON object")
    readiness = manifest.get("readiness")
    if not isinstance(readiness, dict):
        raise TrainingLoopError(
            "PACKAGE_NOT_READY",
            "training package has no readiness block; refuse to export eval set",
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
    source = manifest.get("source") if isinstance(manifest.get("source"), dict) else {}
    binding = {
        "package_id": manifest.get("package_id"),
        "dataset_id": source.get("dataset_id"),
        "package_manifest_sha256": _sha256_bytes(manifest_bytes),
    }
    return package_path, manifest, manifest_bytes, binding


def _eval_row_from_test_row(row: dict[str, Any]) -> dict[str, str]:
    sample_key = row.get("sample_key")
    if not isinstance(sample_key, str) or not sample_key.strip():
        raise TrainingLoopError(
            "EVAL_SET_INVALID", "test split row requires non-empty sample_key"
        )
    ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
    ability_id = ability.get("ability_id")
    if not isinstance(ability_id, str) or not ability_id.strip():
        raise TrainingLoopError(
            "EVAL_SET_INVALID",
            f"test split row {sample_key} requires non-empty ability.ability_id",
        )
    ability_version = ability.get("version")
    if not isinstance(ability_version, str) or not ability_version.strip():
        raise TrainingLoopError(
            "EVAL_SET_INVALID",
            f"test split row {sample_key} requires non-empty ability.version",
        )
    return {
        "sample_key": sample_key,
        "ability_id": ability_id,
        "ability_version": ability_version,
    }


def export_eval_set(package_dir: str | Path, out_dir: str | Path) -> dict[str, Any]:
    """Deterministically export a frozen held-out eval set from a ready package test split."""
    package_path, manifest, _manifest_bytes, binding = _require_ready_package_for_eval_export(
        package_dir
    )
    test_rows = _read_jsonl(
        package_path / "splits" / "test.jsonl", "EVAL_SET_INVALID", "package test split"
    )
    if not test_rows:
        raise TrainingLoopError(
            "EVAL_SET_INVALID",
            "package test split has 0 rows; cannot export a frozen eval set",
        )
    projected: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in test_rows:
        eval_row = _eval_row_from_test_row(row)
        key = eval_row["sample_key"]
        if key in seen:
            raise TrainingLoopError("EVAL_SET_INVALID", f"duplicate test split sample_key: {key}")
        seen.add(key)
        projected.append(eval_row)
    projected.sort(key=lambda item: item["sample_key"])
    eval_bytes = "".join(_canonical_json(row) + "\n" for row in projected).encode("utf-8")
    eval_sha256 = _sha256_bytes(eval_bytes)
    normalized = [{**row, "ability_key": _ability_key(row)} for row in projected]
    digest = _jsonl_canonical_digest(normalized)
    ability_keys = sorted({row["ability_key"] for row in normalized})
    samples_by_ability = dict(sorted(Counter(row["ability_key"] for row in normalized).items()))
    eval_manifest = {
        "schema": EVAL_SET_MANIFEST_SCHEMA,
        "package_id": binding["package_id"],
        "dataset_id": binding["dataset_id"],
        "package_manifest_sha256": binding["package_manifest_sha256"],
        "split": "test",
        "row_count": len(projected),
        "ability_keys": ability_keys,
        "samples_by_ability": samples_by_ability,
        "eval_set": {
            "file": EVAL_SET_FILE,
            "rows": len(projected),
            "bytes": len(eval_bytes),
            "sha256": eval_sha256,
            "digest": digest,
        },
        "policy": EVAL_SET_POLICY,
    }
    manifest_bytes = (
        json.dumps(eval_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    manifest_sha256 = _sha256_bytes(manifest_bytes)
    out_path = _normalize_path(out_dir)
    eval_path = out_path / EVAL_SET_FILE
    manifest_path = out_path / EVAL_SET_MANIFEST_FILE
    out_path.mkdir(parents=True, exist_ok=True)
    eval_path.write_bytes(eval_bytes)
    manifest_path.write_bytes(manifest_bytes)
    return {
        "schema": EVAL_SET_EXPORT_SCHEMA,
        "package_id": binding["package_id"],
        "dataset_id": binding["dataset_id"],
        "package_manifest_sha256": binding["package_manifest_sha256"],
        "split": "test",
        "row_count": len(projected),
        "ability_keys": ability_keys,
        "out_dir": str(out_path),
        "eval_set_path": str(eval_path),
        "eval_set_sha256": eval_sha256,
        "eval_set_digest": digest,
        "manifest_path": str(manifest_path),
        "eval_set_manifest_sha256": manifest_sha256,
    }


def _inspect_frozen_eval_set(eval_set_dir: Path) -> dict[str, Any]:
    """Run directory self-consistency checks (2-14, 16) without failing fast."""
    checks: list[dict[str, Any]] = []
    manifest_path = eval_set_dir / EVAL_SET_MANIFEST_FILE
    eval_path = eval_set_dir / EVAL_SET_FILE

    manifest_exists = manifest_path.is_file()
    checks.append(
        _eval_check(
            "eval_set_manifest_exists",
            manifest_exists,
            None if manifest_exists else "eval_set_manifest.json missing",
        )
    )
    manifest: Optional[dict[str, Any]] = None
    manifest_bytes: Optional[bytes] = None
    manifest_sha256: Optional[str] = None
    if manifest_exists:
        try:
            manifest_bytes = manifest_path.read_bytes()
            manifest_sha256 = _sha256_bytes(manifest_bytes)
            parsed_manifest = json.loads(manifest_bytes.decode("utf-8"))
            if isinstance(parsed_manifest, dict):
                manifest = parsed_manifest
                parse_detail = None
            else:
                parse_detail = "manifest is not a JSON object"
        except Exception as exc:  # noqa: BLE001 - normalize parse failures
            parse_detail = f"manifest is not valid JSON: {exc}"
    else:
        parse_detail = "eval_set_manifest.json missing"
    checks.append(_eval_check("eval_set_manifest_json_parse", manifest is not None, parse_detail))
    schema_ok = isinstance(manifest, dict) and manifest.get("schema") == EVAL_SET_MANIFEST_SCHEMA
    checks.append(
        _eval_check(
            "eval_set_manifest_schema",
            schema_ok,
            None
            if schema_ok
            else (
                f"unexpected schema: {manifest.get('schema')}"
                if isinstance(manifest, dict)
                else parse_detail
            ),
        )
    )

    eval_exists = eval_path.is_file()
    checks.append(
        _eval_check(
            "eval_set_file_exists",
            eval_exists,
            None if eval_exists else "eval_set.jsonl missing",
        )
    )
    eval_bytes: Optional[bytes] = None
    eval_file_sha256: Optional[str] = None
    if eval_exists:
        try:
            eval_bytes = eval_path.read_bytes()
            eval_file_sha256 = _sha256_bytes(eval_bytes)
        except OSError as exc:
            eval_bytes = None
            read_detail = f"eval_set.jsonl unreadable: {exc}"
    else:
        read_detail = "eval_set.jsonl missing"
    manifest_eval_block = (
        manifest.get("eval_set")
        if isinstance(manifest, dict) and isinstance(manifest.get("eval_set"), dict)
        else None
    )
    sha_ok = (
        eval_bytes is not None
        and manifest_eval_block is not None
        and manifest_eval_block.get("sha256") == eval_file_sha256
    )
    if sha_ok:
        sha_detail = None
    elif eval_bytes is None:
        sha_detail = read_detail
    elif manifest_eval_block is None:
        sha_detail = "manifest eval_set block missing"
    else:
        sha_detail = "eval_set.jsonl sha256 does not match manifest"
    checks.append(_eval_check("eval_set_file_sha256", sha_ok, sha_detail))
    bytes_ok = (
        eval_bytes is not None
        and manifest_eval_block is not None
        and type(manifest_eval_block.get("bytes")) is int
        and manifest_eval_block.get("bytes") == len(eval_bytes)
    )
    if bytes_ok:
        bytes_detail = None
    elif eval_bytes is None:
        bytes_detail = read_detail
    elif manifest_eval_block is None:
        bytes_detail = "manifest eval_set block missing"
    else:
        bytes_detail = "eval_set.jsonl byte length does not match manifest"
    checks.append(_eval_check("eval_set_file_bytes", bytes_ok, bytes_detail))

    rows: Optional[list[dict[str, Any]]] = None
    if eval_bytes is None:
        jsonl_detail = read_detail
    else:
        try:
            text = eval_bytes.decode("utf-8")
            parsed_rows: list[dict[str, Any]] = []
            for line_no, line in enumerate(text.splitlines(), start=1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                except Exception as exc:  # noqa: BLE001
                    raise ValueError(f"line {line_no} is not valid JSON: {exc}") from exc
                if not isinstance(value, dict):
                    raise ValueError(f"line {line_no} must be a JSON object")
                parsed_rows.append(value)
            rows = parsed_rows
            jsonl_detail = None
        except Exception as exc:  # noqa: BLE001 - normalize parse failures
            jsonl_detail = str(exc)
    checks.append(_eval_check("eval_set_jsonl_parse", rows is not None, jsonl_detail))

    required_keys = {"sample_key", "ability_id", "ability_version"}
    rows_schema_ok = False
    if rows is None:
        rows_schema_detail = "eval_set.jsonl not parsed"
    elif not rows:
        rows_schema_detail = "eval_set.jsonl has 0 rows"
    else:
        bad_rows: list[str] = []
        for index, row in enumerate(rows):
            if set(row.keys()) != required_keys:
                bad_rows.append(f"row {index} keys must be exactly sample_key/ability_id/ability_version")
            elif not all(
                isinstance(row.get(key), str) and row.get(key, "").strip() for key in required_keys
            ):
                bad_rows.append(
                    f"row {index} requires non-empty string sample_key/ability_id/ability_version"
                )
        rows_schema_ok = not bad_rows
        rows_schema_detail = "; ".join(bad_rows[:5]) if bad_rows else None
    checks.append(_eval_check("eval_rows_schema", rows_schema_ok, rows_schema_detail))

    unique_ok = False
    sample_keys: list[str] = []
    if rows is None:
        unique_detail = "eval_set.jsonl not parsed"
    elif not rows_schema_ok:
        unique_detail = "eval set rows invalid"
    else:
        keys = [row["sample_key"] for row in rows]
        duplicates = sorted(key for key, count in Counter(keys).items() if count > 1)
        unique_ok = not duplicates
        sample_keys = sorted(set(keys))
        unique_detail = f"duplicate sample_key: {duplicates}" if duplicates else None
    checks.append(_eval_check("eval_rows_unique_sample_keys", unique_ok, unique_detail))

    rows_valid = rows_schema_ok and unique_ok
    computed_digest: Optional[str] = None
    computed_ability_keys: Optional[list[str]] = None
    computed_samples_by_ability: Optional[dict[str, int]] = None
    if rows_valid and rows is not None:
        normalized = [{**row, "ability_key": _ability_key(row)} for row in rows]
        computed_digest = _jsonl_canonical_digest(normalized)
        computed_ability_keys = sorted({row["ability_key"] for row in normalized})
        computed_samples_by_ability = dict(
            sorted(Counter(row["ability_key"] for row in normalized).items())
        )

    digest_ok = (
        computed_digest is not None
        and manifest_eval_block is not None
        and manifest_eval_block.get("digest") == computed_digest
    )
    if digest_ok:
        digest_detail = None
    elif computed_digest is None:
        digest_detail = "eval set rows invalid"
    elif manifest_eval_block is None:
        digest_detail = "manifest eval_set block missing"
    else:
        digest_detail = "eval_set.jsonl canonical digest does not match manifest"
    checks.append(_eval_check("eval_set_digest_matches_manifest", digest_ok, digest_detail))

    row_count_ok = (
        rows is not None
        and isinstance(manifest, dict)
        and manifest_eval_block is not None
        and type(manifest.get("row_count")) is int
        and type(manifest_eval_block.get("rows")) is int
        and manifest.get("row_count") == len(rows)
        and manifest_eval_block.get("rows") == len(rows)
    )
    checks.append(
        _eval_check(
            "manifest_row_count_matches",
            row_count_ok,
            None if row_count_ok else "manifest row_count/eval_set.rows does not match eval_set.jsonl rows",
        )
    )
    ability_keys_ok = (
        computed_ability_keys is not None
        and isinstance(manifest, dict)
        and manifest.get("ability_keys") == computed_ability_keys
    )
    checks.append(
        _eval_check(
            "manifest_ability_keys_match",
            ability_keys_ok,
            None if ability_keys_ok else "manifest ability_keys does not match recomputed ability keys",
        )
    )
    samples_ok = (
        computed_samples_by_ability is not None
        and isinstance(manifest, dict)
        and manifest.get("samples_by_ability") == computed_samples_by_ability
    )
    checks.append(
        _eval_check(
            "manifest_samples_by_ability_match",
            samples_ok,
            None if samples_ok else "manifest samples_by_ability does not match recomputed counts",
        )
    )
    split_ok = isinstance(manifest, dict) and manifest.get("split") == "test"
    checks.append(
        _eval_check(
            "manifest_split_is_test",
            split_ok,
            None if split_ok else "manifest split must be test",
        )
    )
    if rows is not None:
        raw_sample_keys = sorted(
            {
                row.get("sample_key")
                for row in rows
                if isinstance(row.get("sample_key"), str) and row.get("sample_key", "").strip()
            }
        )
    else:
        raw_sample_keys = []
    return {
        "checks": checks,
        "manifest": manifest,
        "manifest_bytes": manifest_bytes,
        "manifest_sha256": manifest_sha256,
        "rows": rows,
        "rows_valid": rows_valid,
        "sample_keys": raw_sample_keys,
        "computed_digest": computed_digest,
        "computed_ability_keys": computed_ability_keys,
        "computed_samples_by_ability": computed_samples_by_ability,
    }


def _eval_set_binding_check(
    manifest: Optional[dict[str, Any]], binding: dict[str, Any]
) -> dict[str, Any]:
    ok = (
        isinstance(manifest, dict)
        and isinstance(binding.get("package_id"), str)
        and manifest.get("package_id") == binding.get("package_id")
        and isinstance(binding.get("dataset_id"), str)
        and manifest.get("dataset_id") == binding.get("dataset_id")
        and isinstance(binding.get("package_manifest_sha256"), str)
        and manifest.get("package_manifest_sha256") == binding.get("package_manifest_sha256")
    )
    return _eval_check(
        "manifest_binds_package",
        ok,
        None if ok else "manifest package binding does not match",
    )


def validate_eval_set(package_dir: str | Path, eval_set_dir: str | Path) -> dict[str, Any]:
    """Validate a frozen held-out eval set against its package and reject leakage."""
    package_path = _normalize_path(package_dir)
    eval_dir_path = _normalize_path(eval_set_dir)
    package_manifest_path = package_path / "package_manifest.json"

    package_valid = False
    package_error_detail: Optional[str] = None
    package_id: Optional[str] = None
    dataset_id: Optional[str] = None
    package_manifest_sha256: Optional[str] = None
    train_keys: set[str] = set()
    validation_keys: set[str] = set()
    test_abilities: dict[str, tuple[Any, Any]] = {}
    split_data_ok = False

    if not package_path.is_dir() or not package_manifest_path.is_file():
        package_error_detail = "package missing"
    else:
        try:
            package_validation = obs_export.validate_training_package(package_path)
        except Exception as exc:  # noqa: BLE001 - normalize validation failures
            package_validation = {"valid": False, "failed_checks": [f"exception: {exc}"]}
        package_valid = package_validation.get("valid") is True
        if not package_valid:
            package_error_detail = (
                f"training package invalid: {package_validation.get('failed_checks')}"
            )
    if package_valid:
        try:
            pkg_bytes = package_manifest_path.read_bytes()
            pkg_manifest = json.loads(pkg_bytes.decode("utf-8"))
            if not isinstance(pkg_manifest, dict):
                raise ValueError("package manifest must be a JSON object")
            pkg_source = pkg_manifest.get("source") if isinstance(pkg_manifest.get("source"), dict) else {}
            package_id = pkg_manifest.get("package_id")
            dataset_id = pkg_source.get("dataset_id")
            package_manifest_sha256 = _sha256_bytes(pkg_bytes)
            for split_name, target in (("train", train_keys), ("validation", validation_keys)):
                split_rows = _read_jsonl(
                    package_path / "splits" / f"{split_name}.jsonl",
                    "EVAL_SET_INVALID",
                    f"package {split_name} split",
                )
                for row in split_rows:
                    key = row.get("sample_key")
                    if isinstance(key, str) and key.strip():
                        target.add(key)
            for row in _read_jsonl(
                package_path / "splits" / "test.jsonl",
                "EVAL_SET_INVALID",
                "package test split",
            ):
                key = row.get("sample_key")
                ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
                if isinstance(key, str) and key.strip():
                    test_abilities[key] = (ability.get("ability_id"), ability.get("version"))
            split_data_ok = True
        except Exception as exc:  # noqa: BLE001 - treat unreadable package data as invalid package
            package_valid = False
            package_error_detail = f"training package unreadable: {exc}"

    state = _inspect_frozen_eval_set(eval_dir_path)
    manifest = state["manifest"]
    binding = {
        "package_id": package_id,
        "dataset_id": dataset_id,
        "package_manifest_sha256": package_manifest_sha256,
    }
    binding_check = (
        _eval_set_binding_check(manifest, binding)
        if package_valid
        else _eval_check("manifest_binds_package", False, "package_invalid")
    )

    manifest_known = state["rows"] is not None
    eval_keys_for_known = (
        {row["sample_key"] for row in state["rows"]} if state["rows"] is not None else set()
    )
    leak_keys: list[str] = []
    if not package_valid:
        leakage_check = _eval_check("no_train_validation_leakage", False, "package_invalid")
    elif not manifest_known:
        leakage_check = _eval_check(
            "no_train_validation_leakage", False, "eval_rows_unavailable"
        )
    else:
        leak_keys = sorted(set(state["sample_keys"]) & (train_keys | validation_keys))
        leakage_check = _eval_check(
            "no_train_validation_leakage",
            not leak_keys,
            None
            if not leak_keys
            else f"eval sample_key found in package train/validation splits: {leak_keys}",
        )

    unknown_keys: list[str] = []
    missing_keys: list[str] = []
    if not package_valid or not split_data_ok:
        known_check = _eval_check(
            "eval_rows_known_in_package_test_split", False, "package_invalid"
        )
        cover_check = _eval_check("eval_rows_cover_test_split", False, "package_invalid")
    elif not state["rows_valid"] or state["rows"] is None:
        known_check = _eval_check(
            "eval_rows_known_in_package_test_split", False, "eval_rows_unavailable"
        )
        cover_check = _eval_check("eval_rows_cover_test_split", False, "eval_rows_unavailable")
    else:
        for row in state["rows"]:
            key = row["sample_key"]
            if key not in test_abilities:
                unknown_keys.append(key)
                continue
            ability_id, ability_version = test_abilities[key]
            if row.get("ability_id") != ability_id or row.get("ability_version") != ability_version:
                unknown_keys.append(key)
        unknown_keys = sorted(set(unknown_keys))
        known_check = _eval_check(
            "eval_rows_known_in_package_test_split",
            not unknown_keys,
            None
            if not unknown_keys
            else f"eval sample_key/ability does not match package test split: {unknown_keys}",
        )
        missing_keys = sorted(set(test_abilities) - eval_keys_for_known)
        cover_check = _eval_check(
            "eval_rows_cover_test_split",
            not missing_keys,
            None
            if not missing_keys
            else f"eval set does not cover package test split keys: {missing_keys}",
        )

    checks: list[dict[str, Any]] = [
        _eval_check(
            "package_valid",
            package_valid,
            None if package_valid else package_error_detail,
        )
    ]
    for check in state["checks"]:
        if check["name"] == "manifest_split_is_test":
            checks.append(binding_check)
        checks.append(check)
    checks.extend([leakage_check, known_check, cover_check])

    failed_checks = [check["name"] for check in checks if not check["ok"]]
    errors: list[dict[str, Any]] = []
    if not package_valid:
        errors.append(
            {
                "code": "PACKAGE_INVALID",
                "message": f"training package failed validate-package: {package_error_detail}",
            }
        )
    if leak_keys:
        errors.append(
            {
                "code": "EVAL_SET_LEAKAGE",
                "message": f"eval set sample_key leaked from train/validation splits: {leak_keys}",
                "sample_keys": leak_keys,
            }
        )
    invalid_reasons: list[str] = []
    involved_keys: set[str] = set()
    for check in checks:
        if check["ok"]:
            continue
        if check["name"] in ("package_valid", "no_train_validation_leakage"):
            continue
        if check.get("detail") == "package_invalid":
            continue
        invalid_reasons.append(check["name"])
    if "eval_rows_known_in_package_test_split" in invalid_reasons:
        involved_keys.update(unknown_keys)
    if "eval_rows_cover_test_split" in invalid_reasons:
        involved_keys.update(missing_keys)
    if invalid_reasons:
        invalid_error: dict[str, Any] = {
            "code": "EVAL_SET_INVALID",
            "message": f"frozen eval set failed checks: {invalid_reasons}",
        }
        if involved_keys:
            invalid_error["sample_keys"] = sorted(involved_keys)
        errors.append(invalid_error)

    return {
        "schema": EVAL_SET_VALIDATION_SCHEMA,
        "valid": not failed_checks,
        "package_dir": str(package_path),
        "eval_set_dir": str(eval_dir_path),
        "package_id": package_id,
        "dataset_id": dataset_id,
        "package_manifest_sha256": package_manifest_sha256,
        "eval_set_manifest_sha256": state["manifest_sha256"],
        "split": manifest.get("split") if isinstance(manifest, dict) else None,
        "row_count": manifest.get("row_count") if isinstance(manifest, dict) else None,
        "ability_keys": manifest.get("ability_keys") if isinstance(manifest, dict) else None,
        "checks": checks,
        "failed_checks": failed_checks,
        "errors": errors,
    }


def _load_frozen_eval_set_for_report(
    eval_dir_path: Path, run: dict[str, Any]
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, Any], dict[str, Any]]:
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    binding = {
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "package_manifest_sha256": package.get("package_manifest_sha256"),
    }
    state = _inspect_frozen_eval_set(eval_dir_path)
    binding_check = _eval_set_binding_check(state["manifest"], binding)
    checks = list(state["checks"]) + [binding_check]
    failed = [check["name"] for check in checks if not check["ok"]]
    if failed or not state["rows_valid"] or state["rows"] is None:
        failed_names = failed or ["eval_rows_schema"]
        raise TrainingLoopError(
            "EVAL_SET_INVALID",
            f"frozen eval set invalid: {failed_names}",
            {"failed_checks": failed_names},
        )
    manifest = state["manifest"]
    if not isinstance(manifest, dict):
        raise TrainingLoopError("EVAL_SET_INVALID", "frozen eval set manifest missing")
    normalized = [{**row, "ability_key": _ability_key(row)} for row in state["rows"]]
    by_key = {row["sample_key"]: row for row in normalized}
    meta = {
        "digest": state["computed_digest"],
        "rows": len(normalized),
        "abilities": state["computed_ability_keys"],
        "samples_by_ability": state["computed_samples_by_ability"],
    }
    frozen = {
        "manifest_sha256": state["manifest_sha256"],
        "package_id": manifest.get("package_id"),
        "dataset_id": manifest.get("dataset_id"),
        "package_manifest_sha256": manifest.get("package_manifest_sha256"),
        "split": manifest.get("split"),
    }
    return normalized, by_key, meta, frozen


# ---------------------------------------------------------------------------
# 3c. External evaluator run contract (run-eval)
# ---------------------------------------------------------------------------


def run_eval(
    run_dir: str | Path,
    eval_set_dir: str | Path,
    evaluator_command: str,
    evaluator_label: str,
    out_dir: str | Path,
    *,
    timeout: Optional[float] = None,
) -> dict[str, Any]:
    """Execute an external evaluator against one run/adapter and one frozen held-out eval set."""
    if not isinstance(evaluator_label, str) or not evaluator_label.strip():
        raise TrainingLoopError("USAGE", "evaluator_label must be a non-empty string")
    if not isinstance(evaluator_command, str):
        raise TrainingLoopError("USAGE", "evaluator_command must be a string")
    try:
        argv = shlex.split(evaluator_command)
    except ValueError as exc:
        raise TrainingLoopError(
            "USAGE", f"evaluator_command is not valid shell syntax: {exc}"
        ) from exc
    if not argv:
        raise TrainingLoopError("USAGE", "evaluator_command must not be empty")
    if out_dir is None or not str(out_dir).strip():
        raise TrainingLoopError("USAGE", "out_dir must be a non-empty path")

    run = _load_training_run(run_dir)
    package_dir = run.get("package_dir")
    if not isinstance(package_dir, str) or not package_dir.strip():
        raise TrainingLoopError(
            "PACKAGE_DIR_MISSING",
            "training run record has no package_dir",
            {"run_id": run.get("run_id")},
        )
    before_files, before_digest = _verify_run_adapter(run)
    validation = validate_eval_set(package_dir, eval_set_dir)
    if validation.get("valid") is not True:
        errors = validation.get("errors") if isinstance(validation.get("errors"), list) else []
        error_codes = [
            item.get("code") for item in errors if isinstance(item, dict) and item.get("code")
        ]
        details = {
            "failed_checks": validation.get("failed_checks"),
            "errors": errors,
        }
        if "EVAL_SET_LEAKAGE" in error_codes:
            raise TrainingLoopError(
                "EVAL_SET_LEAKAGE", "frozen eval set leaks train/validation samples", details
            )
        if "PACKAGE_INVALID" in error_codes:
            raise TrainingLoopError(
                "PACKAGE_INVALID", "training package referenced by the run is invalid", details
            )
        raise TrainingLoopError("EVAL_SET_INVALID", "frozen eval set is invalid", details)

    out_path = _normalize_path(out_dir)
    try:
        out_path.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise TrainingLoopError("USAGE", f"cannot create output directory: {exc}") from exc
    results_path = out_path / "eval_results.jsonl"
    run_path = out_path / "eval_run.json"
    report_path = out_path / "eval_report.json"
    if results_path.is_dir() and not results_path.is_symlink():
        raise TrainingLoopError(
            "EVAL_RESULTS_INVALID", f"results path is a directory: {results_path}"
        )
    if results_path.exists() or results_path.is_symlink():
        results_path.unlink()

    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    child_env = dict(os.environ)
    child_env.update(
        {
            "BENCH_OBS_RUN_DIR": str(_resolve_run_dir(run_dir)),
            "BENCH_OBS_ADAPTER_DIR": str(_normalize_path(run["adapter_dir"])),
            "BENCH_OBS_EVAL_SET_FILE": str(_normalize_path(eval_set_dir) / EVAL_SET_FILE),
            "BENCH_OBS_RESULTS_FILE": str(results_path),
            "BENCH_OBS_RUN_ID": str(run.get("run_id")),
            "BENCH_OBS_ADAPTER_ID": str(adapter.get("adapter_id")),
        }
    )
    try:
        completed = subprocess.run(
            argv,
            env=child_env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise TrainingLoopError(
            "EVALUATOR_FAILED",
            f"evaluator command timed out after {timeout} seconds",
            {"timeout": timeout},
        ) from exc
    except Exception as exc:  # noqa: BLE001 - subprocess/timeout errors
        raise TrainingLoopError(
            "EVALUATOR_FAILED", f"evaluator command failed to start: {exc}"
        ) from exc
    if completed.returncode != 0:
        raise TrainingLoopError(
            "EVALUATOR_FAILED",
            f"evaluator command exited with code {completed.returncode}",
            {"exit_code": completed.returncode, "stderr": (completed.stderr or "")[-2000:]},
        )

    try:
        after_files, after_digest = _adapter_files(Path(run["adapter_dir"]))
    except TrainingLoopError as exc:
        if exc.code in ("ADAPTER_MISSING", "ADAPTER_EMPTY"):
            raise TrainingLoopError(
                "ADAPTER_MUTATED",
                "adapter directory changed while the evaluator was running",
                {"reason": exc.code},
            ) from exc
        raise
    if (
        after_digest != before_digest
        or after_files != before_files
        or after_digest != adapter.get("adapter_digest")
        or after_files != adapter.get("files")
    ):
        raise TrainingLoopError(
            "ADAPTER_MUTATED",
            "adapter directory changed while the evaluator was running",
            {"expected": before_digest, "actual": after_digest},
        )

    eval_rows, eval_by_key, eval_meta, frozen = _load_frozen_eval_set_for_report(
        _normalize_path(eval_set_dir), run
    )
    result_rows = _load_eval_results(results_path, eval_by_key)
    report_doc = _assemble_eval_report_document(
        run, eval_rows, eval_by_key, eval_meta, frozen, result_rows
    )
    report_id = report_doc["report_id"]
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    command_digest = _sha256_text(_canonical_json(argv))
    results_digest = _sha256_file(results_path)
    eval_set_manifest_sha256 = frozen["manifest_sha256"]
    eval_set_digest = eval_meta["digest"]
    binding = {
        "run_id": run.get("run_id"),
        "adapter_id": adapter.get("adapter_id"),
        "adapter_digest": adapter.get("adapter_digest"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "eval_set_digest": eval_set_digest,
        "eval_set_manifest_sha256": eval_set_manifest_sha256,
        "evaluator_label": evaluator_label,
        "command_digest": command_digest,
        "results_digest": results_digest,
        "report_id": report_id,
    }
    eval_run_id = "obs-evalrun-" + _sha256_text(
        _canonical_json({"schema": EVAL_RUN_SCHEMA, **binding})
    )[:16]
    eval_run_document = {
        "schema": EVAL_RUN_SCHEMA,
        "eval_run_id": eval_run_id,
        **binding,
        "evaluator": {
            "mode": "command",
            "command": argv,
            "label": evaluator_label,
            "exit_code": 0,
        },
        "policy": EVAL_RUN_POLICY,
    }
    report_doc["eval_run_id"] = eval_run_id
    _write_json(report_path, report_doc)
    _write_json(run_path, eval_run_document)
    return {
        **eval_run_document,
        "eval_run_path": str(run_path),
        "report_path": str(report_path),
        "results_path": str(results_path),
    }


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
    stability: Optional[dict[str, Any]] = None
    if "stability" in gate_config:
        stability_raw = gate_config.get("stability")
        if not isinstance(stability_raw, dict):
            raise TrainingLoopError("GATE_CONFIG_INVALID", "gate config stability must be a JSON object")
        unknown_stability = sorted(set(stability_raw) - {"min_repeats", "min_ci_low"})
        if unknown_stability:
            raise TrainingLoopError(
                "GATE_CONFIG_INVALID",
                f"gate stability has unsupported keys: {unknown_stability}",
            )
        stability = {"min_repeats": None, "min_ci_low": None}
        if "min_repeats" in stability_raw:
            min_repeats = stability_raw.get("min_repeats")
            if (
                not isinstance(min_repeats, int)
                or isinstance(min_repeats, bool)
                or min_repeats < 0
            ):
                raise TrainingLoopError(
                    "GATE_CONFIG_INVALID",
                    "stability.min_repeats must be a non-negative integer",
                )
            stability["min_repeats"] = min_repeats
        if "min_ci_low" in stability_raw:
            min_ci_low = stability_raw.get("min_ci_low")
            if not _is_number(min_ci_low):
                raise TrainingLoopError(
                    "GATE_CONFIG_INVALID", "stability.min_ci_low must be a finite number"
                )
            stability["min_ci_low"] = float(min_ci_low)
    return {
        "metrics": normalized_metrics,
        "min_samples_per_ability": min_samples,
        "stability": stability,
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
    suite_mode = isinstance(report, dict) and report.get("schema") == EVAL_SUITE_SCHEMA
    if not isinstance(report, dict) or report.get("schema") not in (EVAL_REPORT_SCHEMA, EVAL_SUITE_SCHEMA):
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report schema mismatch")
    if suite_mode:
        _validate_eval_suite_document(report)
    config = _validate_gate_config(gate_config)
    if baseline_report is not None:
        if not isinstance(baseline_report, dict) or baseline_report.get("schema") not in (
            EVAL_REPORT_SCHEMA,
            EVAL_SUITE_SCHEMA,
        ):
            raise TrainingLoopError("EVAL_REPORT_INVALID", "baseline report schema mismatch")
        if baseline_report.get("schema") == EVAL_SUITE_SCHEMA:
            _validate_eval_suite_document(baseline_report)
        if _eval_doc_eval_set_digest(baseline_report) != _eval_doc_eval_set_digest(report):
            raise TrainingLoopError(
                "BASELINE_EVAL_SET_MISMATCH",
                "baseline report eval_set digest differs from candidate report",
            )
    reasons: list[dict[str, Any]] = []
    checks: list[dict[str, Any]] = []
    report_by_ability = report.get("by_ability") if isinstance(report.get("by_ability"), dict) else {}
    baseline_by_ability = (
        baseline_report.get("by_ability")
        if isinstance(baseline_report, dict) and isinstance(baseline_report.get("by_ability"), dict)
        else {}
    )
    baseline_provided = baseline_report is not None
    for metric in sorted(config["metrics"]):
        rules = config["metrics"][metric]
        candidate_view = _eval_doc_metric_view(report, "overall", None, metric)
        baseline_view = (
            _eval_doc_metric_view(baseline_report, "overall", None, metric)
            if baseline_provided
            else None
        )
        scope_reasons = _metric_reasons(
            scope="overall",
            metric=metric,
            rules=rules,
            candidate=candidate_view,
            baseline=baseline_view,
            baseline_provided=baseline_provided,
        )
        reasons.extend(scope_reasons)
        checks.append(
            {
                "scope": "overall",
                "metric": metric,
                "passed": not scope_reasons,
                "rules": rules,
                "value": candidate_view.get("value") if isinstance(candidate_view, dict) else None,
            }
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
        for metric in sorted(config["metrics"]):
            rules = config["metrics"][metric]
            candidate_view = _eval_doc_metric_view(report, "ability", ability, metric)
            baseline_view = (
                _eval_doc_metric_view(baseline_report, "ability", ability, metric)
                if baseline_provided
                else None
            )
            scope_reasons = _metric_reasons(
                scope=f"ability:{ability}",
                metric=metric,
                rules=rules,
                candidate=candidate_view,
                baseline=baseline_view,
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
                    "value": candidate_view.get("value") if isinstance(candidate_view, dict) else None,
                }
            )
    stability = config.get("stability")
    if stability is not None:
        repeat_count = int(report.get("report_count") or 0) if suite_mode else 1
        min_repeats = stability.get("min_repeats")
        if min_repeats is not None and repeat_count < min_repeats:
            reasons.append(
                {
                    "code": "insufficient_repeats",
                    "scope": "suite",
                    "metric": None,
                    "message": f"suite repeat_count={repeat_count} < min_repeats {min_repeats}",
                    "value": repeat_count,
                    "threshold": min_repeats,
                }
            )
        min_ci_low = stability.get("min_ci_low")
        if min_ci_low is not None:
            ability_names = sorted(report_by_ability)
            scope_specs: list[tuple[str, Optional[str]]] = [("overall", None)] + [
                ("ability", ability) for ability in ability_names
            ]
            for metric in sorted(config["metrics"]):
                for scope_kind, ability in scope_specs:
                    scope_name = "overall" if scope_kind == "overall" else f"ability:{ability}"
                    ci_low = _eval_suite_ci_low(report, scope_kind, ability, metric)
                    if not _is_number(ci_low) or float(ci_low) < min_ci_low:
                        value = float(ci_low) if _is_number(ci_low) else None
                        reasons.append(
                            {
                                "code": "ci_low_below_min",
                                "scope": scope_name,
                                "metric": metric,
                                "message": f"{scope_name}:{metric} ci_low {value} < min_ci_low {min_ci_low}",
                                "value": value,
                                "threshold": min_ci_low,
                            }
                        )
    baseline_report_id = _eval_doc_identity(baseline_report)
    gate_core = {
        "report_id": None if suite_mode else report.get("report_id"),
        "adapter_id": report.get("adapter_id"),
        "adapter_digest": report.get("adapter_digest"),
        "package_id": report.get("package_id"),
        "dataset_id": report.get("dataset_id"),
        "baseline_report_id": baseline_report_id,
        "config": gate_config,
        "reasons": reasons,
    }
    if suite_mode:
        gate_core["suite_id"] = report.get("suite_id")
        gate_core["suite_digest"] = report.get("suite_digest")
    gate_id = "obs-gate-" + _sha256_text(
        _canonical_json({"schema": ADAPTER_GATE_RESULT_SCHEMA, **gate_core})
    )[:16]
    gate: dict[str, Any] = {
        "schema": ADAPTER_GATE_RESULT_SCHEMA,
        "gate_id": gate_id,
        "passed": not reasons,
        "reasons": reasons,
        "checks": checks,
        "config": gate_config,
        "report_id": None if suite_mode else report.get("report_id"),
        "adapter_id": report.get("adapter_id"),
        "adapter_digest": report.get("adapter_digest"),
        "package_id": report.get("package_id"),
        "dataset_id": report.get("dataset_id"),
        "baseline_report_id": baseline_report_id,
        "policy": ADAPTER_GATE_POLICY,
    }
    if suite_mode:
        gate["suite_id"] = report.get("suite_id")
        gate["suite_digest"] = report.get("suite_digest")
    return gate


# ---------------------------------------------------------------------------
# 5. Adapter registry (append-only records + active pointer)
# ---------------------------------------------------------------------------


def _registry_paths(registry_dir: str | Path) -> dict[str, Path]:
    root = _normalize_path(registry_dir)
    return {
        "root": root,
        "adapters": root / "adapters",
        "reports": root / "eval-reports",
        "suites": root / "eval-suites",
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
            *ADAPTER_ACTIVE_PROVENANCE_KEYS,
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
    provenance = _validate_run_provenance(run)
    report = _read_json(_normalize_path(report_path), "EVAL_REPORT_INVALID", "eval report")
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    suite_mode = False
    suite_digest_value: Optional[str] = None
    if report.get("schema") == EVAL_SUITE_SCHEMA:
        _validate_eval_suite_document(report)
        suite_bindings = (
            ("run_id", run.get("run_id"), report.get("run_id")),
            ("job_id", run.get("job_id"), report.get("job_id")),
            ("adapter_id", adapter.get("adapter_id"), report.get("adapter_id")),
            ("adapter_digest", adapter.get("adapter_digest"), report.get("adapter_digest")),
            ("package_id", package.get("package_id"), report.get("package_id")),
            ("dataset_id", package.get("dataset_id"), report.get("dataset_id")),
            (
                "package_manifest_sha256",
                package.get("package_manifest_sha256"),
                report.get("package_manifest_sha256"),
            ),
        )
        mismatches = {
            field: {"expected": expected, "actual": actual}
            for field, expected, actual in suite_bindings
            if expected != actual
        }
        if mismatches:
            raise TrainingLoopError(
                "EVAL_SUITE_MISMATCH",
                "eval suite does not belong to this run/adapter/package",
                mismatches,
            )
        suite_mode = True
        eval_report_id_value = report.get("suite_id")
        suite_digest_value = report.get("suite_digest")
    elif report.get("schema") == EVAL_REPORT_SCHEMA:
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
        eval_report_id_value = report.get("report_id")
    else:
        raise TrainingLoopError("EVAL_REPORT_INVALID", f"unexpected eval report schema: {report.get('schema')}")
    gate_config = _read_json(_normalize_path(gate_path), "GATE_CONFIG_INVALID", "gate config")
    registry = _read_registry(registry_dir)
    active = registry["active"]
    baseline_report: Optional[dict[str, Any]] = None
    if baseline_report_path is not None:
        baseline_report = _read_json(
            _normalize_path(baseline_report_path), "EVAL_REPORT_INVALID", "baseline eval report"
        )
        baseline_schema = baseline_report.get("schema")
        if baseline_schema == EVAL_SUITE_SCHEMA:
            _validate_eval_suite_document(baseline_report)
        elif baseline_schema != EVAL_REPORT_SCHEMA:
            raise TrainingLoopError("EVAL_REPORT_INVALID", "baseline report schema mismatch")
    elif active is not None and active.get("adapter_id") != adapter.get("adapter_id"):
        active_suite_digest = active.get("suite_digest")
        if isinstance(active_suite_digest, str) and active_suite_digest:
            stored_suite = paths["suites"] / f"{active.get('eval_report_id')}.json"
            baseline_report = _read_json(stored_suite, "REGISTRY_INVALID", "active eval suite")
            if baseline_report.get("schema") != EVAL_SUITE_SCHEMA:
                raise TrainingLoopError("REGISTRY_INVALID", "active eval suite schema mismatch")
        else:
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
    if suite_mode:
        paths["suites"].mkdir(parents=True, exist_ok=True)
        suite_file = paths["suites"] / f"{report.get('suite_id')}.json"
        if suite_file.exists():
            existing_suite = json.loads(suite_file.read_text(encoding="utf-8"))
            if _sha256_text(_canonical_json(existing_suite)) != report_digest:
                raise TrainingLoopError("EVAL_SUITE_CONFLICT", f"eval suite conflict: {suite_file.name}")
        else:
            _write_json(suite_file, report)
    else:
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
            and (not suite_mode or last_event.get("suite_digest") == suite_digest_value)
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
                "eval_report_id": eval_report_id_value,
                "reasons": gate["reasons"],
                "preserved_active": previous_active,
                "rollback_basis": previous_active,
            }
            if suite_mode:
                audit_event["suite_digest"] = suite_digest_value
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
        "adapter_dir": run.get("adapter_dir"),
        "run_dir": str(_resolve_run_dir(run_dir)),
        "package": {
            "package_id": package.get("package_id"),
            "dataset_id": package.get("dataset_id"),
            "package_manifest_sha256": package.get("package_manifest_sha256"),
            "input_files_sha256": package.get("input_files_sha256"),
        },
        "config_hash": run.get("config_hash"),
        "seed": run.get("seed"),
        "base_model": provenance.get("base_model"),
        "base_model_revision": provenance.get("base_model_revision"),
        "tokenizer": provenance.get("tokenizer"),
        "tokenizer_revision": provenance.get("tokenizer_revision"),
        "adapter_format": provenance.get("adapter_format"),
        "peft_config": provenance.get("peft_config"),
        "adapter_manifest_digest": run.get("adapter_manifest_digest"),
        "eval_report_id": eval_report_id_value,
        "eval_report_digest": report_digest,
        "gate_id": gate["gate_id"],
        "gate_passed": True,
        "adapter_files": adapter.get("files"),
        "policy": ADAPTER_REGISTRY_POLICY,
    }
    if suite_mode:
        record["suite_digest"] = suite_digest_value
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
        and active.get("eval_report_id") == eval_report_id_value
        and active.get("package_id") == package.get("package_id")
        and (not suite_mode or active.get("suite_digest") == suite_digest_value)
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
        "eval_report_id": eval_report_id_value,
        "gate_id": gate["gate_id"],
        "base_model": provenance.get("base_model"),
        "base_model_revision": provenance.get("base_model_revision"),
        "adapter_format": provenance.get("adapter_format"),
        "adapter_manifest_digest": run.get("adapter_manifest_digest"),
        "previous_adapter_id": active.get("adapter_id") if isinstance(active, dict) else None,
        "seq": next_seq,
    }
    if suite_mode:
        new_active["suite_digest"] = suite_digest_value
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
        "eval_report_id": eval_report_id_value,
        "gate_id": gate["gate_id"],
        "previous_adapter_id": active.get("adapter_id") if isinstance(active, dict) else None,
        "rollback_basis": previous_active,
    }
    if suite_mode:
        audit_event["suite_digest"] = suite_digest_value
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
        "base_model": target_record.get("base_model"),
        "base_model_revision": target_record.get("base_model_revision"),
        "adapter_format": target_record.get("adapter_format"),
        "adapter_manifest_digest": target_record.get("adapter_manifest_digest"),
        "previous_adapter_id": current_id,
        "rolled_back_from": current_id,
        "seq": next_seq,
    }
    target_suite_digest = target_record.get("suite_digest")
    if isinstance(target_suite_digest, str) and target_suite_digest:
        new_active["suite_digest"] = target_suite_digest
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
    if isinstance(target_suite_digest, str) and target_suite_digest:
        audit_event["suite_digest"] = target_suite_digest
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
            "active": None,
            "adapter_count": 0,
            "audit_count": 0,
        }
    paths = registry["paths"]
    add("registry_parse", True)
    for record in registry["adapters"]:
        adapter_id = record.get("adapter_id")
        add(f"adapter_id_matches_filename:{adapter_id}", (paths["adapters"] / f"{adapter_id}.json").exists())
        suite_record = "suite_digest" in record
        if suite_record:
            report_file = paths["suites"] / f"{record.get('eval_report_id')}.json"
            expected_schema = EVAL_SUITE_SCHEMA
        else:
            report_file = paths["reports"] / f"{record.get('eval_report_id')}.json"
            expected_schema = EVAL_REPORT_SCHEMA
        report = None
        if report_file.exists():
            try:
                report = json.loads(report_file.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                report = None
        add(
            f"adapter_eval_report_present:{adapter_id}",
            isinstance(report, dict) and report.get("schema") == expected_schema,
        )
        add(
            f"adapter_eval_report_digest:{adapter_id}",
            isinstance(report, dict)
            and _sha256_text(_canonical_json(report)) == record.get("eval_report_digest"),
        )
        if suite_record:
            suite_matches = False
            if isinstance(report, dict):
                try:
                    _validate_eval_suite_document(report)
                except TrainingLoopError:
                    suite_matches = False
                else:
                    record_suite_digest = record.get("suite_digest")
                    suite_matches = (
                        isinstance(record_suite_digest, str)
                        and bool(record_suite_digest)
                        and report.get("suite_id") == record.get("eval_report_id")
                        and report.get("suite_digest") == record_suite_digest
                    )
            add(f"adapter_suite_digest_matches:{adapter_id}", suite_matches)
        gate_file = paths["gates"] / f"{record.get('gate_id')}.json"
        gate = json.loads(gate_file.read_text(encoding="utf-8")) if gate_file.exists() else None
        add(
            f"adapter_gate_passed:{adapter_id}",
            isinstance(gate, dict) and gate.get("passed") is True,
        )
        provenance_present = all(
            isinstance(record.get(field), str) and bool(record.get(field).strip())
            for field in ("base_model", "base_model_revision", "adapter_format")
        ) and _is_sha256_hex(record.get("adapter_manifest_digest"))
        add(f"adapter_provenance_present:{adapter_id}", provenance_present)
        adapter_files = record.get("adapter_files")
        manifest_entry = (
            adapter_files.get("adapter_manifest.json") if isinstance(adapter_files, dict) else None
        )
        add(
            f"adapter_manifest_digest_matches:{adapter_id}",
            isinstance(manifest_entry, dict)
            and isinstance(record.get("adapter_manifest_digest"), str)
            and manifest_entry.get("sha256") == record.get("adapter_manifest_digest"),
        )
        files_digest_ok = False
        if (
            isinstance(adapter_files, dict)
            and adapter_files
            and all(
                isinstance(name, str)
                and name
                and isinstance(entry, dict)
                and isinstance(entry.get("sha256"), str)
                for name, entry in adapter_files.items()
            )
        ):
            recomputed = _sha256_text(
                _canonical_json({name: entry["sha256"] for name, entry in adapter_files.items()})
            )
            files_digest_ok = recomputed == record.get("adapter_digest")
        add(f"adapter_files_digest_matches:{adapter_id}", files_digest_ok)
    active = registry["active"]
    if isinstance(active, dict):
        target = paths["adapters"] / f"{active.get('adapter_id')}.json"
        add("active_adapter_exists", target.exists())
        active_suite_digest = active.get("suite_digest")
        has_active_suite_digest = isinstance(active_suite_digest, str) and bool(active_suite_digest)
        if target.exists():
            record = json.loads(target.read_text(encoding="utf-8"))
            add("active_adapter_digest_matches", record.get("adapter_digest") == active.get("adapter_digest"))
            add(
                "active_package_matches",
                (record.get("package") or {}).get("package_id") == active.get("package_id")
                and (record.get("package") or {}).get("dataset_id") == active.get("dataset_id"),
            )
            add("active_eval_report_matches", record.get("eval_report_id") == active.get("eval_report_id"))
            if has_active_suite_digest:
                add(
                    "active_suite_digest_matches",
                    record.get("suite_digest") == active_suite_digest,
                )
            active_provenance_ok = all(
                isinstance(record.get(key), str)
                and bool(record.get(key).strip())
                and active.get(key) == record.get(key)
                for key in ("base_model", "base_model_revision", "adapter_format")
            ) and _is_sha256_hex(record.get("adapter_manifest_digest")) and active.get(
                "adapter_manifest_digest"
            ) == record.get("adapter_manifest_digest")
            add("active_provenance_matches", active_provenance_ok)
        else:
            if has_active_suite_digest:
                add("active_suite_digest_matches", False)
            add("active_provenance_matches", False)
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
                "base_model": record.get("base_model"),
                "base_model_revision": record.get("base_model_revision"),
                "adapter_format": record.get("adapter_format"),
                "adapter_manifest_digest": record.get("adapter_manifest_digest"),
            }
            for record in registry["adapters"]
        ],
        "audit": registry["audit"],
    }


def _resolve_active_adapter_document(registry_dir: str | Path) -> dict[str, Any]:
    """Verify the active adapter chain from disk and assemble active_adapter.json (read-only)."""
    paths = _registry_paths(registry_dir)
    active_path = paths["active"]
    if not active_path.is_file():
        raise TrainingLoopError(
            "NO_ACTIVE_ADAPTER",
            f"adapter registry has no active adapter pointer: {active_path}",
            {"path": str(active_path)},
        )
    active = _read_json(active_path, "REGISTRY_INVALID", "active adapter pointer")
    if active.get("schema") != ADAPTER_REGISTRY_SCHEMA:
        raise TrainingLoopError(
            "REGISTRY_INVALID",
            "active adapter pointer schema mismatch",
            {"field": "schema", "expected": ADAPTER_REGISTRY_SCHEMA, "actual": active.get("schema")},
        )
    active_adapter_id = active.get("adapter_id")
    if not isinstance(active_adapter_id, str) or not active_adapter_id.strip():
        raise TrainingLoopError(
            "REGISTRY_INVALID", "active adapter pointer has no adapter_id", {"field": "adapter_id"}
        )
    record_path = paths["adapters"] / f"{active_adapter_id}.json"
    if not record_path.is_file():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            f"active adapter record does not exist: {record_path}",
            {"adapter_id": active_adapter_id},
        )
    record = _read_json(record_path, "REGISTRY_INVALID", "adapter record")
    if record.get("schema") != ADAPTER_RECORD_SCHEMA:
        raise TrainingLoopError(
            "REGISTRY_INVALID",
            f"adapter record schema mismatch: {record_path.name}",
            {"file": record_path.name, "expected": ADAPTER_RECORD_SCHEMA, "actual": record.get("schema")},
        )
    adapter_dir_value = record.get("adapter_dir")
    if not isinstance(adapter_dir_value, str) or not adapter_dir_value.strip():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING", "adapter record has no adapter_dir", {"field": "adapter_dir"}
        )
    run_dir_value = record.get("run_dir")
    if not isinstance(run_dir_value, str) or not run_dir_value.strip():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING", "adapter record has no run_dir", {"field": "run_dir"}
        )
    adapter_dir = Path(adapter_dir_value)
    if not adapter_dir.is_dir():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            f"adapter directory does not exist: {adapter_dir}",
            {"missing": "adapter_dir"},
        )
    run_file = Path(run_dir_value) / "training_run.json"
    if not run_file.is_file():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            f"training run record does not exist: {run_file}",
            {"missing": "training_run.json"},
        )
    record_files = record.get("adapter_files")
    if not isinstance(record_files, dict) or "adapter_manifest.json" not in record_files:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            "adapter record has no adapter_manifest.json entry in adapter_files",
            {"missing": "adapter_manifest.json"},
        )
    manifest_path = adapter_dir / "adapter_manifest.json"
    if not manifest_path.is_file():
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            f"adapter manifest does not exist: {manifest_path}",
            {"missing": "adapter_manifest.json"},
        )
    missing_files = sorted(name for name in record_files if not (adapter_dir / name).is_file())
    if missing_files:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MISSING",
            f"recorded adapter files missing: {missing_files}",
            {"missing_files": missing_files},
        )
    try:
        files, files_digest = _adapter_files(adapter_dir)
    except TrainingLoopError as exc:
        if exc.code == "ADAPTER_MISSING":
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_MISSING", str(exc), {"missing": "adapter_dir"}
            ) from exc
        if exc.code == "ADAPTER_EMPTY":
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_MUTATED", str(exc), {"field": "adapter_files"}
            ) from exc
        raise
    unrecorded = sorted(set(files) - set(record_files))
    if unrecorded:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MUTATED",
            f"adapter directory contains unrecorded files: {unrecorded}",
            {"unrecorded_files": unrecorded},
        )
    if files != record_files:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MUTATED",
            "adapter files no longer match adapter record",
            {"field": "adapter_files"},
        )
    if files_digest != record.get("adapter_digest"):
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MUTATED",
            "adapter directory digest no longer matches adapter record",
            {"expected": record.get("adapter_digest"), "actual": files_digest},
        )
    manifest_raw = manifest_path.read_bytes()
    manifest_digest = _sha256_bytes(manifest_raw)
    if manifest_digest != record.get("adapter_manifest_digest"):
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_MUTATED",
            "adapter manifest digest no longer matches adapter record",
            {
                "field": "adapter_manifest_digest",
                "expected": record.get("adapter_manifest_digest"),
                "actual": manifest_digest,
            },
        )
    try:
        manifest = json.loads(manifest_raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
            f"adapter manifest is not valid JSON: {exc}",
            {"file": "adapter_manifest.json"},
        ) from exc
    if not isinstance(manifest, dict) or manifest.get("schema") != ADAPTER_MANIFEST_SCHEMA:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
            "adapter manifest schema mismatch",
            {"file": "adapter_manifest.json"},
        )
    for key in ADAPTER_PROVENANCE_KEYS:
        if manifest.get(key) != record.get(key):
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
                f"adapter manifest {key} does not match adapter record",
                {"field": key},
            )
    try:
        run = json.loads(run_file.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - normalize parse failures
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
            f"training run record is not valid JSON: {exc}",
            {"file": "training_run.json"},
        ) from exc
    if not isinstance(run, dict) or run.get("schema") != TRAINING_RUN_SCHEMA:
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
            "training run record schema mismatch",
            {"file": "training_run.json"},
        )
    run_adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    run_bindings = (
        ("run_id", run.get("run_id"), record.get("run_id")),
        ("adapter.adapter_id", run_adapter.get("adapter_id"), record.get("adapter_id")),
        ("adapter.adapter_digest", run_adapter.get("adapter_digest"), record.get("adapter_digest")),
        ("adapter.files", run_adapter.get("files"), record_files),
        ("adapter_dir", run.get("adapter_dir"), adapter_dir_value),
        ("adapter_manifest_digest", run.get("adapter_manifest_digest"), record.get("adapter_manifest_digest")),
    )
    for field, actual, expected in run_bindings:
        if actual != expected:
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
                f"training run {field} does not match adapter record",
                {"field": field},
            )
    run_provenance = run.get("adapter_provenance")
    if not isinstance(run_provenance, dict):
        raise TrainingLoopError(
            "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
            "training run has no adapter_provenance object",
            {"field": "adapter_provenance"},
        )
    for key in ADAPTER_PROVENANCE_KEYS:
        if key not in run_provenance or run_provenance.get(key) != record.get(key):
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
                f"training run adapter_provenance.{key} does not match adapter record",
                {"field": f"adapter_provenance.{key}"},
            )
    package = record.get("package") if isinstance(record.get("package"), dict) else {}
    active_bindings = (
        ("adapter_id", active.get("adapter_id"), record.get("adapter_id")),
        ("adapter_digest", active.get("adapter_digest"), record.get("adapter_digest")),
        ("run_id", active.get("run_id"), record.get("run_id")),
        ("adapter_manifest_digest", active.get("adapter_manifest_digest"), record.get("adapter_manifest_digest")),
        ("base_model", active.get("base_model"), record.get("base_model")),
        ("base_model_revision", active.get("base_model_revision"), record.get("base_model_revision")),
        ("adapter_format", active.get("adapter_format"), record.get("adapter_format")),
        ("gate_id", active.get("gate_id"), record.get("gate_id")),
        ("eval_report_id", active.get("eval_report_id"), record.get("eval_report_id")),
        ("job_id", active.get("job_id"), record.get("job_id")),
        ("package_id", active.get("package_id"), package.get("package_id")),
        ("dataset_id", active.get("dataset_id"), package.get("dataset_id")),
        ("suite_digest", active.get("suite_digest"), record.get("suite_digest")),
    )
    for field, actual, expected in active_bindings:
        if actual != expected:
            raise TrainingLoopError(
                "ACTIVE_ADAPTER_PROVENANCE_MISMATCH",
                f"active adapter pointer {field} does not match adapter record",
                {"field": field},
            )
    return {
        "schema": ACTIVE_ADAPTER_SCHEMA,
        "adapter_id": record.get("adapter_id"),
        "adapter_digest": record.get("adapter_digest"),
        "run_id": record.get("run_id"),
        "adapter_dir": adapter_dir_value,
        "base_model": record.get("base_model"),
        "base_model_revision": record.get("base_model_revision"),
        "tokenizer": record.get("tokenizer"),
        "tokenizer_revision": record.get("tokenizer_revision"),
        "adapter_format": record.get("adapter_format"),
        "peft_config": record.get("peft_config"),
        "adapter_manifest_digest": record.get("adapter_manifest_digest"),
        "verified_files_digest": files_digest,
    }


def resolve_active_adapter(registry_dir: str | Path, out_path: str | Path) -> dict[str, Any]:
    """Resolve and verify the active adapter, then write active_adapter.json (--out)."""
    document = _resolve_active_adapter_document(registry_dir)
    _write_json(_normalize_path(out_path), document)
    return document


# ---------------------------------------------------------------------------
# 7. Training-loop read-only index (deterministic index + read-only views)
#
# Single read-only implementation shared by the CLI (`index-training-loop`)
# and the bench_obs HTTP read API (`/api/v1/obs/training-loop*`). The index is
# built from the loop root only: no file outside the root is read, no file is
# written (except the explicit CLI --out file), no database is touched and no
# timestamps/mtime/host values are emitted, so the same tree always yields the
# same bytes.
# ---------------------------------------------------------------------------

TRAINING_LOOP_INDEX_SCHEMA = "bench-observation-training-loop-index.v1"
TRAINING_LOOP_RUN_DETAIL_SCHEMA = "bench-observation-training-loop-run-detail.v1"
TRAINING_LOOP_ACTIVE_ADAPTER_SCHEMA = "bench-observation-training-loop-active-adapter.v1"
TRAINING_LOOP_ADAPTERS_SCHEMA = "bench-observation-training-loop-adapters.v1"
TRAINING_LOOP_KIND_RANK = {
    "job": 0,
    "run": 1,
    "eval_set": 2,
    "eval_run": 3,
    "eval_report": 4,
    "gate": 5,
    "adapter": 6,
    "registry": 7,
    "unknown": 8,
}
TRAINING_LOOP_CANONICAL_FILENAMES = {
    "training_job.json": "job",
    "training_run.json": "run",
    "eval_set_manifest.json": "eval_set",
    "eval_run.json": "eval_run",
}
TRAINING_LOOP_REGISTRY_SUBDIRS = (
    ("adapters", "adapter"),
    ("eval-reports", "eval_report"),
    ("gates", "gate"),
)
TRAINING_LOOP_SLOT_SCHEMAS = {
    "adapter": ADAPTER_RECORD_SCHEMA,
    "eval_report": EVAL_REPORT_SCHEMA,
    "gate": ADAPTER_GATE_RESULT_SCHEMA,
}
TRAINING_LOOP_EVAL_RUN_SCHEMA_PREFIX = "bench-observation-eval-run"
TRAINING_LOOP_BINDING_KEYS: dict[str, tuple[str, ...]] = {
    "job": (
        "job_id",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "config_hash",
        "seed",
        "status",
    ),
    "run": (
        "run_id",
        "job_id",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "config_hash",
        "seed",
        "adapter_id",
        "adapter_digest",
        "adapter_manifest_digest",
    ),
    "eval_set": (
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "split",
        "row_count",
        "eval_set_digest",
        "eval_set_manifest_sha256",
        "eval_set_file_sha256",
    ),
    "eval_run": (
        "eval_run_id",
        "run_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "eval_set_digest",
        "report_id",
        "evaluator_label",
        "command_digest",
        "results_digest",
    ),
    "eval_report": (
        "report_id",
        "run_id",
        "job_id",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "config_hash",
        "seed",
        "adapter_id",
        "adapter_digest",
        "eval_set_digest",
        "eval_set_manifest_sha256",
        "sample_count",
        "result_count",
        "missing_sample_count",
    ),
    "gate": (
        "gate_id",
        "report_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "baseline_report_id",
        "passed",
    ),
    "adapter": (
        "adapter_id",
        "adapter_digest",
        "run_id",
        "job_id",
        "package_id",
        "dataset_id",
        "eval_report_id",
        "gate_id",
        "gate_passed",
        "eval_report_digest",
        "adapter_manifest_digest",
        "base_model",
        "base_model_revision",
        "tokenizer",
        "tokenizer_revision",
        "adapter_format",
        "peft_config",
    ),
    "registry": (
        "active_adapter_id",
        "active_adapter_digest",
        "active_run_id",
        "active_job_id",
        "active_package_id",
        "active_dataset_id",
        "active_eval_report_id",
        "active_gate_id",
        "active_base_model",
        "active_base_model_revision",
        "active_adapter_format",
        "active_adapter_manifest_digest",
        "active_seq",
        "adapter_count",
        "eval_report_count",
        "gate_count",
        "audit_count",
    ),
    "unknown": (),
}


def _index_error(code: str, message: str, **extra: Any) -> dict[str, Any]:
    error: dict[str, Any] = {"code": code, "message": message}
    for key, value in extra.items():
        error[key] = value
    return error


def _index_missing_field(field: str) -> dict[str, Any]:
    return {
        "code": "ARTIFACT_REQUIRED_FIELD_MISSING",
        "message": f"required field missing: {field}",
        "field": field,
    }


def _loop_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _loop_chain(doc: Any, *keys: str) -> Any:
    current: Any = doc
    for key in keys:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _loop_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _loop_bindings_skeleton(kind: str) -> dict[str, Any]:
    return {key: None for key in TRAINING_LOOP_BINDING_KEYS.get(kind, ())}


def _loop_files_sha_map(files: Any) -> Optional[dict[str, str]]:
    if not isinstance(files, dict) or not files:
        return None
    out: dict[str, str] = {}
    for name, entry in files.items():
        if not isinstance(name, str) or not name:
            return None
        if not isinstance(entry, dict) or not isinstance(entry.get("sha256"), str):
            return None
        out[name] = entry["sha256"]
    return out


def _loop_files_digest(files: Any) -> Optional[str]:
    sha_map = _loop_files_sha_map(files)
    if sha_map is None:
        return None
    return _sha256_text(_canonical_json(sha_map))


def _loop_doc_primary_id(kind: str, doc: dict[str, Any]) -> Optional[str]:
    if kind == "job":
        value = doc.get("job_id")
    elif kind == "run":
        value = doc.get("run_id")
    elif kind == "eval_set":
        value = _loop_chain(doc, "eval_set", "digest")
    elif kind == "eval_run":
        value = doc.get("eval_run_id")
    elif kind == "eval_report":
        value = doc.get("report_id")
    elif kind == "gate":
        value = doc.get("gate_id")
    elif kind == "adapter":
        value = doc.get("adapter_id")
    else:
        value = None
    return value if isinstance(value, str) and value.strip() else None


def _loop_extract_bindings(
    kind: str,
    doc: dict[str, Any],
    *,
    manifest_path: Optional[Path] = None,
    manifest_sha256: Optional[str] = None,
) -> dict[str, Any]:
    bindings = _loop_bindings_skeleton(kind)
    if kind == "job":
        bindings.update(
            {
                "job_id": doc.get("job_id"),
                "package_id": _loop_chain(doc, "package", "package_id"),
                "dataset_id": _loop_chain(doc, "package", "dataset_id"),
                "package_manifest_sha256": _loop_chain(doc, "package", "package_manifest_sha256"),
                "config_hash": doc.get("config_hash"),
                "seed": doc.get("seed"),
                "status": doc.get("status"),
            }
        )
    elif kind == "run":
        bindings.update(
            {
                "run_id": doc.get("run_id"),
                "job_id": doc.get("job_id"),
                "package_id": _loop_chain(doc, "package", "package_id"),
                "dataset_id": _loop_chain(doc, "package", "dataset_id"),
                "package_manifest_sha256": _loop_chain(doc, "package", "package_manifest_sha256"),
                "config_hash": doc.get("config_hash"),
                "seed": doc.get("seed"),
                "adapter_id": _loop_chain(doc, "adapter", "adapter_id"),
                "adapter_digest": _loop_chain(doc, "adapter", "adapter_digest"),
                "adapter_manifest_digest": doc.get("adapter_manifest_digest"),
            }
        )
    elif kind == "eval_set":
        ev = _loop_dict(doc.get("eval_set"))
        file_name = ev.get("file") if isinstance(ev.get("file"), str) and ev.get("file").strip() else EVAL_SET_FILE
        eval_file_sha256: Optional[str] = None
        if manifest_path is not None:
            eval_path = manifest_path.parent / file_name
            if eval_path.is_file() and not eval_path.is_symlink():
                try:
                    eval_file_sha256 = _sha256_file(eval_path)
                except OSError:
                    eval_file_sha256 = None
        bindings.update(
            {
                "package_id": doc.get("package_id"),
                "dataset_id": doc.get("dataset_id"),
                "package_manifest_sha256": doc.get("package_manifest_sha256"),
                "split": doc.get("split"),
                "row_count": doc.get("row_count"),
                "eval_set_digest": ev.get("digest"),
                "eval_set_manifest_sha256": manifest_sha256,
                "eval_set_file_sha256": eval_file_sha256,
            }
        )
    elif kind == "eval_run":
        for key in TRAINING_LOOP_BINDING_KEYS["eval_run"]:
            bindings[key] = doc.get(key)
    elif kind == "eval_report":
        for key in TRAINING_LOOP_BINDING_KEYS["eval_report"]:
            bindings[key] = doc.get(key)
    elif kind == "gate":
        for key in TRAINING_LOOP_BINDING_KEYS["gate"]:
            bindings[key] = doc.get(key)
    elif kind == "adapter":
        for key in (
            "adapter_id",
            "adapter_digest",
            "run_id",
            "job_id",
            "eval_report_id",
            "gate_id",
            "gate_passed",
            "eval_report_digest",
            "adapter_manifest_digest",
            "base_model",
            "base_model_revision",
            "tokenizer",
            "tokenizer_revision",
            "adapter_format",
            "peft_config",
        ):
            bindings[key] = doc.get(key)
        bindings["package_id"] = _loop_chain(doc, "package", "package_id")
        bindings["dataset_id"] = _loop_chain(doc, "package", "dataset_id")
    return bindings


def _loop_registry_bindings(registry_dir: Path) -> dict[str, Any]:
    bindings = _loop_bindings_skeleton("registry")
    active: Optional[dict[str, Any]] = None
    active_path = registry_dir / "active.json"
    if active_path.is_file() and not active_path.is_symlink():
        try:
            parsed = json.loads(active_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001 - unreadable pointer surfaces via registry validation
            parsed = None
        if isinstance(parsed, dict):
            active = parsed
    if active is not None:
        bindings.update(
            {
                "active_adapter_id": active.get("adapter_id"),
                "active_adapter_digest": active.get("adapter_digest"),
                "active_run_id": active.get("run_id"),
                "active_job_id": active.get("job_id"),
                "active_package_id": active.get("package_id"),
                "active_dataset_id": active.get("dataset_id"),
                "active_eval_report_id": active.get("eval_report_id"),
                "active_gate_id": active.get("gate_id"),
                "active_base_model": active.get("base_model"),
                "active_base_model_revision": active.get("base_model_revision"),
                "active_adapter_format": active.get("adapter_format"),
                "active_adapter_manifest_digest": active.get("adapter_manifest_digest"),
                "active_seq": active.get("seq"),
            }
        )

    def _count_files(sub: str) -> int:
        directory = registry_dir / sub
        if not directory.is_dir():
            return 0
        return sum(1 for p in directory.glob("*.json") if p.is_file() and not p.is_symlink())

    bindings["adapter_count"] = _count_files("adapters")
    bindings["eval_report_count"] = _count_files("eval-reports")
    bindings["gate_count"] = _count_files("gates")
    audit_count = 0
    audit_path = registry_dir / "audit.jsonl"
    if audit_path.is_file() and not audit_path.is_symlink():
        try:
            audit_count = sum(
                1 for line in audit_path.read_text(encoding="utf-8").splitlines() if line.strip()
            )
        except OSError:
            audit_count = 0
    bindings["audit_count"] = audit_count
    return bindings


def _loop_registry_digest(registry_dir: Path) -> str:
    files: dict[str, str] = {}
    for path in sorted(registry_dir.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        relative = path.relative_to(registry_dir).as_posix()
        files[relative] = _sha256_file(path)
    return _sha256_text(_canonical_json(files))


def _loop_is_registry_dir(path: Path) -> bool:
    if (path / "active.json").is_file() or (path / "audit.jsonl").is_file():
        return True
    return any((path / sub).is_dir() for sub, _kind in TRAINING_LOOP_REGISTRY_SUBDIRS)


def _loop_registry_dirs(root: Path) -> dict[str, Path]:
    found: dict[str, Path] = {}

    def walk(directory: Path, rel_dir: str) -> None:
        if _loop_is_registry_dir(directory):
            found[rel_dir or "."] = directory
        try:
            entries = sorted(directory.iterdir(), key=lambda item: item.name)
        except OSError:
            return
        for entry in entries:
            if entry.is_symlink() or not entry.is_dir():
                continue
            child_rel = f"{rel_dir}/{entry.name}" if rel_dir else entry.name
            walk(entry, child_rel)

    walk(root, "")
    return found


def _loop_index_candidates(
    root: Path, exclude_paths: Iterable[str | Path] = ()
) -> list[str]:
    excluded = {Path(item).expanduser().resolve() for item in exclude_paths}
    candidates: list[str] = []

    def walk(directory: Path, rel_dir: str) -> None:
        try:
            entries = sorted(directory.iterdir(), key=lambda item: item.name)
        except OSError:
            return
        for entry in entries:
            if entry.is_symlink():
                continue
            rel = f"{rel_dir}/{entry.name}" if rel_dir else entry.name
            if entry.is_dir():
                walk(entry, rel)
            elif entry.is_file() and entry.name.endswith(".json"):
                try:
                    resolved = entry.resolve()
                except OSError:
                    continue
                if resolved in excluded:
                    continue
                candidates.append(rel)

    walk(root, "")
    return sorted(candidates)


def _loop_slot_kind(rel: str, registry_dirs: dict[str, Path]) -> Optional[str]:
    for reg_rel in registry_dirs:
        prefix = "" if reg_rel == "." else reg_rel + "/"
        for sub, kind in TRAINING_LOOP_REGISTRY_SUBDIRS:
            slot_prefix = prefix + sub + "/"
            if rel.startswith(slot_prefix):
                rest = rel[len(slot_prefix):]
                if rest and "/" not in rest and rest.endswith(".json"):
                    return kind
    return None


def _loop_classify(
    rel: str, parsed: Optional[dict[str, Any]], registry_dirs: dict[str, Path]
) -> Optional[dict[str, Any]]:
    """Classify one candidate JSON file into a training-loop artifact kind.

    Returns None when the document is valid JSON with an unrecognized schema
    (non-artifact config/threshold/validate files are ignored entirely).
    """
    filename = rel.rsplit("/", 1)[-1]
    stem = filename[:-5] if filename.endswith(".json") else filename
    slot_kind = _loop_slot_kind(rel, registry_dirs)
    if parsed is None:
        errors = [
            _index_error("ARTIFACT_JSON_INVALID", f"artifact is not a valid JSON object: {rel}")
        ]
        if slot_kind is not None:
            return {"kind": slot_kind, "id": stem, "schema": None, "errors": errors}
        canonical_kind = TRAINING_LOOP_CANONICAL_FILENAMES.get(filename)
        if canonical_kind is not None:
            return {"kind": canonical_kind, "id": None, "schema": None, "errors": errors}
        return {"kind": "unknown", "id": None, "schema": None, "errors": errors}
    schema = parsed.get("schema")
    schema_str = schema if isinstance(schema, str) else None
    if slot_kind is not None:
        expected = TRAINING_LOOP_SLOT_SCHEMAS[slot_kind]
        primary = _loop_doc_primary_id(slot_kind, parsed)
        if schema != expected:
            return {
                "kind": slot_kind,
                "id": primary or stem,
                "schema": schema_str,
                "errors": [
                    _index_error(
                        "ARTIFACT_SCHEMA_INVALID",
                        f"unexpected schema for {slot_kind} slot {rel}: {schema!r}",
                        expected=expected,
                        actual=schema,
                    )
                ],
            }
        return {"kind": slot_kind, "id": primary, "schema": schema_str, "errors": []}
    kind: Optional[str] = None
    if schema == TRAINING_JOB_SCHEMA:
        kind = "job"
    elif schema == TRAINING_RUN_SCHEMA:
        kind = "run"
    elif schema == EVAL_SET_MANIFEST_SCHEMA:
        kind = "eval_set"
    elif isinstance(schema, str) and schema.startswith(TRAINING_LOOP_EVAL_RUN_SCHEMA_PREFIX):
        kind = "eval_run"
    elif schema == EVAL_REPORT_SCHEMA:
        kind = "eval_report"
    elif schema == ADAPTER_GATE_RESULT_SCHEMA:
        kind = "gate"
    elif schema == ADAPTER_RECORD_SCHEMA:
        kind = "adapter"
    if kind is not None:
        return {
            "kind": kind,
            "id": _loop_doc_primary_id(kind, parsed),
            "schema": schema_str,
            "errors": [],
        }
    canonical_kind = TRAINING_LOOP_CANONICAL_FILENAMES.get(filename)
    if canonical_kind is not None:
        expected = {
            "job": TRAINING_JOB_SCHEMA,
            "run": TRAINING_RUN_SCHEMA,
            "eval_set": EVAL_SET_MANIFEST_SCHEMA,
            "eval_run": EVAL_RUN_SCHEMA,
        }[canonical_kind]
        return {
            "kind": canonical_kind,
            "id": _loop_doc_primary_id(canonical_kind, parsed),
            "schema": schema_str,
            "errors": [
                _index_error(
                    "ARTIFACT_SCHEMA_INVALID",
                    f"unexpected schema for {canonical_kind} file {rel}: {schema!r}",
                    expected=expected,
                    actual=schema,
                )
            ],
        }
    return None


def _loop_artifact_entry(
    kind: str,
    schema: Optional[str],
    artifact_id: Optional[str],
    digest: str,
    path: str,
    paths: list[str],
    doc: Optional[dict[str, Any]],
    registry_dir: Optional[Path],
    *,
    manifest_path: Optional[Path] = None,
    manifest_sha256: Optional[str] = None,
) -> dict[str, Any]:
    if kind == "registry" and registry_dir is not None:
        bindings = _loop_registry_bindings(registry_dir)
    elif doc is not None:
        bindings = _loop_extract_bindings(
            kind, doc, manifest_path=manifest_path, manifest_sha256=manifest_sha256
        )
    else:
        bindings = _loop_bindings_skeleton(kind)
    return {
        "kind": kind,
        "schema": schema,
        "id": artifact_id,
        "digest": digest,
        "path": path,
        "paths": list(paths),
        "bindings": bindings,
        "validation": {"valid": False, "errors": []},
    }


def _loop_fold_entries(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    folded: list[dict[str, Any]] = []
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for entry in entries:
        artifact_id = entry.get("id")
        if not isinstance(artifact_id, str) or not artifact_id:
            folded.append(entry)
            continue
        groups.setdefault((entry["kind"], artifact_id), []).append(entry)
    for (kind, artifact_id), group in groups.items():
        if len(group) == 1:
            folded.append(group[0])
            continue
        group_sorted = sorted(group, key=lambda item: item.get("path") or "")
        paths = [item["path"] for item in group_sorted]
        digests = {item.get("digest") for item in group_sorted}
        if len(digests) == 1:
            merged = dict(group_sorted[0])
            merged["paths"] = paths
            merged["path"] = paths[0]
            folded.append(merged)
            continue
        paths_map = {item["path"]: item.get("digest") for item in group_sorted}
        conflict_digest = _sha256_text(_canonical_json(paths_map))
        folded.append(
            {
                "kind": kind,
                "schema": None,
                "id": artifact_id,
                "digest": conflict_digest,
                "path": paths[0],
                "paths": paths,
                "bindings": _loop_bindings_skeleton(kind),
                "validation": {
                    "valid": False,
                    "errors": [
                        _index_error(
                            "ARTIFACT_ID_CONFLICT",
                            f"multiple {kind} artifacts share id {artifact_id} with different digests",
                            paths=paths_map,
                        )
                    ],
                },
            }
        )
    return folded


def _index_validate_job(doc: dict[str, Any]) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in ("job_id", "status", "package", "config_hash", "seed", "evidence"):
        if field not in doc:
            errors.append(_index_missing_field(field))
    evidence = _loop_dict(doc.get("evidence"))
    package = _loop_dict(doc.get("package"))
    job_id = doc.get("job_id")
    if isinstance(job_id, str):
        recomputed = "obs-job-" + _sha256_text(
            _canonical_json(
                {
                    "schema": TRAINING_JOB_SCHEMA,
                    "package_id": evidence.get("package_id"),
                    "dataset_id": evidence.get("dataset_id"),
                    "package_manifest_sha256": evidence.get("package_manifest_sha256"),
                    "input_files_sha256": evidence.get("input_files_sha256"),
                    "config_hash": evidence.get("config_hash"),
                    "seed": evidence.get("seed"),
                }
            )
        )[:16]
        if job_id != recomputed:
            errors.append(
                _index_error(
                    "JOB_ID_MISMATCH",
                    f"job_id does not match recomputed id: {job_id} != {recomputed}",
                )
            )
    expected_evidence = {
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "package_manifest_sha256": package.get("package_manifest_sha256"),
        "config_hash": doc.get("config_hash"),
        "seed": doc.get("seed"),
    }
    if any(evidence.get(key) != value for key, value in expected_evidence.items()):
        errors.append(
            _index_error(
                "JOB_EVIDENCE_MISMATCH",
                "job evidence does not match top-level package/config_hash/seed",
            )
        )
    return errors


def _index_validate_run(
    doc: dict[str, Any], by_key: dict[tuple[str, str], dict[str, Any]]
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in (
        "run_id",
        "job_id",
        "status",
        "package",
        "config_hash",
        "seed",
        "adapter",
        "adapter_manifest_digest",
        "adapter_provenance",
        "evidence",
    ):
        if field not in doc:
            errors.append(_index_missing_field(field))
    adapter = _loop_dict(doc.get("adapter"))
    for sub in ("adapter_id", "adapter_digest", "files"):
        if sub not in adapter:
            errors.append(_index_missing_field(f"adapter.{sub}"))
    package = _loop_dict(doc.get("package"))
    run_id = doc.get("run_id")
    adapter_digest = adapter.get("adapter_digest")
    adapter_id = adapter.get("adapter_id")
    if isinstance(run_id, str):
        recomputed = "obs-run-" + _sha256_text(
            _canonical_json(
                {
                    "schema": TRAINING_RUN_SCHEMA,
                    "job_id": doc.get("job_id"),
                    "adapter_digest": adapter_digest,
                }
            )
        )[:16]
        if run_id != recomputed:
            errors.append(
                _index_error(
                    "RUN_ID_MISMATCH",
                    f"run_id does not match recomputed id: {run_id} != {recomputed}",
                )
            )
    if isinstance(adapter_digest, str) and adapter_id != "obs-adapter-" + adapter_digest[:16]:
        errors.append(
            _index_error(
                "RUN_ADAPTER_ID_MISMATCH",
                f"adapter_id does not derive from adapter_digest: {adapter_id}",
            )
        )
    files_digest = _loop_files_digest(adapter.get("files"))
    if files_digest is None or files_digest != adapter_digest:
        errors.append(
            _index_error(
                "RUN_ADAPTER_FILES_DIGEST_MISMATCH",
                "adapter.files sha256 map does not reproduce adapter_digest",
            )
        )
    manifest_sha = _loop_chain(adapter, "files", "adapter_manifest.json", "sha256")
    if not isinstance(manifest_sha, str) or doc.get("adapter_manifest_digest") != manifest_sha:
        errors.append(
            _index_error(
                "RUN_ADAPTER_MANIFEST_DIGEST_MISMATCH",
                "adapter_manifest_digest does not equal adapter.files['adapter_manifest.json'].sha256",
            )
        )
    provenance = doc.get("adapter_provenance")
    provenance_ok = (
        isinstance(provenance, dict)
        and all(key in provenance for key in ADAPTER_PROVENANCE_KEYS)
        and all(
            isinstance(provenance.get(key), str) and bool(provenance.get(key).strip())
            for key in ("base_model", "base_model_revision", "adapter_format")
        )
    )
    if not provenance_ok:
        errors.append(
            _index_error(
                "RUN_PROVENANCE_INVALID",
                "adapter_provenance is missing keys or non-empty base_model/base_model_revision/adapter_format",
            )
        )
    if doc.get("status") != "completed":
        errors.append(
            _index_error("RUN_STATUS_INVALID", f"run status must be completed: {doc.get('status')!r}")
        )
    evidence = _loop_dict(doc.get("evidence"))
    expected_evidence = {
        "job_id": doc.get("job_id"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "package_manifest_sha256": package.get("package_manifest_sha256"),
        "input_files_sha256": package.get("input_files_sha256"),
        "config_hash": doc.get("config_hash"),
        "seed": doc.get("seed"),
        "adapter_id": adapter_id,
        "adapter_digest": adapter_digest,
        "adapter_manifest_digest": doc.get("adapter_manifest_digest"),
    }
    if any(evidence.get(key) != value for key, value in expected_evidence.items()):
        errors.append(
            _index_error(
                "RUN_EVIDENCE_MISMATCH",
                "run evidence does not match top-level binding fields",
            )
        )
    job_id = doc.get("job_id")
    job = by_key.get(("job", job_id)) if isinstance(job_id, str) else None
    if job is None:
        errors.append(
            _index_error("RUN_JOB_MISSING", f"no job artifact with id {job_id!r} for run")
        )
    else:
        job_bindings = job.get("bindings") or {}
        mismatch = (
            job_bindings.get("package_id") != package.get("package_id")
            or job_bindings.get("dataset_id") != package.get("dataset_id")
            or job_bindings.get("package_manifest_sha256") != package.get("package_manifest_sha256")
            or job_bindings.get("config_hash") != doc.get("config_hash")
            or job_bindings.get("seed") != doc.get("seed")
        )
        if mismatch:
            errors.append(
                _index_error(
                    "RUN_JOB_MISMATCH",
                    "job bindings (package/config_hash/seed) do not match run",
                )
            )
    return errors


def _index_validate_eval_set(
    doc: dict[str, Any], manifest_path: Path, manifest_sha256: str
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    ev = _loop_dict(doc.get("eval_set"))
    file_name = ev.get("file") if isinstance(ev.get("file"), str) and ev.get("file").strip() else EVAL_SET_FILE
    eval_path = manifest_path.parent / file_name
    if not eval_path.is_file() or eval_path.is_symlink():
        errors.append(_index_error("EVAL_SET_FILE_MISSING", f"eval set file missing: {file_name}"))
        return errors
    try:
        raw = eval_path.read_bytes()
    except OSError as exc:  # noqa: BLE001
        errors.append(_index_error("EVAL_SET_FILE_MISSING", f"eval set file unreadable: {exc}"))
        return errors
    if _sha256_bytes(raw) != ev.get("sha256") or len(raw) != ev.get("bytes"):
        errors.append(
            _index_error(
                "EVAL_SET_FILE_DIGEST_MISMATCH",
                "eval set file sha256/bytes do not match manifest eval_set",
            )
        )
    rows_ok = True
    rows: list[dict[str, Any]] = []
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        errors.append(_index_error("EVAL_SET_ROW_INVALID", "eval set file is not valid UTF-8"))
        return errors
    for line_no, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except Exception:  # noqa: BLE001
            errors.append(_index_error("EVAL_SET_ROW_INVALID", f"eval set row {line_no} is not valid JSON"))
            rows_ok = False
            continue
        if not isinstance(value, dict):
            errors.append(_index_error("EVAL_SET_ROW_INVALID", f"eval set row {line_no} must be a JSON object"))
            rows_ok = False
            continue
        bad_field = None
        for field in ("sample_key", "ability_id", "ability_version"):
            candidate = value.get(field)
            if not isinstance(candidate, str) or not candidate.strip():
                bad_field = field
                break
        if bad_field is not None:
            errors.append(
                _index_error(
                    "EVAL_SET_ROW_INVALID",
                    f"eval set row {line_no} requires non-empty string {bad_field}",
                )
            )
            rows_ok = False
            continue
        rows.append(value)
    seen: set[str] = set()
    duplicate = False
    for row in rows:
        if row["sample_key"] in seen:
            duplicate = True
        seen.add(row["sample_key"])
    if duplicate:
        errors.append(
            _index_error("EVAL_SET_DUPLICATE_SAMPLE_KEY", "eval set contains duplicate sample_key values")
        )
        rows_ok = False
    if not rows_ok:
        return errors
    counts: list[int] = []
    if _loop_int(doc.get("row_count")):
        counts.append(doc["row_count"])
    if _loop_int(ev.get("rows")):
        counts.append(ev["rows"])
    if not counts or any(count != len(rows) for count in counts):
        errors.append(
            _index_error(
                "EVAL_SET_ROW_COUNT_MISMATCH",
                f"manifest row count does not match eval set rows: {len(rows)}",
            )
        )
    ability_keys = sorted({_ability_key(row) for row in rows})
    if doc.get("ability_keys") != ability_keys:
        errors.append(
            _index_error(
                "EVAL_SET_ABILITY_KEYS_MISMATCH",
                "manifest ability_keys do not match recomputed ability keys",
            )
        )
    digest = _jsonl_canonical_digest([{**row, "ability_key": _ability_key(row)} for row in rows])
    if digest != ev.get("digest"):
        errors.append(
            _index_error(
                "EVAL_SET_DIGEST_MISMATCH",
                "manifest eval_set.digest does not match recomputed canonical digest",
            )
        )
    return errors


def _index_validate_eval_run(
    doc: dict[str, Any],
    by_key: dict[tuple[str, str], dict[str, Any]],
    eval_set_by_digest: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in (
        "eval_run_id",
        "run_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "eval_set_digest",
        "report_id",
        "evaluator_label",
        "command_digest",
        "results_digest",
    ):
        if field not in doc:
            errors.append(_index_missing_field(field))
    run_id = doc.get("run_id")
    run = by_key.get(("run", run_id)) if isinstance(run_id, str) else None
    if run is None:
        errors.append(
            _index_error("EVAL_RUN_RUN_MISSING", f"no run artifact with id {run_id!r} for eval_run")
        )
    else:
        rb = run.get("bindings") or {}
        if (
            rb.get("run_id") != doc.get("run_id")
            or rb.get("adapter_id") != doc.get("adapter_id")
            or rb.get("adapter_digest") != doc.get("adapter_digest")
            or rb.get("package_id") != doc.get("package_id")
            or rb.get("dataset_id") != doc.get("dataset_id")
        ):
            errors.append(
                _index_error("EVAL_RUN_RUN_MISMATCH", "eval_run run/adapter/package bindings do not match run")
            )
    eval_set_digest = doc.get("eval_set_digest")
    eval_set = (
        eval_set_by_digest.get(eval_set_digest) if isinstance(eval_set_digest, str) else None
    )
    if eval_set is None:
        errors.append(
            _index_error(
                "EVAL_RUN_EVAL_SET_MISSING",
                f"no eval_set artifact with digest {eval_set_digest!r} for eval_run",
            )
        )
    else:
        esb = eval_set.get("bindings") or {}
        recorded = doc.get("eval_set_manifest_sha256")
        if recorded is not None and recorded != esb.get("eval_set_manifest_sha256"):
            errors.append(
                _index_error(
                    "EVAL_RUN_EVAL_SET_MISMATCH",
                    "eval_run eval_set_manifest_sha256 does not match eval_set artifact",
                )
            )
    report_id = doc.get("report_id")
    report = by_key.get(("eval_report", report_id)) if isinstance(report_id, str) else None
    if report is None:
        errors.append(
            _index_error(
                "EVAL_RUN_REPORT_MISSING",
                f"no eval_report artifact with id {report_id!r} for eval_run",
            )
        )
    else:
        rp = report.get("bindings") or {}
        if (
            rp.get("report_id") != doc.get("report_id")
            or rp.get("run_id") != doc.get("run_id")
            or rp.get("adapter_digest") != doc.get("adapter_digest")
            or rp.get("eval_set_digest") != doc.get("eval_set_digest")
        ):
            errors.append(
                _index_error("EVAL_RUN_REPORT_MISMATCH", "eval_run bindings do not match referenced eval_report")
            )
    return errors


_EVAL_REPORT_ID_CORE_KEYS = (
    "run_id",
    "job_id",
    "package_id",
    "dataset_id",
    "package_manifest_sha256",
    "config_hash",
    "seed",
    "adapter_id",
    "adapter_digest",
    "eval_set_digest",
    "metrics",
    "by_ability",
)


def _index_validate_eval_report(
    doc: dict[str, Any],
    by_key: dict[tuple[str, str], dict[str, Any]],
    eval_set_by_digest: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in (
        "report_id",
        "run_id",
        "job_id",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "config_hash",
        "seed",
        "adapter_id",
        "adapter_digest",
        "eval_set_digest",
        "metrics",
        "by_ability",
    ):
        if field not in doc:
            errors.append(_index_missing_field(field))
    report_id = doc.get("report_id")
    if isinstance(report_id, str):
        core = {key: doc.get(key) for key in _EVAL_REPORT_ID_CORE_KEYS}
        if doc.get("eval_set_manifest_sha256") is not None:
            core["eval_set_manifest_sha256"] = doc["eval_set_manifest_sha256"]
        recomputed = "obs-eval-" + _sha256_text(
            _canonical_json({"schema": EVAL_REPORT_SCHEMA, **core})
        )[:16]
        if report_id != recomputed:
            errors.append(
                _index_error(
                    "EVAL_REPORT_ID_MISMATCH",
                    f"report_id does not match recomputed id: {report_id} != {recomputed}",
                )
            )
    run_id = doc.get("run_id")
    run = by_key.get(("run", run_id)) if isinstance(run_id, str) else None
    if run is None:
        errors.append(
            _index_error("EVAL_REPORT_RUN_MISSING", f"no run artifact with id {run_id!r} for eval_report")
        )
    else:
        rb = run.get("bindings") or {}
        mismatch = any(
            rb.get(key) != doc.get(key)
            for key in (
                "run_id",
                "job_id",
                "package_id",
                "dataset_id",
                "config_hash",
                "seed",
                "adapter_id",
                "adapter_digest",
            )
        )
        if mismatch:
            errors.append(
                _index_error(
                    "EVAL_REPORT_RUN_MISMATCH",
                    "eval_report run/adapter/config bindings do not match run",
                )
            )
    eval_set_digest = doc.get("eval_set_digest")
    eval_set = (
        eval_set_by_digest.get(eval_set_digest) if isinstance(eval_set_digest, str) else None
    )
    if eval_set is None:
        errors.append(
            _index_error(
                "EVAL_REPORT_EVAL_SET_MISSING",
                f"no eval_set artifact with digest {eval_set_digest!r} for eval_report",
            )
        )
    else:
        esb = eval_set.get("bindings") or {}
        recorded = doc.get("eval_set_manifest_sha256")
        if recorded is not None and recorded != esb.get("eval_set_manifest_sha256"):
            errors.append(
                _index_error(
                    "EVAL_REPORT_EVAL_SET_MISMATCH",
                    "eval_report eval_set_manifest_sha256 does not match eval_set artifact",
                )
            )
    counts_ok = True
    sample_count = doc.get("sample_count")
    result_count = doc.get("result_count")
    missing_count = doc.get("missing_sample_count")
    missing_keys = doc.get("missing_sample_keys")
    if not _loop_int(sample_count) or not _loop_int(result_count) or not _loop_int(missing_count):
        counts_ok = False
    if not isinstance(missing_keys, list):
        counts_ok = False
    elif _loop_int(missing_count) and missing_count != len(missing_keys):
        counts_ok = False
    if counts_ok and eval_set is not None:
        es_row_count = (eval_set.get("bindings") or {}).get("row_count")
        if _loop_int(es_row_count) and sample_count != es_row_count:
            counts_ok = False
    by_ability = doc.get("by_ability")
    if counts_ok:
        if not isinstance(by_ability, dict):
            counts_ok = False
        else:
            total_samples = 0
            total_results = 0
            for item in by_ability.values():
                if not isinstance(item, dict):
                    counts_ok = False
                    break
                ability_samples = item.get("samples")
                ability_results = item.get("results")
                if not _loop_int(ability_samples) or not _loop_int(ability_results):
                    counts_ok = False
                    break
                if ability_results > ability_samples:
                    counts_ok = False
                    break
                total_samples += ability_samples
                total_results += ability_results
            if counts_ok and (total_samples != sample_count or total_results != result_count):
                counts_ok = False
    if counts_ok and result_count + missing_count != sample_count:
        counts_ok = False
    if not counts_ok:
        errors.append(
            _index_error(
                "EVAL_REPORT_COUNTS_MISMATCH",
                "eval_report sample/result/missing counts are not self-consistent",
            )
        )
    return errors


def _index_validate_gate(
    doc: dict[str, Any], by_key: dict[tuple[str, str], dict[str, Any]]
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in (
        "gate_id",
        "report_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "config",
        "reasons",
        "passed",
        "baseline_report_id",
    ):
        if field not in doc:
            errors.append(_index_missing_field(field))
    gate_id = doc.get("gate_id")
    if isinstance(gate_id, str):
        gate_core = {
            "report_id": doc.get("report_id"),
            "adapter_id": doc.get("adapter_id"),
            "adapter_digest": doc.get("adapter_digest"),
            "package_id": doc.get("package_id"),
            "dataset_id": doc.get("dataset_id"),
            "baseline_report_id": doc.get("baseline_report_id"),
            "config": doc.get("config"),
            "reasons": doc.get("reasons"),
        }
        recomputed = "obs-gate-" + _sha256_text(
            _canonical_json({"schema": ADAPTER_GATE_RESULT_SCHEMA, **gate_core})
        )[:16]
        if gate_id != recomputed:
            errors.append(
                _index_error(
                    "GATE_ID_MISMATCH",
                    f"gate_id does not match recomputed id: {gate_id} != {recomputed}",
                )
            )
    report_id = doc.get("report_id")
    report = by_key.get(("eval_report", report_id)) if isinstance(report_id, str) else None
    if report is None:
        errors.append(
            _index_error("GATE_REPORT_MISSING", f"no eval_report artifact with id {report_id!r} for gate")
        )
    else:
        rp = report.get("bindings") or {}
        if (
            rp.get("report_id") != doc.get("report_id")
            or rp.get("adapter_id") != doc.get("adapter_id")
            or rp.get("adapter_digest") != doc.get("adapter_digest")
            or rp.get("package_id") != doc.get("package_id")
            or rp.get("dataset_id") != doc.get("dataset_id")
        ):
            errors.append(
                _index_error("GATE_REPORT_MISMATCH", "gate bindings do not match referenced eval_report")
            )
    baseline = doc.get("baseline_report_id")
    if baseline:
        if by_key.get(("eval_report", baseline)) is None:
            errors.append(
                _index_error(
                    "GATE_BASELINE_REPORT_MISSING",
                    f"no eval_report artifact for baseline_report_id {baseline!r}",
                )
            )
    return errors


def _index_validate_adapter(
    doc: dict[str, Any], by_key: dict[tuple[str, str], dict[str, Any]]
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field in (
        "adapter_id",
        "adapter_digest",
        "run_id",
        "job_id",
        "package",
        "eval_report_id",
        "eval_report_digest",
        "gate_id",
        "gate_passed",
        "adapter_files",
        "adapter_manifest_digest",
        "base_model",
        "base_model_revision",
        "adapter_format",
    ):
        if field not in doc:
            errors.append(_index_missing_field(field))
    adapter_digest = doc.get("adapter_digest")
    adapter_id = doc.get("adapter_id")
    if isinstance(adapter_digest, str) and adapter_id != "obs-adapter-" + adapter_digest[:16]:
        errors.append(
            _index_error(
                "ADAPTER_ID_MISMATCH",
                f"adapter_id does not derive from adapter_digest: {adapter_id}",
            )
        )
    files = doc.get("adapter_files")
    if _loop_files_digest(files) != adapter_digest:
        errors.append(
            _index_error(
                "ADAPTER_FILES_DIGEST_MISMATCH",
                "adapter_files sha256 map does not reproduce adapter_digest",
            )
        )
    manifest_sha = _loop_chain(files, "adapter_manifest.json", "sha256")
    if not isinstance(manifest_sha, str) or doc.get("adapter_manifest_digest") != manifest_sha:
        errors.append(
            _index_error(
                "ADAPTER_MANIFEST_DIGEST_MISMATCH",
                "adapter_manifest_digest does not equal adapter_files['adapter_manifest.json'].sha256",
            )
        )
    provenance_ok = all(
        isinstance(doc.get(key), str) and bool(doc.get(key).strip())
        for key in ("base_model", "base_model_revision", "adapter_format")
    ) and _is_sha256_hex(doc.get("adapter_manifest_digest"))
    if not provenance_ok:
        errors.append(
            _index_error(
                "ADAPTER_PROVENANCE_MISSING",
                "adapter provenance requires non-empty base_model/base_model_revision/adapter_format and sha256 adapter_manifest_digest",
            )
        )
    run_id = doc.get("run_id")
    run = by_key.get(("run", run_id)) if isinstance(run_id, str) else None
    if run is None:
        errors.append(
            _index_error("ADAPTER_RUN_MISSING", f"no run artifact with id {run_id!r} for adapter")
        )
    else:
        rb = run.get("bindings") or {}
        package = _loop_dict(doc.get("package"))
        mismatch = (
            rb.get("run_id") != doc.get("run_id")
            or rb.get("job_id") != doc.get("job_id")
            or rb.get("package_id") != package.get("package_id")
            or rb.get("dataset_id") != package.get("dataset_id")
            or rb.get("package_manifest_sha256") != package.get("package_manifest_sha256")
            or rb.get("adapter_id") != doc.get("adapter_id")
            or rb.get("adapter_digest") != doc.get("adapter_digest")
        )
        if mismatch:
            errors.append(
                _index_error("ADAPTER_RUN_MISMATCH", "adapter record bindings do not match run")
            )
    report_id = doc.get("eval_report_id")
    report = by_key.get(("eval_report", report_id)) if isinstance(report_id, str) else None
    if report is None:
        errors.append(
            _index_error(
                "ADAPTER_REPORT_MISSING",
                f"no eval_report artifact with id {report_id!r} for adapter",
            )
        )
    elif doc.get("eval_report_digest") != report.get("digest"):
        errors.append(
            _index_error(
                "ADAPTER_REPORT_MISMATCH",
                "adapter eval_report_digest does not match referenced eval_report digest",
            )
        )
    gate_id = doc.get("gate_id")
    gate = by_key.get(("gate", gate_id)) if isinstance(gate_id, str) else None
    if gate is None:
        errors.append(
            _index_error("ADAPTER_GATE_MISSING", f"no gate artifact with id {gate_id!r} for adapter")
        )
    else:
        gb = gate.get("bindings") or {}
        if (
            gb.get("passed") is not True
            or doc.get("gate_passed") is not True
            or gb.get("report_id") != doc.get("eval_report_id")
            or gb.get("adapter_id") != doc.get("adapter_id")
        ):
            errors.append(
                _index_error(
                    "ADAPTER_GATE_MISMATCH",
                    "adapter gate binding does not match a passed gate for this report/adapter",
                )
            )
    return errors


def _index_validate_registry(registry_dir: Optional[Path]) -> dict[str, Any]:
    if registry_dir is None:
        return {
            "valid": False,
            "errors": [
                _index_error(
                    "REGISTRY_CHECK_FAILED",
                    "adapter registry directory is missing",
                    check="registry_parse",
                )
            ],
        }
    validation = validate_adapter_registry(registry_dir)
    errors: list[dict[str, Any]] = []
    for name in validation.get("failed_checks") or []:
        errors.append(
            _index_error(
                "REGISTRY_CHECK_FAILED",
                f"adapter registry check failed: {name}",
                check=name,
            )
        )
    return {"valid": not errors, "errors": errors}


def _validate_loop_artifacts(
    entries: list[dict[str, Any]],
    docs_by_path: dict[str, dict[str, Any]],
    registry_dirs: dict[str, Path],
    root: Path,
) -> None:
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    eval_set_by_digest: dict[str, dict[str, Any]] = {}
    for entry in entries:
        artifact_id = entry.get("id")
        if isinstance(artifact_id, str) and artifact_id:
            by_key.setdefault((entry["kind"], artifact_id), entry)
        if entry["kind"] == "eval_set":
            value = (entry.get("bindings") or {}).get("eval_set_digest")
            if isinstance(value, str) and value:
                eval_set_by_digest.setdefault(value, entry)
    for entry in entries:
        kind = entry["kind"]
        if kind == "registry":
            entry["validation"] = _index_validate_registry(registry_dirs.get(entry["id"]))
            continue
        if entry["validation"]["errors"]:
            continue
        doc = docs_by_path.get(entry["path"])
        if doc is None:
            continue
        if kind == "job":
            errors = _index_validate_job(doc)
        elif kind == "run":
            errors = _index_validate_run(doc, by_key)
        elif kind == "eval_set":
            manifest_path = root / entry["path"]
            try:
                manifest_sha256 = _sha256_file(manifest_path)
            except OSError:
                manifest_sha256 = ""
            errors = _index_validate_eval_set(doc, manifest_path, manifest_sha256)
        elif kind == "eval_run":
            errors = _index_validate_eval_run(doc, by_key, eval_set_by_digest)
        elif kind == "eval_report":
            errors = _index_validate_eval_report(doc, by_key, eval_set_by_digest)
        elif kind == "gate":
            errors = _index_validate_gate(doc, by_key)
        elif kind == "adapter":
            errors = _index_validate_adapter(doc, by_key)
        else:
            errors = []
        entry["validation"] = {"valid": not errors, "errors": errors}


def _index_summary(entries: list[dict[str, Any]]) -> dict[str, Any]:
    by_kind: dict[str, dict[str, int]] = {}
    valid_count = 0
    invalid_count = 0
    for entry in entries:
        bucket = by_kind.setdefault(entry["kind"], {"total": 0, "valid": 0, "invalid": 0})
        bucket["total"] += 1
        if (entry.get("validation") or {}).get("valid") is True:
            bucket["valid"] += 1
            valid_count += 1
        else:
            bucket["invalid"] += 1
            invalid_count += 1
    active_adapter_id: Optional[str] = None
    for entry in entries:
        if entry["kind"] != "registry":
            continue
        value = (entry.get("bindings") or {}).get("active_adapter_id")
        if isinstance(value, str) and value:
            active_adapter_id = value
            break
    return {
        "total": len(entries),
        "valid": valid_count,
        "invalid": invalid_count,
        "by_kind": by_kind,
        "active_adapter_id": active_adapter_id,
    }


def build_training_loop_index(
    root: str | Path, *, exclude_paths: Iterable[str | Path] = ()
) -> dict[str, Any]:
    """Build the deterministic read-only training-loop index for one root directory."""
    root_path = _normalize_path(root)
    if not root_path.is_dir():
        raise TrainingLoopError(
            "TRAINING_LOOP_ROOT_NOT_FOUND",
            f"training loop root is not a directory: {root_path}",
            {"root": str(root_path)},
        )
    registry_dirs = _loop_registry_dirs(root_path)
    candidates = _loop_index_candidates(root_path, exclude_paths)
    entries: list[dict[str, Any]] = []
    docs_by_path: dict[str, dict[str, Any]] = {}

    for reg_rel in sorted(registry_dirs):
        reg_path = registry_dirs[reg_rel]
        digest = _loop_registry_digest(reg_path)
        schema_value: Optional[str] = None
        active_path = reg_path / "active.json"
        if active_path.is_file() and not active_path.is_symlink():
            try:
                active_doc = json.loads(active_path.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001 - unreadable pointer surfaces via registry validation
                active_doc = None
            if isinstance(active_doc, dict) and isinstance(active_doc.get("schema"), str):
                schema_value = active_doc["schema"]
        entries.append(
            _loop_artifact_entry(
                "registry", schema_value, reg_rel, digest, reg_rel, [reg_rel], None, reg_path
            )
        )

    for rel in candidates:
        abs_path = root_path / rel
        try:
            raw = abs_path.read_bytes()
        except OSError:
            continue
        raw_sha = _sha256_bytes(raw)
        try:
            parsed: Any = json.loads(raw.decode("utf-8"))
        except Exception:  # noqa: BLE001 - invalid JSON becomes an invalid entry
            parsed = None
        doc = parsed if isinstance(parsed, dict) else None
        classification = _loop_classify(rel, doc, registry_dirs)
        if classification is None:
            continue
        kind = classification["kind"]
        if doc is not None:
            digest = _sha256_text(_canonical_json(doc))
            docs_by_path[rel] = doc
        else:
            digest = raw_sha
        entry = _loop_artifact_entry(
            kind,
            classification["schema"],
            classification["id"],
            digest,
            rel,
            [rel],
            doc,
            None,
            manifest_path=abs_path,
            manifest_sha256=raw_sha,
        )
        errors = list(classification["errors"])
        entry["validation"] = {"valid": not errors, "errors": errors}
        entries.append(entry)

    folded = _loop_fold_entries(entries)
    folded.sort(
        key=lambda item: (
            TRAINING_LOOP_KIND_RANK.get(item["kind"], 99),
            item.get("id") or "",
            item.get("path") or "",
        )
    )
    _validate_loop_artifacts(folded, docs_by_path, registry_dirs, root_path)
    document: dict[str, Any] = {
        "schema": TRAINING_LOOP_INDEX_SCHEMA,
        "root": str(root_path),
        "summary": _index_summary(folded),
        "artifacts": folded,
    }
    document["index_digest"] = _sha256_text(_canonical_json(document))
    return document


def training_loop_index_text(document: dict[str, Any]) -> str:
    return json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def write_training_loop_index(
    root: str | Path, out: str | Path
) -> tuple[dict[str, Any], str]:
    raw_out = str(out)
    if raw_out.endswith(".json"):
        out_path = Path(out).expanduser().resolve()
    else:
        out_path = Path(out, "training_loop_index.json").expanduser().resolve()
    document = build_training_loop_index(root, exclude_paths=[out_path])
    text = training_loop_index_text(document)
    _write_json(out_path, document)
    return document, text


def _training_loop_index_by_key(index: dict[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in index.get("artifacts") or []:
        artifact_id = entry.get("id")
        if isinstance(artifact_id, str) and artifact_id:
            by_key.setdefault((entry.get("kind"), artifact_id), entry)
    return by_key


def training_loop_run_detail(index: dict[str, Any], run_id: str) -> dict[str, Any]:
    """Derive the read-only run detail view purely from an index document."""
    artifacts = index.get("artifacts") or []
    by_key = _training_loop_index_by_key(index)
    run = by_key.get(("run", run_id))
    if run is None:
        raise TrainingLoopError(
            "TRAINING_LOOP_RUN_NOT_FOUND",
            f"training run not found in index: {run_id}",
            {"run_id": run_id},
        )
    rb = run.get("bindings") or {}
    package = {
        "package_id": rb.get("package_id"),
        "dataset_id": rb.get("dataset_id"),
        "package_manifest_sha256": rb.get("package_manifest_sha256"),
        "config_hash": rb.get("config_hash"),
        "seed": rb.get("seed"),
    }
    job_id = rb.get("job_id")
    job = by_key.get(("job", job_id)) if isinstance(job_id, str) else None
    adapter_id = rb.get("adapter_id")
    record = by_key.get(("adapter", adapter_id)) if isinstance(adapter_id, str) else None
    record_bindings = (record or {}).get("bindings") or {}
    provenance = {
        key: (record_bindings.get(key) if record is not None else None)
        for key in ADAPTER_PROVENANCE_KEYS
    }
    adapter_view = {
        "adapter_id": rb.get("adapter_id"),
        "adapter_digest": rb.get("adapter_digest"),
        "adapter_manifest_digest": rb.get("adapter_manifest_digest"),
        "provenance": provenance,
        "record": record,
    }
    eval_runs = sorted(
        [
            entry
            for entry in artifacts
            if entry.get("kind") == "eval_run"
            and (entry.get("bindings") or {}).get("run_id") == run_id
        ],
        key=lambda entry: (entry.get("id") or "", entry.get("path") or ""),
    )
    eval_reports = sorted(
        [
            entry
            for entry in artifacts
            if entry.get("kind") == "eval_report"
            and (entry.get("bindings") or {}).get("run_id") == run_id
        ],
        key=lambda entry: (entry.get("id") or "", entry.get("path") or ""),
    )
    eval_set_digests: set[str] = set()
    for entry in list(eval_runs) + list(eval_reports):
        value = (entry.get("bindings") or {}).get("eval_set_digest")
        if isinstance(value, str) and value:
            eval_set_digests.add(value)
    eval_set_candidates = [
        entry
        for entry in artifacts
        if entry.get("kind") == "eval_set"
        and (entry.get("bindings") or {}).get("eval_set_digest") in eval_set_digests
    ]
    eval_set_entry = (
        min(eval_set_candidates, key=lambda entry: (entry.get("id") or "", entry.get("path") or ""))
        if eval_set_candidates
        else None
    )
    report_ids = {
        entry.get("id") for entry in eval_reports if isinstance(entry.get("id"), str)
    }
    gates = sorted(
        [
            entry
            for entry in artifacts
            if entry.get("kind") == "gate"
            and (
                (entry.get("bindings") or {}).get("report_id") in report_ids
                or (
                    isinstance(adapter_id, str)
                    and bool(adapter_id)
                    and (entry.get("bindings") or {}).get("adapter_id") == adapter_id
                )
            )
        ],
        key=lambda entry: (entry.get("id") or "", entry.get("path") or ""),
    )
    validation = run.get("validation") or {"valid": False, "errors": []}
    return {
        "schema": TRAINING_LOOP_RUN_DETAIL_SCHEMA,
        "index_digest": index.get("index_digest"),
        "run_id": run_id,
        "run": run,
        "package": package,
        "job": job,
        "adapter": adapter_view,
        "eval_set": eval_set_entry,
        "eval_runs": eval_runs,
        "eval_reports": eval_reports,
        "gates": gates,
        "validation": validation,
    }


def training_loop_active_adapter(index: dict[str, Any]) -> dict[str, Any]:
    """Derive the read-only active-adapter view purely from an index document."""
    artifacts = index.get("artifacts") or []
    by_key = _training_loop_index_by_key(index)
    registry_entry = next(
        (entry for entry in artifacts if entry.get("kind") == "registry"), None
    )
    active_id = (
        (registry_entry.get("bindings") or {}).get("active_adapter_id")
        if registry_entry is not None
        else None
    )
    if not isinstance(active_id, str) or not active_id:
        raise TrainingLoopError(
            "TRAINING_LOOP_ACTIVE_ADAPTER_NOT_FOUND",
            "adapter registry has no active adapter pointer in the index",
        )
    registry_bindings = (registry_entry or {}).get("bindings") or {}
    record = by_key.get(("adapter", active_id))
    derived_errors: list[dict[str, Any]] = []
    if record is None:
        derived_errors.append(
            _index_error(
                "ACTIVE_ADAPTER_RECORD_MISSING",
                f"active adapter record is missing from the index: {active_id}",
            )
        )
        fields = {
            "adapter_id": registry_bindings.get("active_adapter_id"),
            "adapter_digest": registry_bindings.get("active_adapter_digest"),
            "run_id": registry_bindings.get("active_run_id"),
            "job_id": registry_bindings.get("active_job_id"),
            "package_id": registry_bindings.get("active_package_id"),
            "dataset_id": registry_bindings.get("active_dataset_id"),
            "eval_report_id": registry_bindings.get("active_eval_report_id"),
            "gate_id": registry_bindings.get("active_gate_id"),
            "base_model": registry_bindings.get("active_base_model"),
            "base_model_revision": registry_bindings.get("active_base_model_revision"),
            "tokenizer": None,
            "tokenizer_revision": None,
            "adapter_format": registry_bindings.get("active_adapter_format"),
            "peft_config": None,
            "adapter_manifest_digest": registry_bindings.get("active_adapter_manifest_digest"),
        }
    else:
        record_bindings = record.get("bindings") or {}
        fields = {
            key: record_bindings.get(key)
            for key in (
                "adapter_id",
                "adapter_digest",
                "run_id",
                "job_id",
                "package_id",
                "dataset_id",
                "eval_report_id",
                "gate_id",
                "base_model",
                "base_model_revision",
                "tokenizer",
                "tokenizer_revision",
                "adapter_format",
                "peft_config",
                "adapter_manifest_digest",
            )
        }
        pointer_fields = (
            ("adapter_digest", "active_adapter_digest"),
            ("run_id", "active_run_id"),
            ("package_id", "active_package_id"),
            ("dataset_id", "active_dataset_id"),
            ("eval_report_id", "active_eval_report_id"),
            ("gate_id", "active_gate_id"),
            ("base_model", "active_base_model"),
            ("base_model_revision", "active_base_model_revision"),
            ("adapter_format", "active_adapter_format"),
            ("adapter_manifest_digest", "active_adapter_manifest_digest"),
        )
        for field, pointer_key in pointer_fields:
            if record_bindings.get(field) != registry_bindings.get(pointer_key):
                derived_errors.append(
                    _index_error(
                        "ACTIVE_ADAPTER_MISMATCH",
                        f"active adapter pointer {pointer_key} does not match adapter record {field}",
                        field=field,
                    )
                )
    validation_errors: list[dict[str, Any]] = []
    if registry_entry is not None:
        validation_errors.extend((registry_entry.get("validation") or {}).get("errors") or [])
    if record is not None:
        validation_errors.extend((record.get("validation") or {}).get("errors") or [])
    validation_errors.extend(derived_errors)
    provenance = {
        "base_model": fields.get("base_model"),
        "base_model_revision": fields.get("base_model_revision"),
        "tokenizer": fields.get("tokenizer"),
        "tokenizer_revision": fields.get("tokenizer_revision"),
        "adapter_format": fields.get("adapter_format"),
        "peft_config": fields.get("peft_config"),
        "adapter_manifest_digest": fields.get("adapter_manifest_digest"),
    }
    return {
        "schema": TRAINING_LOOP_ACTIVE_ADAPTER_SCHEMA,
        "index_digest": index.get("index_digest"),
        "adapter_id": fields.get("adapter_id"),
        "adapter_digest": fields.get("adapter_digest"),
        "run_id": fields.get("run_id"),
        "job_id": fields.get("job_id"),
        "package_id": fields.get("package_id"),
        "dataset_id": fields.get("dataset_id"),
        "eval_report_id": fields.get("eval_report_id"),
        "gate_id": fields.get("gate_id"),
        "base_model": fields.get("base_model"),
        "base_model_revision": fields.get("base_model_revision"),
        "tokenizer": fields.get("tokenizer"),
        "tokenizer_revision": fields.get("tokenizer_revision"),
        "adapter_format": fields.get("adapter_format"),
        "peft_config": fields.get("peft_config"),
        "adapter_manifest_digest": fields.get("adapter_manifest_digest"),
        "provenance": provenance,
        "validation": {"valid": not validation_errors, "errors": validation_errors},
    }


def training_loop_adapters(index: dict[str, Any]) -> dict[str, Any]:
    """Derive the read-only adapters list view purely from an index document."""
    artifacts = index.get("artifacts") or []
    registry_entry = next(
        (entry for entry in artifacts if entry.get("kind") == "registry"), None
    )
    active_adapter_id = (
        (registry_entry.get("bindings") or {}).get("active_adapter_id")
        if registry_entry is not None
        else None
    )
    adapter_entries = sorted(
        [entry for entry in artifacts if entry.get("kind") == "adapter"],
        key=lambda entry: (entry.get("id") or "", entry.get("path") or ""),
    )
    adapters: list[dict[str, Any]] = []
    for entry in adapter_entries:
        bindings = entry.get("bindings") or {}
        item = {
            key: bindings.get(key)
            for key in (
                "adapter_id",
                "adapter_digest",
                "run_id",
                "job_id",
                "package_id",
                "dataset_id",
                "eval_report_id",
                "gate_id",
                "base_model",
                "base_model_revision",
                "tokenizer",
                "tokenizer_revision",
                "adapter_format",
                "peft_config",
                "adapter_manifest_digest",
            )
        }
        item["digest"] = entry.get("digest")
        item["validation"] = entry.get("validation")
        adapters.append(item)
    return {
        "schema": TRAINING_LOOP_ADAPTERS_SCHEMA,
        "index_digest": index.get("index_digest"),
        "active_adapter_id": active_adapter_id,
        "adapters": adapters,
    }

# ---------------------------------------------------------------------------
# 8. Multi-report eval suite + stability gate
# ---------------------------------------------------------------------------

EVAL_SUITE_SCHEMA = "bench-observation-eval-suite.v1"
EVAL_SUITE_TOP_LEVEL_KEYS = (
    "schema",
    "suite_id",
    "suite_digest",
    "run_id",
    "job_id",
    "adapter_id",
    "adapter_digest",
    "package_id",
    "dataset_id",
    "package_manifest_sha256",
    "eval_set_digest",
    "eval_set_manifest_sha256",
    "report_count",
    "sample_count",
    "reports",
    "overall",
    "by_ability",
)
EVAL_SUITE_REPORT_KEYS = (
    "report_id",
    "report_digest",
    "sample_count",
    "result_count",
    "missing_sample_count",
    "missing_sample_keys",
)
EVAL_SUITE_STAT_KEYS = (
    "n_reports",
    "mean",
    "sample_stddev",
    "ci_low",
    "ci_high",
    "missing",
    "null",
    "absent",
    "n",
)
EVAL_SUITE_CI_Z = 1.96


def _eval_suite_validate_report_shape(report: Any) -> None:
    if not isinstance(report, dict):
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report must be a JSON object")
    report_id = report.get("report_id")
    if not isinstance(report_id, str) or not report_id.strip():
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report requires non-empty report_id")
    for field in ("sample_count", "result_count", "missing_sample_count"):
        value = report.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise TrainingLoopError(
                "EVAL_REPORT_INVALID", f"eval report {field} must be a non-negative integer"
            )
    missing_keys = report.get("missing_sample_keys")
    if not isinstance(missing_keys, list) or not all(isinstance(item, str) for item in missing_keys):
        raise TrainingLoopError(
            "EVAL_REPORT_INVALID", "eval report missing_sample_keys must be a list of strings"
        )
    if not isinstance(report.get("metrics"), dict):
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report metrics must be an object")
    by_ability = report.get("by_ability")
    if not isinstance(by_ability, dict):
        raise TrainingLoopError("EVAL_REPORT_INVALID", "eval report by_ability must be an object")
    for ability, entry in by_ability.items():
        if not isinstance(entry, dict) or not isinstance(entry.get("metrics"), dict):
            raise TrainingLoopError(
                "EVAL_REPORT_INVALID",
                f"eval report by_ability[{ability}] requires a metrics object",
            )


def _eval_suite_report_digest(report: dict[str, Any]) -> str:
    return _sha256_text(_canonical_json(report))


def _eval_suite_assert_report_binding(
    report: dict[str, Any],
    run: dict[str, Any],
    eval_meta: dict[str, Any],
    frozen: dict[str, Any],
) -> None:
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    eval_set_block = report.get("eval_set") if isinstance(report.get("eval_set"), dict) else {}
    expected_fields: list[tuple[str, Any, Any]] = [
        ("run_id", run.get("run_id"), report.get("run_id")),
        ("adapter_id", adapter.get("adapter_id"), report.get("adapter_id")),
        ("adapter_digest", adapter.get("adapter_digest"), report.get("adapter_digest")),
        ("package_id", package.get("package_id"), report.get("package_id")),
        ("dataset_id", package.get("dataset_id"), report.get("dataset_id")),
        (
            "package_manifest_sha256",
            package.get("package_manifest_sha256"),
            report.get("package_manifest_sha256"),
        ),
        ("eval_set_digest", eval_meta.get("digest"), report.get("eval_set_digest")),
        ("eval_set.digest", eval_meta.get("digest"), eval_set_block.get("digest")),
    ]
    if "eval_set_manifest_sha256" in report:
        expected_fields.append(
            (
                "eval_set_manifest_sha256",
                frozen.get("manifest_sha256"),
                report.get("eval_set_manifest_sha256"),
            )
        )
    mismatches = {
        field: {"expected": expected, "actual": actual}
        for field, expected, actual in expected_fields
        if expected != actual
    }
    if mismatches:
        raise TrainingLoopError(
            "EVAL_SUITE_MISMATCH",
            "eval report binding does not match run/frozen eval set",
            mismatches,
        )


def _eval_suite_metric_names(reports: list[dict[str, Any]]) -> list[str]:
    names: set[str] = set()
    for report in reports:
        metrics = report.get("metrics") if isinstance(report.get("metrics"), dict) else {}
        names.update(metrics.keys())
        by_ability = report.get("by_ability") if isinstance(report.get("by_ability"), dict) else {}
        for entry in by_ability.values():
            if isinstance(entry, dict) and isinstance(entry.get("metrics"), dict):
                names.update(entry["metrics"].keys())
    return sorted(names)


def _eval_suite_ability_names(reports: list[dict[str, Any]], eval_meta: dict[str, Any]) -> list[str]:
    names: set[str] = set(eval_meta.get("abilities") or [])
    for report in reports:
        by_ability = report.get("by_ability") if isinstance(report.get("by_ability"), dict) else {}
        names.update(by_ability.keys())
    return sorted(names)


def _eval_suite_stat_entry(
    values: list[float],
    report_count: int,
    null_count: int,
    absent_count: int,
    n_count: int,
) -> dict[str, Any]:
    n_reports = len(values)
    mean: Optional[float]
    sample_stddev: Optional[float]
    ci_low: Optional[float]
    ci_high: Optional[float]
    if n_reports == 0:
        mean = None
        sample_stddev = None
        ci_low = None
        ci_high = None
    elif n_reports == 1:
        mean = _round6(values[0])
        sample_stddev = None
        ci_low = None
        ci_high = None
    else:
        raw_mean = sum(values) / n_reports
        raw_sd = math.sqrt(
            sum((value - raw_mean) ** 2 for value in values) / (n_reports - 1)
        )
        half = EVAL_SUITE_CI_Z * raw_sd / math.sqrt(n_reports)
        mean = _round6(raw_mean)
        sample_stddev = _round6(raw_sd)
        ci_low = _round6(raw_mean - half)
        ci_high = _round6(raw_mean + half)
    return {
        "n_reports": n_reports,
        "mean": mean,
        "sample_stddev": sample_stddev,
        "ci_low": ci_low,
        "ci_high": ci_high,
        "missing": report_count - n_reports,
        "null": null_count,
        "absent": absent_count,
        "n": n_count,
    }


def _eval_suite_count_value(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return 0


def _eval_suite_scope_stats(
    reports: list[dict[str, Any]], ability_or_none: Optional[str], metric: str
) -> dict[str, Any]:
    values: list[float] = []
    null_count = 0
    absent_count = 0
    n_count = 0
    for report in reports:
        if ability_or_none is None:
            metrics = report.get("metrics") if isinstance(report.get("metrics"), dict) else {}
            entry = metrics.get(metric)
        else:
            by_ability = report.get("by_ability") if isinstance(report.get("by_ability"), dict) else {}
            ability_entry = by_ability.get(ability_or_none)
            if isinstance(ability_entry, dict) and isinstance(ability_entry.get("metrics"), dict):
                entry = ability_entry["metrics"].get(metric)
            else:
                entry = None
        if not isinstance(entry, dict):
            continue
        value = entry.get("value")
        if _is_number(value):
            values.append(float(value))
        null_count += _eval_suite_count_value(entry.get("null"))
        absent_count += _eval_suite_count_value(entry.get("absent"))
        n_count += _eval_suite_count_value(entry.get("n"))
    return _eval_suite_stat_entry(values, len(reports), null_count, absent_count, n_count)


def _eval_suite_identity(suite_body: dict[str, Any]) -> tuple[str, str]:
    suite_id = "obs-suite-" + _sha256_text(_canonical_json(suite_body))[:16]
    suite_digest = _sha256_text(_canonical_json({**suite_body, "suite_id": suite_id}))
    return suite_id, suite_digest


def _eval_suite_check_stat_entry(entry: Any, label: str) -> None:
    if not isinstance(entry, dict) or set(entry.keys()) != set(EVAL_SUITE_STAT_KEYS):
        raise TrainingLoopError("EVAL_SUITE_INVALID", f"{label} must be a stat entry with 9 keys")
    for field in ("n_reports", "missing", "null", "absent", "n"):
        value = entry.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"{label}.{field} must be a non-negative integer"
            )
    for field in ("mean", "sample_stddev", "ci_low", "ci_high"):
        value = entry.get(field)
        if value is not None and not _is_number(value):
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"{label}.{field} must be null or a finite number"
            )


def _validate_eval_suite_document(suite: Any) -> dict[str, Any]:
    if not isinstance(suite, dict) or suite.get("schema") != EVAL_SUITE_SCHEMA:
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite schema mismatch")
    if set(suite.keys()) != set(EVAL_SUITE_TOP_LEVEL_KEYS):
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID",
            "eval suite must contain exactly the 17 top-level keys",
            {"keys": sorted(suite.keys())},
        )
    for field in (
        "run_id",
        "job_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "eval_set_digest",
        "eval_set_manifest_sha256",
    ):
        value = suite.get(field)
        if not isinstance(value, str) or not value.strip():
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"eval suite {field} must be a non-empty string"
            )
    suite_id = suite.get("suite_id")
    if not isinstance(suite_id, str) or not suite_id.strip():
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite suite_id must be a non-empty string")
    suite_digest = suite.get("suite_digest")
    if not isinstance(suite_digest, str) or not _is_sha256_hex(suite_digest):
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite suite_digest must be 64 lowercase hex")
    reports = suite.get("reports")
    if not isinstance(reports, list) or not reports:
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite reports must be a non-empty list")
    report_ids: list[str] = []
    for index, item in enumerate(reports):
        if not isinstance(item, dict) or set(item.keys()) != set(EVAL_SUITE_REPORT_KEYS):
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"eval suite reports[{index}] must have exactly 6 keys"
            )
        report_id = item.get("report_id")
        if not isinstance(report_id, str) or not report_id.strip():
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"eval suite reports[{index}].report_id invalid"
            )
        if not _is_sha256_hex(item.get("report_digest")):
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"eval suite reports[{index}].report_digest invalid"
            )
        for field in ("sample_count", "result_count", "missing_sample_count"):
            value = item.get(field)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise TrainingLoopError(
                    "EVAL_SUITE_INVALID",
                    f"eval suite reports[{index}].{field} must be a non-negative integer",
                )
        missing_keys = item.get("missing_sample_keys")
        if not isinstance(missing_keys, list) or not all(isinstance(key, str) for key in missing_keys):
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID",
                f"eval suite reports[{index}].missing_sample_keys must be a list of strings",
            )
        report_ids.append(report_id)
    if report_ids != sorted(report_ids) or len(set(report_ids)) != len(report_ids):
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID", "eval suite reports must be strictly ascending by report_id"
        )
    report_count = suite.get("report_count")
    if not isinstance(report_count, int) or isinstance(report_count, bool) or report_count < 0:
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID", "eval suite report_count must be a non-negative integer"
        )
    if report_count != len(reports):
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID", "eval suite report_count does not match len(reports)"
        )
    sample_count = suite.get("sample_count")
    if not isinstance(sample_count, int) or isinstance(sample_count, bool) or sample_count < 0:
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID", "eval suite sample_count must be a non-negative integer"
        )
    overall = suite.get("overall")
    if not isinstance(overall, dict):
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite overall must be an object")
    for metric, entry in overall.items():
        _eval_suite_check_stat_entry(entry, f"overall.{metric}")
    by_ability = suite.get("by_ability")
    if not isinstance(by_ability, dict):
        raise TrainingLoopError("EVAL_SUITE_INVALID", "eval suite by_ability must be an object")
    for ability, entry in by_ability.items():
        if not isinstance(entry, dict) or set(entry.keys()) != {"samples", "metrics"}:
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID",
                f"by_ability.{ability} must contain exactly samples and metrics",
            )
        samples = entry.get("samples")
        if not isinstance(samples, int) or isinstance(samples, bool) or samples < 0:
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID",
                f"by_ability.{ability}.samples must be a non-negative integer",
            )
        metrics = entry.get("metrics")
        if not isinstance(metrics, dict):
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID", f"by_ability.{ability}.metrics must be an object"
            )
        for metric, stat_entry in metrics.items():
            _eval_suite_check_stat_entry(stat_entry, f"by_ability.{ability}.metrics.{metric}")
    body = {key: value for key, value in suite.items() if key not in ("suite_id", "suite_digest")}
    recomputed_id, recomputed_digest = _eval_suite_identity(body)
    if suite_id != recomputed_id or suite_digest != recomputed_digest:
        raise TrainingLoopError(
            "EVAL_SUITE_INVALID",
            "eval suite suite_id/suite_digest does not match recomputed identity",
            {
                "suite_id": suite_id,
                "expected_suite_id": recomputed_id,
                "suite_digest": suite_digest,
                "expected_suite_digest": recomputed_digest,
            },
        )
    return suite


def _eval_doc_eval_set_digest(doc: Any) -> Any:
    if not isinstance(doc, dict):
        return None
    schema = doc.get("schema")
    if schema == EVAL_SUITE_SCHEMA:
        return doc.get("eval_set_digest")
    if schema == EVAL_REPORT_SCHEMA:
        eval_set = doc.get("eval_set")
        return eval_set.get("digest") if isinstance(eval_set, dict) else None
    return None


def _eval_doc_identity(doc: Any) -> Optional[str]:
    if not isinstance(doc, dict):
        return None
    if doc.get("schema") == EVAL_SUITE_SCHEMA:
        value = doc.get("suite_id")
        return value if isinstance(value, str) else None
    if doc.get("schema") == EVAL_REPORT_SCHEMA:
        value = doc.get("report_id")
        return value if isinstance(value, str) else None
    return None


def _eval_doc_metric_entry(doc: Any, scope: str, ability: Optional[str], metric: str) -> Any:
    if not isinstance(doc, dict):
        return None
    schema = doc.get("schema")
    if schema == EVAL_SUITE_SCHEMA:
        if scope == "overall":
            overall = doc.get("overall") if isinstance(doc.get("overall"), dict) else {}
            return overall.get(metric)
        by_ability = doc.get("by_ability") if isinstance(doc.get("by_ability"), dict) else {}
        ability_entry = by_ability.get(ability) if ability is not None else None
        if isinstance(ability_entry, dict) and isinstance(ability_entry.get("metrics"), dict):
            return ability_entry["metrics"].get(metric)
        return None
    if schema == EVAL_REPORT_SCHEMA:
        if scope == "overall":
            metrics = doc.get("metrics") if isinstance(doc.get("metrics"), dict) else {}
            return metrics.get(metric)
        by_ability = doc.get("by_ability") if isinstance(doc.get("by_ability"), dict) else {}
        ability_entry = by_ability.get(ability) if ability is not None else None
        if isinstance(ability_entry, dict) and isinstance(ability_entry.get("metrics"), dict):
            return ability_entry["metrics"].get(metric)
        return None
    return None


def _eval_doc_metric_view(
    doc: Any, scope: str, ability: Optional[str], metric: str
) -> Optional[dict[str, Any]]:
    entry = _eval_doc_metric_entry(doc, scope, ability, metric)
    if not isinstance(entry, dict):
        return None
    if doc.get("schema") == EVAL_SUITE_SCHEMA:
        mean = entry.get("mean")
        return {
            "value": float(mean) if _is_number(mean) else None,
            "ci_low": entry.get("ci_low"),
        }
    return entry


def _eval_suite_ci_low(doc: Any, scope: str, ability: Optional[str], metric: str) -> Any:
    if not isinstance(doc, dict) or doc.get("schema") != EVAL_SUITE_SCHEMA:
        return None
    entry = _eval_doc_metric_entry(doc, scope, ability, metric)
    if not isinstance(entry, dict):
        return None
    return entry.get("ci_low")


def aggregate_eval_reports(
    run_dir: str | Path,
    eval_set_dir: str | Path,
    report_paths: Iterable[str | Path],
    out_dir: str | Path,
) -> dict[str, Any]:
    """Aggregate multiple bound eval reports over one run/adapter/frozen eval set into an eval suite."""
    run = _load_training_run(run_dir)
    _verify_run_adapter(run)
    eval_rows, eval_by_key, eval_meta, frozen = _load_frozen_eval_set_for_report(
        _normalize_path(eval_set_dir), run
    )
    paths_list = list(report_paths) if report_paths is not None else []
    if not paths_list:
        raise TrainingLoopError("USAGE", "at least one eval report is required")
    collected: list[tuple[dict[str, Any], str]] = []
    seen_ids: set[str] = set()
    seen_digests: set[str] = set()
    for raw_path in paths_list:
        report = _read_json(_normalize_path(raw_path), "EVAL_REPORT_INVALID", "eval report")
        if report.get("schema") != EVAL_REPORT_SCHEMA:
            raise TrainingLoopError(
                "EVAL_REPORT_INVALID", f"unexpected eval report schema: {report.get('schema')}"
            )
        _eval_suite_validate_report_shape(report)
        _eval_suite_assert_report_binding(report, run, eval_meta, frozen)
        digest = _eval_suite_report_digest(report)
        report_id = report["report_id"]
        if report_id in seen_ids or digest in seen_digests:
            raise TrainingLoopError(
                "EVAL_SUITE_INVALID",
                "duplicate eval report in suite aggregation",
                {"report_id": report_id, "report_digest": digest},
            )
        seen_ids.add(report_id)
        seen_digests.add(digest)
        collected.append((report, digest))
    collected.sort(key=lambda item: item[0]["report_id"])
    reports = [report for report, _digest in collected]
    metric_names = _eval_suite_metric_names(reports)
    ability_names = _eval_suite_ability_names(reports, eval_meta)
    overall = {
        metric: _eval_suite_scope_stats(reports, None, metric) for metric in metric_names
    }
    samples_by_ability = eval_meta.get("samples_by_ability") or {}
    by_ability = {
        ability: {
            "samples": int(samples_by_ability.get(ability, 0)),
            "metrics": {
                metric: _eval_suite_scope_stats(reports, ability, metric)
                for metric in metric_names
            },
        }
        for ability in ability_names
    }
    report_summaries = [
        {
            "report_id": report["report_id"],
            "report_digest": digest,
            "sample_count": report["sample_count"],
            "result_count": report["result_count"],
            "missing_sample_count": report["missing_sample_count"],
            "missing_sample_keys": list(report["missing_sample_keys"]),
        }
        for report, digest in collected
    ]
    adapter = run.get("adapter") if isinstance(run.get("adapter"), dict) else {}
    package = run.get("package") if isinstance(run.get("package"), dict) else {}
    suite_body = {
        "schema": EVAL_SUITE_SCHEMA,
        "run_id": run.get("run_id"),
        "job_id": run.get("job_id"),
        "adapter_id": adapter.get("adapter_id"),
        "adapter_digest": adapter.get("adapter_digest"),
        "package_id": package.get("package_id"),
        "dataset_id": package.get("dataset_id"),
        "package_manifest_sha256": package.get("package_manifest_sha256"),
        "eval_set_digest": eval_meta["digest"],
        "eval_set_manifest_sha256": frozen["manifest_sha256"],
        "report_count": len(reports),
        "sample_count": eval_meta["rows"],
        "reports": report_summaries,
        "overall": overall,
        "by_ability": by_ability,
    }
    suite_id, suite_digest = _eval_suite_identity(suite_body)
    suite = {**suite_body, "suite_id": suite_id, "suite_digest": suite_digest}
    out_path = _normalize_path(out_dir)
    try:
        out_path.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise TrainingLoopError("USAGE", f"cannot create output directory: {exc}") from exc
    destination = out_path / "eval_suite.json"
    _write_json(destination, suite)
    return {**suite, "suite_path": str(destination)}
