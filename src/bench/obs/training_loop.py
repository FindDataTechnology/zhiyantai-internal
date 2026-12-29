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


def _verify_run_adapter(run: dict[str, Any]) -> None:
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
    normalized_eval_path = _normalize_path(eval_set_path)
    frozen: Optional[dict[str, Any]] = None
    if normalized_eval_path.is_dir():
        eval_rows, eval_by_key, eval_meta, frozen = _load_frozen_eval_set_for_report(
            normalized_eval_path, run
        )
    else:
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
    report: dict[str, Any] = {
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
        "base_model": provenance.get("base_model"),
        "base_model_revision": provenance.get("base_model_revision"),
        "adapter_format": provenance.get("adapter_format"),
        "adapter_manifest_digest": run.get("adapter_manifest_digest"),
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
        "base_model": target_record.get("base_model"),
        "base_model_revision": target_record.get("base_model_revision"),
        "adapter_format": target_record.get("adapter_format"),
        "adapter_manifest_digest": target_record.get("adapter_manifest_digest"),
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
            "active": None,
            "adapter_count": 0,
            "audit_count": 0,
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
        if target.exists():
            record = json.loads(target.read_text(encoding="utf-8"))
            add("active_adapter_digest_matches", record.get("adapter_digest") == active.get("adapter_digest"))
            add(
                "active_package_matches",
                (record.get("package") or {}).get("package_id") == active.get("package_id")
                and (record.get("package") or {}).get("dataset_id") == active.get("dataset_id"),
            )
            add("active_eval_report_matches", record.get("eval_report_id") == active.get("eval_report_id"))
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