"""FACET domain model flywheel: contracts + domain exporters."""

from .contracts import (
    ABILITY_CARD_SCHEMA,
    DATASET_MANIFEST_SCHEMA,
    DECISION_TRACE_SCHEMA,
    DOMAIN_PACK_SCHEMA,
    ModelFlywheelContractError,
    canonical_sha256,
    dataset_manifest_digest,
    validate_ability_card,
    validate_contract,
    validate_dataset_manifest,
    validate_decision_trace,
    validate_domain_pack,
)

from .domain_scaffold import (
    CATALOG_SCHEMA,
    COVERAGE_SCHEMA,
    audit_coverage,
    load_flywheel_catalog,
    scaffold_catalog,
)

from .labeled_exporter import (
    LABELED_EXPORT_SCHEMA,
    build_labeled_traces,
    export_labeled_pack,
    select_labeled_decision_point,
)

from .spawn_exporter import (
    build_spawn_traces,
    export_spawn_pack,
    select_spawn_decision_point,
)

from .synthetic import (
    SYNTHETIC_SOURCE_SYSTEM,
    build_synthetic_traces,
    generate_synthetic_dataset,
    select_binary_decision_point,
)

from .trainer import (
    FEATURE_VERSION,
    MODEL_ARTIFACT_SCHEMA,
    ModelTrainingError,
    load_verified_dataset,
    predict_baseline,
    train_baseline,
)

__all__ = [
    "ABILITY_CARD_SCHEMA",
    "DATASET_MANIFEST_SCHEMA",
    "DECISION_TRACE_SCHEMA",
    "DOMAIN_PACK_SCHEMA",
    "ModelFlywheelContractError",
    "canonical_sha256",
    "dataset_manifest_digest",
    "validate_ability_card",
    "validate_contract",
    "validate_dataset_manifest",
    "validate_decision_trace",
    "validate_domain_pack",
    "CATALOG_SCHEMA",
    "COVERAGE_SCHEMA",
    "audit_coverage",
    "load_flywheel_catalog",
    "scaffold_catalog",
    "LABELED_EXPORT_SCHEMA",
    "build_labeled_traces",
    "export_labeled_pack",
    "select_labeled_decision_point",
    "FEATURE_VERSION",
    "build_spawn_traces",
    "export_spawn_pack",
    "select_spawn_decision_point",
    "SYNTHETIC_SOURCE_SYSTEM",
    "build_synthetic_traces",
    "generate_synthetic_dataset",
    "select_binary_decision_point",
    "MODEL_ARTIFACT_SCHEMA",
    "ModelTrainingError",
    "load_verified_dataset",
    "predict_baseline",
    "train_baseline",
]
