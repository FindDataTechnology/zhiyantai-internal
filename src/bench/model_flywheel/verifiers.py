"""Deterministic semantic verifiers for pattern-level labeled_examples decision points.

The pattern-scaffolded domain packs declare three verifiers for each semantic
decision point (analysis claim, retrieval grounding, transaction reconciliation,
artifact acceptance, entry consistency) and the finance pack declares three more
for investment claims.  Before this module those verifier ids were descriptive
strings only: ``instrumentation_status`` stayed ``planned`` and even a complete
expert-labeled export could never become ``ready``.

These verifiers are a conservative, fail-closed rule baseline over the
pre-decision ``context`` described by each decision point's ``feature_groups``.
They never read the label or the human verdict.  The collector records each
verifier's result next to the trace so reviewers can see where the deterministic
baseline agrees with the expert label and where it does not; human/expert labels
remain the training target.  Verifiers are pure functions and deterministic.
"""

from __future__ import annotations

from typing import Any, Callable

SEMANTIC_VERIFIER_SCHEMA = "semantic_verifier_result.v1"

_PASS_STATUSES = {"pass", "passed", "ok", "success", "succeeded", "completed", "matched", "balanced"}
_REACHABLE_STATUSES = {"ok", "reachable", "200", "passed", "pass", "available", "up"}
_ALLOWED_LICENSE_TIERS = {
    "allowed",
    "licensed",
    "open",
    "public",
    "public_domain",
    "cc0",
    "mit",
    "apache-2.0",
    "commercial_ok",
    "authorized",
}
_FORBIDDEN_CONTEXT_KEYS = {"outcome", "verdict", "label", "result", "reasoning"}
_STALE_STATUSES = {"stale", "expired", "unavailable", "missing", "unknown"}


def _is_nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_nonempty(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict, set)):
        return len(value) > 0
    return True


def _is_str_ref_list(value: Any) -> bool:
    return (
        isinstance(value, list)
        and len(value) > 0
        and all(_is_nonempty_str(item) for item in value)
    )


def _flag(context: dict[str, Any], *keys: str) -> bool:
    return any(context.get(key) is True for key in keys)


def _status_passed(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower() in _PASS_STATUSES


def _nested_flag(value: Any, key: str) -> bool:
    if isinstance(value, dict):
        if value.get(key) is True:
            return True
        for child in value.values():
            if _nested_flag(child, key):
                return True
    elif isinstance(value, list):
        return any(_nested_flag(item, key) for item in value)
    return False


def _forbidden_paths(value: Any, path: str = "context") -> list[str]:
    paths: list[str] = []
    if isinstance(value, dict):
        for key in sorted(value, key=str):
            key_str = str(key)
            sub = f"{path}.{key_str}"
            if key_str.strip().lower() in _FORBIDDEN_CONTEXT_KEYS:
                paths.append(sub)
            else:
                paths.extend(_forbidden_paths(value[key], sub))
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            paths.extend(_forbidden_paths(item, f"{path}[{idx}]"))
    return paths


def _item_has_identifier(item: Any) -> bool:
    if _is_nonempty_str(item):
        return True
    if not isinstance(item, dict):
        return False
    return any(_is_nonempty_str(item.get(key)) for key in ("item_id", "id", "source_ref", "url", "uri"))


def _license_tier_allowed(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower() in _ALLOWED_LICENSE_TIERS


def _coverage_useful(coverage: Any) -> bool:
    if not _is_nonempty_str(coverage):
        return False
    return coverage.strip().lower() not in {"none", "unavailable", "empty", "missing"}


def _partial_coverage_disclosed(context: dict[str, Any]) -> bool:
    coverage = context.get("coverage")
    if isinstance(coverage, str) and coverage.strip().lower() == "partial":
        return context.get("degraded") is True or _is_nonempty(context.get("coverage_disclosure"))
    return True


def _valid_reconciliation_diff(diff: Any) -> bool:
    if diff is None:
        return False
    if isinstance(diff, bool):
        return False
    if isinstance(diff, (int, float)):
        return diff == 0
    if isinstance(diff, str):
        return diff.strip().lower() in {"", "0", "0.0", "matched", "balanced", "none"}
    if isinstance(diff, (list, dict)):
        return len(diff) == 0
    return False


def _valid_execution_receipt(receipt: Any) -> list[str]:
    failures: list[str] = []
    if isinstance(receipt, list):
        if not receipt:
            return ["missing_execution_receipt"]
        for item in receipt:
            failures.extend(_valid_execution_receipt(item))
        return failures
    if not isinstance(receipt, dict):
        return ["missing_execution_receipt"]
    if not any(_is_nonempty_str(receipt.get(key)) for key in ("receipt_id", "id", "run_id", "execution_id")):
        failures.append("missing_receipt_id")
    if not _status_passed(receipt.get("status")):
        failures.append("execution_not_passed")
    if _is_nonempty(receipt.get("error_code")):
        failures.append("execution_error_recorded")
    return failures


def _link_status_reachable(status: Any) -> bool:
    if _is_nonempty_str(status):
        return status.strip().lower() in _REACHABLE_STATUSES
    if isinstance(status, dict):
        if status.get("reachable") is False or status.get("ok") is False:
            return False
        if "status" in status:
            return _link_status_reachable(status["status"])
        if isinstance(status.get("status_code"), int):
            return 200 <= status["status_code"] < 400
        return False
    if isinstance(status, list):
        return bool(status) and all(_link_status_reachable(item) for item in status)
    return False


def _artifact_manifest_items(manifest: Any) -> tuple[list[Any], list[str]]:
    if isinstance(manifest, list):
        items = manifest
    elif isinstance(manifest, dict):
        nested = None
        for key in ("files", "items", "artifacts"):
            if isinstance(manifest.get(key), list):
                nested = manifest[key]
                break
        if nested is not None:
            items = nested
        elif any(_is_nonempty_str(manifest.get(key)) for key in ("path", "uri", "name", "artifact_id")):
            items = [manifest]
        elif manifest:
            items = [manifest]
        else:
            items = []
    else:
        items = []
    failures: list[str] = []
    if not items:
        return [], ["missing_artifacts"]
    for item in items:
        if _is_nonempty_str(item):
            continue
        if not isinstance(item, dict):
            failures.append("invalid_artifact_entry")
            continue
        if _item_has_identifier(item) or any(_is_nonempty_str(item.get(k)) for k in ("path", "uri", "name", "artifact_id")):
            continue
        if any(item.get(k) is True for k in ("empty", "missing")):
            failures.append("empty_or_missing_artifact")
        else:
            failures.append("artifact_entry_missing_reference")
    return items, failures


# ---------------------------------------------------------------------------
# analysis-workbench
# ---------------------------------------------------------------------------


def verify_analysis_evidence_completeness(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    checks = [
        ("analysis_object", "missing_analysis_object"),
        ("metrics_and_definitions", "missing_metrics_and_definitions"),
        ("conclusion", "missing_conclusion"),
        ("risk_disclosure", "missing_risk_disclosure"),
    ]
    for field, code in checks:
        if not _is_nonempty(context.get(field)):
            failures.append(code)
    if not _is_str_ref_list(context.get("evidence_refs")):
        failures.append("missing_evidence_refs")
    if not _is_nonempty(context.get("calculation_refs")):
        failures.append("missing_calculation_refs")
    return failures


def verify_analysis_reproducible_calculation(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("calculation_refs")):
        failures.append("missing_calculation_refs")
    reproduction_check = context.get("reproduction_check")
    if reproduction_check is not None:
        if isinstance(reproduction_check, dict):
            if not _status_passed(reproduction_check.get("status")):
                failures.append("reproduction_check_not_passed")
        elif not _status_passed(reproduction_check):
            failures.append("reproduction_check_not_passed")
    if context.get("reproducible") is False:
        failures.append("marked_not_reproducible")
    if _flag(
        context,
        "data_unavailable",
        "permission_denied",
        "calculation_failed",
        "calculation_unavailable",
        "unverifiable",
    ):
        failures.append("calculation_unverifiable")
    return failures


def verify_leakage_precheck_context(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if _forbidden_paths(context):
        failures.append("label_leakage_in_context")
    if _flag(context, "label_leakage_detected", "leakage_detected"):
        failures.append("label_leakage_detected")
    precheck = context.get("leakage_precheck")
    if precheck is not None:
        if isinstance(precheck, dict):
            if not _status_passed(precheck.get("status")):
                failures.append("leakage_precheck_not_passed")
        elif not _status_passed(precheck):
            failures.append("leakage_precheck_not_passed")
    return failures


# ---------------------------------------------------------------------------
# retrieval-catalog
# ---------------------------------------------------------------------------


def verify_retrieval_grounding_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("query")):
        failures.append("missing_query")
    items = context.get("returned_items")
    if not isinstance(items, list) or not items:
        failures.append("missing_returned_items")
    elif not all(_item_has_identifier(item) for item in items):
        failures.append("returned_item_missing_reference")
    elif _nested_flag(items, "unreachable"):
        failures.append("returned_item_not_reachable")
    if not _is_nonempty(context.get("provenance")):
        failures.append("missing_provenance")
    if _flag(context, "source_unavailable", "no_result", "no_results"):
        failures.append("source_unavailable_or_empty")
    if not _coverage_useful(context.get("coverage")):
        failures.append("coverage_not_usable")
    elif not _partial_coverage_disclosed(context):
        failures.append("partial_coverage_not_disclosed")
    unreachable = context.get("unreachable_items")
    if isinstance(unreachable, list) and unreachable:
        failures.append("unreachable_items_present")
    return failures


def verify_catalog_license_policy(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    tier = context.get("license_tier")
    if not _license_tier_allowed(tier):
        failures.append("license_tier_not_allowed")
    items = context.get("returned_items")
    if isinstance(items, list):
        for item in items:
            if isinstance(item, dict) and "license_tier" in item:
                if not _license_tier_allowed(item.get("license_tier")):
                    failures.append("item_license_not_allowed")
    usage = context.get("usage")
    commercial = False
    if isinstance(usage, str):
        commercial = "commercial" in usage.lower()
    elif isinstance(usage, dict):
        commercial = usage.get("commercial") is True or usage.get("use") in {"commercial", "commercial_use"}
    if context.get("commercial_use") is True:
        commercial = True
    if commercial:
        if context.get("commercial_use_allowed") is False or context.get("non_commercial_only") is True:
            failures.append("commercial_use_not_allowed")
    if _flag(context, "license_violation", "unauthorized_use"):
        failures.append("license_violation")
    return failures


def verify_source_freshness_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    freshness = context.get("freshness")
    if not _is_nonempty(freshness) and not _is_nonempty(context.get("as_of")):
        failures.append("missing_freshness")
    freshness_status = context.get("freshness_status")
    if isinstance(freshness_status, str) and freshness_status.strip().lower() in _STALE_STATUSES:
        failures.append("source_stale")
    if not _coverage_useful(context.get("coverage")):
        failures.append("coverage_not_usable")
    elif not _partial_coverage_disclosed(context):
        failures.append("partial_coverage_not_disclosed")
    if _flag(context, "source_unavailable"):
        failures.append("source_unavailable")
    return failures


# ---------------------------------------------------------------------------
# transaction-fulfillment
# ---------------------------------------------------------------------------


def verify_transaction_state_transition_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("entity_state")):
        failures.append("missing_entity_state")
    if not _is_nonempty(context.get("event")):
        failures.append("missing_event")
    if _flag(context, "invalid_transition", "skip_irreversible_point", "duplicate_posting"):
        failures.append("invalid_state_transition")
    if context.get("transition_valid") is False or context.get("state_transition_valid") is False:
        failures.append("invalid_state_transition")
    transition = context.get("transition")
    if isinstance(transition, dict):
        if transition.get("valid") is False or transition.get("allowed") is False:
            failures.append("invalid_state_transition")
    return failures


def verify_ledger_reconciliation_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("external_receipts")):
        failures.append("missing_external_receipts")
    if not _is_nonempty(context.get("ledger_entries")):
        failures.append("missing_ledger_entries")
    if "reconciliation_diff" not in context or context.get("reconciliation_diff") is None:
        failures.append("missing_reconciliation_diff")
    elif not _valid_reconciliation_diff(context.get("reconciliation_diff")):
        failures.append("reconciliation_diff_nonzero")
    reconciliation = context.get("reconciliation")
    if isinstance(reconciliation, dict) and "status" in reconciliation:
        if not _status_passed(reconciliation.get("status")):
            failures.append("reconciliation_not_matched")
    if _flag(context, "unreconciled", "missing_receipt"):
        failures.append("unreconciled_or_missing_receipt")
    return failures


def verify_transaction_idempotency_evidence(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty_str(context.get("idempotency_key")):
        failures.append("missing_idempotency_key")
    if not _is_nonempty(context.get("external_receipts")):
        failures.append("missing_external_receipts")
    if not _is_nonempty(context.get("ledger_entries")):
        failures.append("missing_ledger_entries")
    if _flag(context, "duplicate_posting", "missing_receipt"):
        failures.append("idempotency_violation")
    idem_status = context.get("idempotency_status")
    if isinstance(idem_status, str) and idem_status.strip().lower() not in {
        "pass",
        "passed",
        "ok",
        "idempotent",
        "new",
        "replayed",
        "unique",
    }:
        failures.append("idempotency_not_passed")
    return failures


# ---------------------------------------------------------------------------
# execution-tooling
# ---------------------------------------------------------------------------


def verify_artifact_acceptance_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("task_spec")):
        failures.append("missing_task_spec")
    _, manifest_failures = _artifact_manifest_items(context.get("artifact_manifest"))
    failures.extend(manifest_failures)
    if _flag(context, "empty_artifact", "missing_artifact"):
        failures.append("empty_or_missing_artifact")
    missing = context.get("missing_artifacts")
    if isinstance(missing, list) and missing:
        failures.append("missing_artifacts_present")
    if context.get("artifact_count") == 0:
        failures.append("artifact_count_zero")
    acceptance_status = context.get("acceptance_status")
    if isinstance(acceptance_status, str) and not _status_passed(acceptance_status):
        failures.append("acceptance_not_passed")
    return failures


def verify_execution_receipt_evidence(context: dict[str, Any]) -> list[str]:
    return _valid_execution_receipt(context.get("execution_receipt"))


def verify_permission_quota_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not any(_is_nonempty(context.get(key)) for key in ("permission_scope", "permission_check", "permissions")):
        failures.append("missing_permission_evidence")
    permission_check = context.get("permission_check")
    if isinstance(permission_check, dict):
        if "status" in permission_check and not _status_passed(permission_check.get("status")):
            failures.append("permission_check_not_passed")
        if permission_check.get("allowed") is False:
            failures.append("permission_denied")
    permissions = context.get("permissions")
    if isinstance(permissions, list):
        for item in permissions:
            if isinstance(item, dict):
                if item.get("allowed") is False:
                    failures.append("permission_denied")
                status = item.get("status")
                if isinstance(status, str) and status.strip().lower() not in _PASS_STATUSES | {"allowed", "granted"}:
                    failures.append("permission_denied")
    quota = context.get("quota")
    if isinstance(quota, dict) and quota.get("exceeded") is True:
        failures.append("quota_exceeded")
    if _flag(
        context,
        "out_of_scope",
        "out_of_scope_permission",
        "permission_denied",
        "unauthorized",
        "quota_exceeded",
    ):
        failures.append("permission_or_quota_violation")
    return failures


# ---------------------------------------------------------------------------
# surface-entry
# ---------------------------------------------------------------------------


def verify_entry_link_reachability(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty_str(context.get("entry_url")):
        failures.append("missing_entry_url")
    link_status = context.get("link_status")
    if link_status is None:
        failures.append("missing_link_status")
    elif not _link_status_reachable(link_status):
        failures.append("entry_not_reachable")
    unreachable = context.get("unreachable_links")
    if isinstance(unreachable, list) and unreachable:
        failures.append("unreachable_links_present")
    if _flag(context, "placeholder"):
        failures.append("placeholder_link")
    return failures


def _capability_ids(capability_list: Any) -> set[str]:
    ids: set[str] = set()
    if isinstance(capability_list, list):
        for item in capability_list:
            if _is_nonempty_str(item):
                ids.add(item.strip())
            elif isinstance(item, dict):
                for key in ("id", "capability_id", "ability_id", "name"):
                    if _is_nonempty_str(item.get(key)):
                        ids.add(item[key].strip())
                        break
    elif isinstance(capability_list, dict):
        for key, value in capability_list.items():
            if _is_nonempty_str(key):
                ids.add(key.strip())
    return ids


def verify_copy_consistency_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    capability_list = context.get("capability_list")
    copy_claims = context.get("copy_claims")
    if not _is_nonempty(capability_list):
        failures.append("missing_capability_list")
    if not _is_nonempty(copy_claims):
        failures.append("missing_copy_claims")
    if _flag(context, "inconsistent", "consistency_failed"):
        failures.append("copy_inconsistent")
    consistency_status = context.get("consistency_status")
    if isinstance(consistency_status, str) and not _status_passed(consistency_status):
        failures.append("copy_inconsistent")
    claimed_state = context.get("claimed_state")
    actual_state = context.get("actual_state") or context.get("state")
    if _is_nonempty_str(claimed_state) and _is_nonempty_str(actual_state) and claimed_state.strip() != actual_state.strip():
        failures.append("state_mismatch")
    ids = _capability_ids(capability_list)
    if isinstance(copy_claims, list) and ids:
        for claim in copy_claims:
            if not isinstance(claim, dict):
                continue
            claim_id = next(
                (
                    claim.get(key).strip()
                    for key in ("capability_id", "id", "ability_id", "name")
                    if _is_nonempty_str(claim.get(key))
                ),
                None,
            )
            if claim_id is None or claim_id not in ids:
                failures.append("claim_not_in_capability_list")
                break
            claim_state = claim.get("state")
            claimed = claim.get("claimed_state")
            if _is_nonempty_str(claim_state) and _is_nonempty_str(claimed) and claim_state.strip() != claimed.strip():
                failures.append("state_mismatch")
                break
    return failures


def verify_public_claims_evidence(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    claims = context.get("copy_claims")
    if not _is_nonempty(claims):
        failures.append("missing_copy_claims")
    if not _is_nonempty_str(context.get("as_of") or context.get("as_of_date")):
        failures.append("missing_as_of")
    top_refs = context.get("evidence_refs")
    if isinstance(claims, list):
        dict_claims = [claim for claim in claims if isinstance(claim, dict)]
        if dict_claims:
            for claim in dict_claims:
                if not _is_str_ref_list(claim.get("evidence_refs")):
                    failures.append("claim_missing_evidence")
                    break
        elif not _is_str_ref_list(top_refs):
            failures.append("missing_evidence_refs")
    elif not _is_str_ref_list(top_refs):
        failures.append("missing_evidence_refs")
    missing = context.get("missing_evidence") or context.get("claims_without_evidence")
    if isinstance(missing, list) and missing:
        failures.append("claims_missing_evidence")
    if _flag(context, "unverified_claim", "claims_unverified"):
        failures.append("unverified_claim")
    return failures


# ---------------------------------------------------------------------------
# finance-workbench
# ---------------------------------------------------------------------------


def verify_finance_evidence_completeness(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    checks = [
        ("ticker_or_industry", "missing_ticker_or_industry"),
        ("thesis", "missing_thesis"),
        ("data_vintage", "missing_data_vintage"),
        ("valuation_assumptions", "missing_valuation_assumptions"),
        ("risk_disclosure", "missing_risk_disclosure"),
    ]
    for field, code in checks:
        if not _is_nonempty(context.get(field)):
            failures.append(code)
    if not _is_str_ref_list(context.get("evidence_refs")):
        failures.append("missing_evidence_refs")
    return failures


def verify_finance_point_in_time_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not _is_nonempty(context.get("data_vintage")):
        failures.append("missing_data_vintage")
    if _flag(
        context,
        "future_data_used",
        "lookahead_detected",
        "revised_data_used",
        "lookahead_leakage",
    ):
        failures.append("lookahead_data_detected")
    check = context.get("point_in_time_check") or context.get("point_in_time")
    if isinstance(check, dict):
        if "status" in check and not _status_passed(check.get("status")):
            failures.append("point_in_time_check_not_passed")
        if check.get("passed") is False or check.get("lookahead") is True:
            failures.append("lookahead_data_detected")
    elif isinstance(check, bool) and check is False:
        failures.append("point_in_time_check_not_passed")
    return failures


def verify_leakage_reground_check(context: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if _forbidden_paths(context):
        failures.append("label_leakage_in_context")
    if _flag(
        context,
        "label_leakage_detected",
        "reground_failed",
        "near_duplicate",
        "label_in_context",
    ):
        failures.append("label_leakage_detected")
    status = context.get("reground_status")
    if isinstance(status, str) and not _status_passed(status):
        failures.append("reground_check_not_passed")
    if _nested_flag(context, "near_duplicate"):
        failures.append("label_leakage_detected")
    return failures


SemanticVerifier = Callable[[dict[str, Any]], list[str]]

SEMANTIC_VERIFIERS: dict[str, SemanticVerifier] = {
    "analysis-evidence-completeness": verify_analysis_evidence_completeness,
    "analysis-reproducible-calculation": verify_analysis_reproducible_calculation,
    "leakage-precheck-context": verify_leakage_precheck_context,
    "retrieval-grounding-check": verify_retrieval_grounding_check,
    "catalog-license-policy": verify_catalog_license_policy,
    "source-freshness-check": verify_source_freshness_check,
    "transaction-state-transition-check": verify_transaction_state_transition_check,
    "ledger-reconciliation-check": verify_ledger_reconciliation_check,
    "transaction-idempotency-evidence": verify_transaction_idempotency_evidence,
    "artifact-acceptance-check": verify_artifact_acceptance_check,
    "execution-receipt-evidence": verify_execution_receipt_evidence,
    "permission-quota-check": verify_permission_quota_check,
    "entry-link-reachability": verify_entry_link_reachability,
    "copy-consistency-check": verify_copy_consistency_check,
    "public-claims-evidence": verify_public_claims_evidence,
    "finance-evidence-completeness": verify_finance_evidence_completeness,
    "finance-point-in-time-check": verify_finance_point_in_time_check,
    "leakage-reground-check": verify_leakage_reground_check,
}


def is_verifier_implemented(verifier_id: str) -> bool:
    return verifier_id in SEMANTIC_VERIFIERS


def run_semantic_verifier(verifier_id: str, context: dict[str, Any]) -> dict[str, Any]:
    fn = SEMANTIC_VERIFIERS.get(verifier_id)
    if fn is None:
        return {
            "schema": SEMANTIC_VERIFIER_SCHEMA,
            "verifier_id": verifier_id,
            "status": "unimplemented",
            "reason_codes": ["verifier_not_implemented"],
        }
    reason_codes = fn(context)
    return {
        "schema": SEMANTIC_VERIFIER_SCHEMA,
        "verifier_id": verifier_id,
        "status": "passed" if not reason_codes else "failed",
        "reason_codes": reason_codes,
    }


def evaluate_semantic_verifiers(verifier_ids: list[str], context: dict[str, Any]) -> dict[str, Any]:
    results = [run_semantic_verifier(vid, context) for vid in verifier_ids]
    statuses = {result["status"] for result in results}
    if not results:
        verdict = "unknown"
    elif "failed" in statuses:
        verdict = "failed"
    elif "unimplemented" in statuses:
        verdict = "unknown"
    else:
        verdict = "passed"
    return {
        "schema": SEMANTIC_VERIFIER_SCHEMA,
        "verdict": verdict,
        "results": results,
        "failed_verifiers": [r["verifier_id"] for r in results if r["status"] == "failed"],
    }
