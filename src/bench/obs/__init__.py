"""Unified bench observation kernel (zhiyantai-owned).

P1 runtime: contract validation, append-only fact/snapshot storage, Tide first
domain collection, and read-side query helpers. See
``docs/bench-observation-contract.md`` for the frozen P0 contract.
"""

__all__ = [
    "contracts",
    "store",
    "catalog",
    "collectors",
    "evaluators",
    "query",
    "decision_model",
]