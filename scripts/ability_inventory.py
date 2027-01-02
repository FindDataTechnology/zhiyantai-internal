#!/usr/bin/env python3
"""CLI wrapper for the ability inventory builder.

Example:
  python scripts/ability_inventory.py \
      --src /path/to/platform/abilities \
      --out-json reports/2027-01-02-ability-inventory.json \
      --out-md reports/2027-01-02-ability-inventory.md \
      --catalog-version v0.1-draft \
      --source-repo FindDataTechnology/platform \
      --source-commit ca1ba7785201a021585eafe0aa6a01f5773ffd5e
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.ability_inventory import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
