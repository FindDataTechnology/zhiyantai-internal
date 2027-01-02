# Ability Inventory & Catalog v0.1-draft

- schema: `facet.ability-inventory/1`
- catalog_digest: `086b9640403068ec0c624b93d0be008def688ed689f0ae2156819c7503be5d08`
- generated_at: `2027-01-02T04:44:39Z`
- source: `FindDataTechnology/platform` @ `57bdab7833`

## Summary

- manifests: **104**
- domains.json abilityCatalog entries: **73**
- catalog-only (no manifest): **0**
- known abilities (manifest ∪ catalog): **104**
- deprecated: **2**
- draft: **7**
- published_candidate: **95**

### Contract policy

- owner: manifest **76**, domain-registry fallback **28**, missing **0**
- permissions: explicit non-empty **23**, explicit empty `[]` **81**, missing **0**
- verification tiers: deterministic **27**, manual **76**, unknown **1**
- owner review: required **7** (approved **0**)

### Domains

| domain | abilities | domain owner |
|---|---:|---|
| bench | 1 | finddata/bench |
| commercial-analysis | 4 | finddata/commercial-analysis |
| commitment-market | 2 | finddata/commitment-market |
| data-ontology | 2 | finddata/data-ontology |
| ecommerce | 1 | finddata/ecommerce |
| education | 3 | finddata/education |
| erp | 2 | finddata/erp |
| facet | 18 | finddata/facet |
| fd-pages | 1 | finddata/fd-pages |
| gov-politics | 2 | finddata/gov-politics |
| investment-research | 15 | finddata/investment-research |
| law-workbench | 5 | finddata/law-workbench |
| marketing | 5 | finddata/marketing |
| model-training | 10 | finddata/model-training |
| platform | 2 | finddata/platform |
| securities-trading | 5 | finddata/securities-trading |
| serious-social | 9 | finddata/serious-social |
| serious-text | 9 | finddata/serious-text |
| video-creation | 4 | finddata/video-creation |
| wanxing | 2 | finddata/wanxing |
| yizuo-platform | 2 | finddata/yizuo-platform |

### Missing reasons

| reason | count |
|---|---:|
| owner_review_required | 7 |

## Abilities

| id | domain | version | effective owner | verification | status | missing / notes |
|---|---|---|---|---|---|---|
| bench-eval-query | bench | 1.1.0 | finddata/bench | deterministic | published_candidate | — |
| commercial-analysis-company | commercial-analysis | 1.1.1 | finddata/commercial-analysis | manual | published_candidate | — |
| commercial-analysis-pilot | commercial-analysis | 0.2.0 | finddata/commercial-analysis | manual | deprecated | deprecated |
| commercial-analysis-research | commercial-analysis | 1.1.1 | finddata/commercial-analysis | manual | published_candidate | — |
| commercial-analysis-store | commercial-analysis | 1.1.1 | finddata/commercial-analysis | manual | published_candidate | — |
| commitment-contract | commitment-market | 1.1.0 | finddata/commitment-market | deterministic | published_candidate | — |
| independent-verdict | commitment-market | 1.0.1 | finddata/commitment-market | manual | published_candidate | — |
| legal-kg-citation-trace | data-ontology | 1.0.1 | finddata/data-ontology | manual | published_candidate | — |
| ontology-entity-query | data-ontology | 1.1.0 | finddata/data-ontology | deterministic | published_candidate | — |
| ecommerce-storefront-catalog | ecommerce | 1.1.0 | finddata/ecommerce | deterministic | published_candidate | — |
| edu-catalog-watch | education | 1.0.1 | finddata/education | manual | published_candidate | — |
| learning-coach | education | 1.0.2 | finddata/education | manual | published_candidate | — |
| lesson-preparation | education | 1.1.0 | finddata/education | deterministic | published_candidate | — |
| erp-ledger-core | erp | 1.1.0 | finddata/erp | deterministic | published_candidate | — |
| warehouse-count | erp | 1.1.0 | finddata/erp | deterministic | published_candidate | — |
| browser-control | facet | 1.0.0 | finddata/facet | deterministic | draft | owner_review_required |
| connector | facet | 1.1.1 | finddata/facet | manual | draft | owner_review_required |
| facet-artifact-ledger | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-ciyuan-hub | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-connector-hub | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-gateway-operations | facet | 1.0.1 | finddata/facet | manual | published_candidate | — |
| facet-knowledge-base | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-memory-store | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-pack-acceptance | facet | 1.0.1 | finddata/facet | manual | published_candidate | — |
| facet-pack-forge | facet | 1.0.1 | finddata/facet | manual | published_candidate | — |
| facet-pack-recommend | facet | 1.0.1 | finddata/facet | manual | published_candidate | — |
| facet-rbac-console | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-registry-catalog | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-runtime-observability | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| facet-tide-sprint | facet | 1.0.0 | finddata/facet | manual | published_candidate | — |
| fleet-forging | facet | 1.1.0 | finddata/facet | deterministic | published_candidate | — |
| market-supply | facet | 1.1.1 | finddata/facet | deterministic | draft | owner_review_required |
| pack.distribute | facet | 1.5.0 | finddata/facet | deterministic | draft | owner_review_required |
| site-publishing | fd-pages | 1.1.1 | finddata/fd-pages | manual | draft | owner_review_required |
| policy-transmission-analysis | gov-politics | 1.1.0 | finddata/gov-politics | deterministic | published_candidate | — |
| source-readiness-monitoring | gov-politics | 1.0.1 | finddata/gov-politics | manual | published_candidate | — |
| artifact-building | investment-research | 1.1.1 | finddata/investment-research | manual | published_candidate | — |
| corporate-investment-advice | investment-research | 1.0.2 | finddata/investment-research | manual | published_candidate | — |
| data-source-discovery | investment-research | 1.0.0 | finddata/investment-research | manual | published_candidate | — |
| data-stewardship | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| event-and-expectation-tracking | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| industry-chain-analysis | investment-research | 1.1.0 | finddata/investment-research | deterministic | published_candidate | — |
| info-source-dashboard | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| investment-committee-workflow | investment-research | 1.0.0 | finddata/investment-research | manual | published_candidate | — |
| macro-region-analysis | investment-research | 1.0.2 | finddata/investment-research | manual | published_candidate | — |
| options-research | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| portfolio-risk-management | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| quant-strategy-and-rotation | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| report-breakdown | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| sentiment-analysis | investment-research | 1.0.1 | finddata/investment-research | manual | published_candidate | — |
| store-business-checkup | investment-research | 1.0.2 | finddata/investment-research | manual | published_candidate | — |
| batch-review | law-workbench | 1.0.2 | finddata/law-workbench | manual | published_candidate | — |
| deliverable-export | law-workbench | 1.0.2 | finddata/law-workbench | manual | published_candidate | — |
| matter-workspace | law-workbench | 1.1.0 | finddata/law-workbench | deterministic | published_candidate | — |
| review-table-provenance | law-workbench | 1.0.2 | finddata/law-workbench | manual | published_candidate | — |
| vertical-packs | law-workbench | 1.0.2 | finddata/law-workbench | manual | published_candidate | — |
| content-production-team | marketing | 1.0.0 | finddata/marketing | manual | published_candidate | — |
| content-studio-artifacts | marketing | 1.0.0 | finddata/marketing | manual | published_candidate | — |
| marketing-landing-catalog | marketing | 1.0.1 | finddata/marketing | manual | published_candidate | — |
| marketing-signal-watch | marketing | 1.1.0 | finddata/marketing | deterministic | published_candidate | — |
| website-content-team | marketing | 1.0.0 | finddata/marketing | manual | published_candidate | — |
| model-training-adapter-consumption | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-adapter-registry | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-data-export | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-eval-gate | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-eval-report | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-eval-set | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-job | model-training | 1.1.1 | finddata/model-training | manual | draft | owner_review_required |
| model-training-lineage | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-loop-api | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| model-training-package | model-training | 1.1.1 | finddata/model-training | manual | published_candidate | — |
| chat | platform | 1.1.1 | finddata/platform | deterministic | published_candidate | — |
| file-preview | platform | 1.1.1 | finddata/fd-knowledge | manual | published_candidate | — |
| paper-trading-conversation | securities-trading | 1.1.0 | finddata/securities-trading | deterministic | published_candidate | — |
| paper-trading-core | securities-trading | 1.0.1 | finddata/securities-trading | manual | published_candidate | — |
| paper-trading-market-inspection | securities-trading | 1.0.1 | finddata/securities-trading | manual | published_candidate | — |
| paper-trading-strategy | securities-trading | 1.0.1 | finddata/securities-trading | manual | published_candidate | — |
| quant-compute-core | securities-trading | 1.0.1 | finddata/securities-trading | manual | published_candidate | — |
| intro-corpus | serious-social | 1.0.2 | finddata/serious-social | deterministic | published_candidate | — |
| live-stage | serious-social | 1.0.2 | finddata/serious-social | deterministic | published_candidate | — |
| meeting | serious-social | 1.1.1 | finddata/serious-social | deterministic | draft | owner_review_required |
| meeting-presence | serious-social | 1.0.2 | finddata/serious-social | deterministic | published_candidate | — |
| meeting-stt | serious-social | 2.0.2 | finddata/serious-social | unknown | deprecated | deprecated |
| stage-present | serious-social | 1.0.2 | finddata/serious-social | deterministic | published_candidate | — |
| voice-tts | serious-social | 1.0.2 | finddata/serious-social | deterministic | published_candidate | — |
| zhiyu-bridge-guest | serious-social | 1.0.1 | finddata/serious-social | manual | published_candidate | — |
| zhiyu-coattend-room | serious-social | 1.0.1 | finddata/serious-social | manual | published_candidate | — |
| civil-litigation | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| contract-review | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| criminal-defense | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| labor-compensation | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| legal-research | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| legal-selfhelp | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| literature-evidence-search | serious-text | 1.1.0 | finddata/serious-text | deterministic | published_candidate | — |
| litigation-docs | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| policy-interpretation | serious-text | 1.1.2 | finddata/serious-text | manual | published_candidate | — |
| local-content-publishing | video-creation | 1.0.1 | finddata/video-creation | manual | published_candidate | — |
| marketing-collateral | video-creation | 1.0.1 | finddata/video-creation | manual | published_candidate | — |
| video-content-team | video-creation | 1.0.0 | finddata/video-creation | manual | published_candidate | — |
| video-production | video-creation | 1.1.0 | finddata/video-creation | deterministic | published_candidate | — |
| wanxing-control-plane | wanxing | 1.0.1 | finddata/wanxing | manual | published_candidate | — |
| wanxing-declare-run | wanxing | 1.1.0 | finddata/wanxing | deterministic | published_candidate | — |
| base-story-acceptance | yizuo-platform | 1.0.1 | finddata/yizuo-platform | manual | published_candidate | — |
| base-workspace-assembly | yizuo-platform | 1.1.0 | finddata/yizuo-platform | deterministic | published_candidate | — |

## Consumer references

- distinct referenced abilities: **8** (resolved **8**, unresolved **0**)

| ability | refs | resolved | packs (sample) |
|---|---:|---|---|
| artifact-building | 21 | yes | blueprints/cross-border-ecom-policy/manifest.json, blueprints/meta-industry-analyst/manifest.json, blueprints/meta-optimizer/manifest.json, commitment/commitment-market-owner/manifest.json, commitment/commitment-market-seeker/manifest.json, crossborder/compliance-triage-fleet/manifest.json, crossborder/crossborder-watch-roles/manifest.json, crossborder/industry-monitor-fleet/manifest.json, crossborder/logistics-watch-fleet/manifest.json, flower/flower-industry-watch-fleet/manifest.json, hotel/hotel-industry-watch-fleet/manifest.json, lex/lex-marketing-fleet/manifest.json, lex/statute-update-fleet/manifest.json, lex/zhengxin-watch-fleet/manifest.json, marketing/content-production-roles/manifest.json, marketing/official-site-content-fleet/manifest.json, marketing/video-studio-roles/manifest.json, restaurant/restaurant-industry-watch-fleet/manifest.json, shared/fleet-board-contribution/manifest.json, shared/fleet-eval-sentinel/manifest.json |
| content-studio-artifacts | 1 | yes | marketing/content-production-roles/manifest.json |
| erp-ledger-core | 17 | yes | agriculture-traceability/agriculture-traceability-roles/manifest.json, erp/erp-billing-fleet/manifest.json, erp/erp-billing-fleet-roles/manifest.json, erp/erp-credit-fleet/manifest.json, erp/erp-credit-fleet-roles/manifest.json, erp/erp-fact-intake-fleet/manifest.json, erp/erp-fact-intake-fleet-roles/manifest.json, erp/erp-invoice-fleet/manifest.json, erp/erp-invoice-fleet-roles/manifest.json, erp/erp-order-to-cash-fleet/manifest.json, erp/erp-order-to-cash-fleet-roles/manifest.json, erp/erp-payables-fleet/manifest.json, erp/erp-payables-fleet-roles/manifest.json, erp/erp-posting-fleet/manifest.json, erp/erp-posting-fleet-roles/manifest.json, erp/supply-chain-recon-roles/manifest.json, erp/supply-chain-warehousing-fleet/manifest.json |
| facet-tide-sprint | 1 | yes | tide/tide-coding-roles/manifest.json |
| fleet-forging | 3 | yes | erp/erp-team-forge/manifest.json, invest/invest-team-forge/manifest.json, shared/harness-constructor/manifest.json |
| quant-compute-core | 2 | yes | invest/invest-team-grader/manifest.json, invest/invest-team-grader-roles/manifest.json |
| video-production | 1 | yes | marketing/video-studio-roles/manifest.json |
| warehouse-count | 2 | yes | erp/supply-chain-recon-roles/manifest.json, erp/supply-chain-warehousing-fleet/manifest.json |

## Warnings

- `civil-litigation.ability.json`: duplicate id `civil-litigation` ignored; kept `civil-litigation/ability.json`
- `contract-review.ability.json`: duplicate id `contract-review` ignored; kept `contract-review/ability.json`
- `criminal-defense.ability.json`: duplicate id `criminal-defense` ignored; kept `criminal-defense/ability.json`
- `industry-chain-analysis.ability.json`: duplicate id `industry-chain-analysis` ignored; kept `industry-chain-analysis/ability.json`
- `labor-compensation.ability.json`: duplicate id `labor-compensation` ignored; kept `labor-compensation/ability.json`
- `legal-research.ability.json`: duplicate id `legal-research` ignored; kept `legal-research/ability.json`
- `legal-selfhelp.ability.json`: duplicate id `legal-selfhelp` ignored; kept `legal-selfhelp/ability.json`
- `lesson-preparation.ability.json`: duplicate id `lesson-preparation` ignored; kept `lesson-preparation/ability.json`
- `litigation-docs.ability.json`: duplicate id `litigation-docs` ignored; kept `litigation-docs/ability.json`
- `matter-workspace.ability.json`: duplicate id `matter-workspace` ignored; kept `matter-workspace/ability.json`
- `policy-interpretation.ability.json`: duplicate id `policy-interpretation` ignored; kept `policy-interpretation/ability.json`

