# Ability Inventory & Catalog v0.1-draft

- schema: `facet.ability-inventory/1`
- catalog_digest: `1c24abf7f4a6089327996f2854d6b73a98fa052c8c7c8ce8478c3a0984c49e5b`
- generated_at: `2027-01-02T02:07:07Z`
- source: `FindDataTechnology/platform` @ `ca1ba7785201a021585eafe0aa6a01f5773ffd5e`

## Summary

- total: **53**
- deprecated: **2**
- draft: **50**
- published_candidate: **1**

### Domains

| domain | abilities |
|---|---:|
| bench | 1 |
| commercial-analysis | 4 |
| commitment-market | 1 |
| data-ontology | 1 |
| ecommerce | 1 |
| education | 1 |
| erp | 2 |
| facet | 5 |
| fd-pages | 1 |
| gov-politics | 1 |
| investment-research | 1 |
| law-workbench | 1 |
| marketing | 1 |
| model-training | 10 |
| platform | 2 |
| securities-trading | 1 |
| serious-social | 7 |
| serious-text | 9 |
| video-creation | 1 |
| wanxing | 1 |
| yizuo-platform | 1 |

### Missing reasons

| reason | count |
|---|---:|
| missing_input_contract | 1 |
| missing_output_contract | 1 |
| missing_owner | 27 |
| missing_permissions | 29 |
| missing_verifier | 19 |

## Abilities

| id | domain | version | status | missing / notes |
|---|---|---|---|---|
| bench-eval-query | bench | 1.1.0 | draft | missing_owner |
| commercial-analysis-company | commercial-analysis | 1.1.0 | published_candidate | — |
| commercial-analysis-pilot | commercial-analysis | 0.2.0 | deprecated | deprecated |
| commercial-analysis-research | commercial-analysis | 1.1.0 | draft | missing_permissions |
| commercial-analysis-store | commercial-analysis | 1.1.0 | draft | missing_permissions |
| commitment-contract | commitment-market | 1.1.0 | draft | missing_owner |
| ontology-entity-query | data-ontology | 1.1.0 | draft | missing_owner |
| ecommerce-storefront-catalog | ecommerce | 1.1.0 | draft | missing_owner |
| lesson-preparation | education | 1.1.0 | draft | missing_owner |
| erp-ledger-core | erp | 1.1.0 | draft | missing_owner |
| warehouse-count | erp | 1.1.0 | draft | missing_owner |
| browser-control | facet | 1.0.0 | draft | missing_owner |
| connector | facet | 1.1.0 | draft | missing_permissions |
| fleet-forging | facet | 1.1.0 | draft | missing_owner |
| market-supply | facet | 1.1.0 | draft | missing_owner |
| pack.distribute | facet | 1.5.0 | draft | missing_permissions, missing_owner |
| site-publishing | fd-pages | 1.1.0 | draft | missing_verifier, missing_permissions |
| policy-transmission-analysis | gov-politics | 1.1.0 | draft | missing_owner |
| industry-chain-analysis | investment-research | 1.1.0 | draft | missing_owner |
| matter-workspace | law-workbench | 1.1.0 | draft | missing_owner |
| marketing-signal-watch | marketing | 1.1.0 | draft | missing_owner |
| model-training-adapter-consumption | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-adapter-registry | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-data-export | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-eval-gate | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-eval-report | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-eval-set | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-job | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-lineage | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-loop-api | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| model-training-package | model-training | 1.1.0 | draft | missing_verifier, missing_permissions |
| chat | platform | 1.1.1 | draft | missing_owner |
| file-preview | platform | 1.1.0 | draft | missing_permissions |
| paper-trading-conversation | securities-trading | 1.1.0 | draft | missing_owner |
| intro-corpus | serious-social | 1.0.0 | draft | missing_permissions, missing_owner |
| live-stage | serious-social | 1.0.0 | draft | missing_input_contract, missing_output_contract, missing_permissions, missing_owner |
| meeting | serious-social | 1.1.1 | draft | missing_owner |
| meeting-presence | serious-social | 1.0.0 | draft | missing_permissions, missing_owner |
| meeting-stt | serious-social | 2.0.0 | deprecated | deprecated |
| stage-present | serious-social | 1.0.0 | draft | missing_permissions, missing_owner |
| voice-tts | serious-social | 1.0.0 | draft | missing_permissions, missing_owner |
| civil-litigation | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| contract-review | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| criminal-defense | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| labor-compensation | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| legal-research | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| legal-selfhelp | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| literature-evidence-search | serious-text | 1.1.0 | draft | missing_owner |
| litigation-docs | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| policy-interpretation | serious-text | 1.1.0 | draft | missing_verifier, missing_permissions |
| video-production | video-creation | 1.1.0 | draft | missing_owner |
| wanxing-declare-run | wanxing | 1.1.0 | draft | missing_owner |
| base-workspace-assembly | yizuo-platform | 1.1.0 | draft | missing_owner |

## Consumer references

- distinct referenced abilities: **8** (resolved **4**, unresolved **4**)
- unresolved IDs: `artifact-building`, `content-studio-artifacts`, `facet-tide-sprint`, `quant-compute-core`

| ability | refs | resolved | packs (sample) |
|---|---:|---|---|
| artifact-building | 21 | NO | blueprints/cross-border-ecom-policy/manifest.json, blueprints/meta-industry-analyst/manifest.json, blueprints/meta-optimizer/manifest.json, commitment/commitment-market-owner/manifest.json, commitment/commitment-market-seeker/manifest.json, crossborder/compliance-triage-fleet/manifest.json, crossborder/crossborder-watch-roles/manifest.json, crossborder/industry-monitor-fleet/manifest.json, crossborder/logistics-watch-fleet/manifest.json, flower/flower-industry-watch-fleet/manifest.json, hotel/hotel-industry-watch-fleet/manifest.json, lex/lex-marketing-fleet/manifest.json, lex/statute-update-fleet/manifest.json, lex/zhengxin-watch-fleet/manifest.json, marketing/content-production-roles/manifest.json, marketing/official-site-content-fleet/manifest.json, marketing/video-studio-roles/manifest.json, restaurant/restaurant-industry-watch-fleet/manifest.json, shared/fleet-board-contribution/manifest.json, shared/fleet-eval-sentinel/manifest.json |
| content-studio-artifacts | 1 | NO | marketing/content-production-roles/manifest.json |
| erp-ledger-core | 17 | yes | agriculture-traceability/agriculture-traceability-roles/manifest.json, erp/erp-billing-fleet/manifest.json, erp/erp-billing-fleet-roles/manifest.json, erp/erp-credit-fleet/manifest.json, erp/erp-credit-fleet-roles/manifest.json, erp/erp-fact-intake-fleet/manifest.json, erp/erp-fact-intake-fleet-roles/manifest.json, erp/erp-invoice-fleet/manifest.json, erp/erp-invoice-fleet-roles/manifest.json, erp/erp-order-to-cash-fleet/manifest.json, erp/erp-order-to-cash-fleet-roles/manifest.json, erp/erp-payables-fleet/manifest.json, erp/erp-payables-fleet-roles/manifest.json, erp/erp-posting-fleet/manifest.json, erp/erp-posting-fleet-roles/manifest.json, erp/supply-chain-recon-roles/manifest.json, erp/supply-chain-warehousing-fleet/manifest.json |
| facet-tide-sprint | 1 | NO | tide/tide-coding-roles/manifest.json |
| fleet-forging | 3 | yes | erp/erp-team-forge/manifest.json, invest/invest-team-forge/manifest.json, shared/harness-constructor/manifest.json |
| quant-compute-core | 2 | NO | invest/invest-team-grader/manifest.json, invest/invest-team-grader-roles/manifest.json |
| video-production | 1 | yes | marketing/video-studio-roles/manifest.json |
| warehouse-count | 2 | yes | erp/supply-chain-recon-roles/manifest.json, erp/supply-chain-warehousing-fleet/manifest.json |

