# Ability Inventory & Catalog v0.1-draft

- schema: `facet.ability-inventory/1`
- catalog_digest: `9da0461ee1505bb4183db298639edfd98dbd01268e19b1168ed1eacd2f922ea9`
- generated_at: `2027-01-02T04:30:00Z`
- source: `FindDataTechnology/platform` @ `9b46db9f6a`

## Summary

- manifests: **64**
- domains.json abilityCatalog entries: **73**
- catalog-only (no manifest): **40**
- known abilities (manifest ∪ catalog): **104**
- deprecated: **2**
- draft: **27**
- published_candidate: **35**

### Contract policy

- owner: manifest **36**, domain-registry fallback **28**, missing **0**
- permissions: explicit non-empty **23**, explicit empty `[]` **41**, missing **0**
- verification tiers: deterministic **27**, manual **16**, unknown **21**
- owner review: required **7** (approved **0**)

### Domains

| domain | abilities | domain owner |
|---|---:|---|
| bench | 1 | finddata/bench |
| commercial-analysis | 4 | finddata/commercial-analysis |
| commitment-market | 1 | finddata/commitment-market |
| data-ontology | 1 | finddata/data-ontology |
| ecommerce | 1 | finddata/ecommerce |
| education | 2 | finddata/education |
| erp | 2 | finddata/erp |
| facet | 5 | finddata/facet |
| fd-pages | 1 | finddata/fd-pages |
| gov-politics | 1 | finddata/gov-politics |
| investment-research | 5 | finddata/investment-research |
| law-workbench | 5 | finddata/law-workbench |
| marketing | 1 | finddata/marketing |
| model-training | 10 | finddata/model-training |
| platform | 2 | finddata/platform |
| securities-trading | 3 | finddata/securities-trading |
| serious-social | 7 | finddata/serious-social |
| serious-text | 9 | finddata/serious-text |
| video-creation | 1 | finddata/video-creation |
| wanxing | 1 | finddata/wanxing |
| yizuo-platform | 1 | finddata/yizuo-platform |

### Missing reasons

| reason | count |
|---|---:|
| missing_input_contract | 1 |
| missing_output_contract | 1 |
| missing_verifier | 20 |
| owner_review_required | 7 |

## Abilities

| id | domain | version | effective owner | verification | status | missing / notes |
|---|---|---|---|---|---|---|
| bench-eval-query | bench | 1.1.0 | finddata/bench | deterministic | published_candidate | — |
| commercial-analysis-company | commercial-analysis | 1.1.0 | finddata/commercial-analysis | manual | published_candidate | — |
| commercial-analysis-pilot | commercial-analysis | 0.2.0 | finddata/commercial-analysis | manual | deprecated | deprecated |
| commercial-analysis-research | commercial-analysis | 1.1.0 | finddata/commercial-analysis | manual | published_candidate | — |
| commercial-analysis-store | commercial-analysis | 1.1.0 | finddata/commercial-analysis | manual | published_candidate | — |
| commitment-contract | commitment-market | 1.1.0 | finddata/commitment-market | deterministic | published_candidate | — |
| ontology-entity-query | data-ontology | 1.1.0 | finddata/data-ontology | deterministic | published_candidate | — |
| ecommerce-storefront-catalog | ecommerce | 1.1.0 | finddata/ecommerce | deterministic | published_candidate | — |
| learning-coach | education | 1.0.1 | finddata/education | unknown | draft | missing_verifier |
| lesson-preparation | education | 1.1.0 | finddata/education | deterministic | published_candidate | — |
| erp-ledger-core | erp | 1.1.0 | finddata/erp | deterministic | published_candidate | — |
| warehouse-count | erp | 1.1.0 | finddata/erp | deterministic | published_candidate | — |
| browser-control | facet | 1.0.0 | finddata/facet | deterministic | draft | owner_review_required |
| connector | facet | 1.1.0 | finddata/facet | manual | draft | owner_review_required |
| fleet-forging | facet | 1.1.0 | finddata/facet | deterministic | published_candidate | — |
| market-supply | facet | 1.1.1 | finddata/facet | deterministic | draft | owner_review_required |
| pack.distribute | facet | 1.5.0 | finddata/facet | deterministic | draft | owner_review_required |
| site-publishing | fd-pages | 1.1.0 | finddata/fd-pages | unknown | draft | missing_verifier, owner_review_required |
| policy-transmission-analysis | gov-politics | 1.1.0 | finddata/gov-politics | deterministic | published_candidate | — |
| artifact-building | investment-research | 1.1.0 | finddata/investment-research | unknown | draft | missing_verifier |
| corporate-investment-advice | investment-research | 1.0.1 | finddata/investment-research | unknown | draft | missing_verifier |
| industry-chain-analysis | investment-research | 1.1.0 | finddata/investment-research | deterministic | published_candidate | — |
| macro-region-analysis | investment-research | 1.0.1 | finddata/investment-research | unknown | draft | missing_verifier |
| store-business-checkup | investment-research | 1.0.1 | finddata/investment-research | unknown | draft | missing_verifier |
| batch-review | law-workbench | 1.0.1 | finddata/law-workbench | unknown | draft | missing_verifier |
| deliverable-export | law-workbench | 1.0.1 | finddata/law-workbench | unknown | draft | missing_verifier |
| matter-workspace | law-workbench | 1.1.0 | finddata/law-workbench | deterministic | published_candidate | — |
| review-table-provenance | law-workbench | 1.0.1 | finddata/law-workbench | unknown | draft | missing_verifier |
| vertical-packs | law-workbench | 1.0.1 | finddata/law-workbench | unknown | draft | missing_verifier |
| marketing-signal-watch | marketing | 1.1.0 | finddata/marketing | deterministic | published_candidate | — |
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
| file-preview | platform | 1.1.0 | finddata/fd-knowledge | manual | published_candidate | — |
| paper-trading-conversation | securities-trading | 1.1.0 | finddata/securities-trading | deterministic | published_candidate | — |
| paper-trading-core | securities-trading | 1.0.0 | finddata/securities-trading | unknown | draft | missing_verifier |
| quant-compute-core | securities-trading | 1.0.0 | finddata/securities-trading | unknown | draft | missing_verifier |
| intro-corpus | serious-social | 1.0.1 | finddata/serious-social | deterministic | published_candidate | — |
| live-stage | serious-social | 1.0.1 | finddata/serious-social | deterministic | draft | missing_input_contract, missing_output_contract |
| meeting | serious-social | 1.1.1 | finddata/serious-social | deterministic | draft | owner_review_required |
| meeting-presence | serious-social | 1.0.1 | finddata/serious-social | deterministic | published_candidate | — |
| meeting-stt | serious-social | 2.0.1 | finddata/serious-social | unknown | deprecated | deprecated |
| stage-present | serious-social | 1.0.1 | finddata/serious-social | deterministic | published_candidate | — |
| voice-tts | serious-social | 1.0.1 | finddata/serious-social | deterministic | published_candidate | — |
| civil-litigation | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| contract-review | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| criminal-defense | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| labor-compensation | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| legal-research | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| legal-selfhelp | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| literature-evidence-search | serious-text | 1.1.0 | finddata/serious-text | deterministic | published_candidate | — |
| litigation-docs | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| policy-interpretation | serious-text | 1.1.1 | finddata/serious-text | unknown | draft | missing_verifier |
| video-production | video-creation | 1.1.0 | finddata/video-creation | deterministic | published_candidate | — |
| wanxing-declare-run | wanxing | 1.1.0 | finddata/wanxing | deterministic | published_candidate | — |
| base-workspace-assembly | yizuo-platform | 1.1.0 | finddata/yizuo-platform | deterministic | published_candidate | — |

## Catalog-only ability entries (no ability/1 manifest)

| id | label | pack_id | skills |
|---|---|---|---:|
| base-story-acceptance | 故事验收与蓝图共创 | L7xkQ1zHY5XnMHdtw9Dcgg | 2 |
| content-production-team | 内容制作与出片 | cgLRGMCCVtxhUh0Xyp1hMg | 10 |
| content-studio-artifacts | 内容创作与视觉产物 | vG9ZfKRpcpm7cPAg9wxZhw | 13 |
| data-source-discovery | 数据源发现与自助采集 | jjTwg8Tzl3zs9qwMDaezdA | 3 |
| data-stewardship | 数据治理与修正 | 50Tp176hW0HYTTWXZbarKA | 1 |
| edu-catalog-watch | 许可目录盯梢 | FOiQib_-akGSs2Z7A6ptSQ | 1 |
| event-and-expectation-tracking | 事件与预期差跟踪 | _FN7pti9TH5JMg3YnQut0w | 12 |
| facet-artifact-ledger | 产出物台账 | — | 0 |
| facet-ciyuan-hub | 词元通道 | — | 0 |
| facet-connector-hub | 连接器中枢 | — | 0 |
| facet-gateway-operations | FACET 网关目录运维 | 0RdQE184anPUaMhIvFwndA | 1 |
| facet-knowledge-base | 知识库 | — | 0 |
| facet-memory-store | 永忆记忆 | — | 0 |
| facet-pack-acceptance | 功能集发布后验收 | 0RdQE184anPUaMhIvFwndA | 1 |
| facet-pack-forge | 功能集铸造与合规改编 | 0RdQE184anPUaMhIvFwndA | 3 |
| facet-pack-recommend | 功能集推荐与概念解释 | 0RdQE184anPUaMhIvFwndA | 3 |
| facet-rbac-console | 权限与决策 | — | 0 |
| facet-registry-catalog | 注册目录 | — | 0 |
| facet-runtime-observability | 运行时观测 | — | 0 |
| facet-tide-sprint | 潮汐冲刺 | — | 0 |
| independent-verdict | 独立裁决 | lQMUm4COSGNONDeAnOZ3ig | 1 |
| info-source-dashboard | 信息源与数据看板 | 50Tp176hW0HYTTWXZbarKA | 15 |
| investment-committee-workflow | 投研晨会与决策记录 | YMSt-hRNiNWXrlLYC8PSiA | 3 |
| legal-kg-citation-trace | 法律 KG 引证追溯 | 8b7pwPfqEjyXk4VkzZAvfQ | 1 |
| local-content-publishing | 本地内容发布 | Zlq2Nry7UxydjLuML14SYQ | 4 |
| marketing-collateral | 宣传物料制作 | Zlq2Nry7UxydjLuML14SYQ | 1 |
| marketing-landing-catalog | 落地页与实体目录 | eAsx-RYwIdUGWG2Pufz0dA | 1 |
| options-research | 期权研究与定价 | _FN7pti9TH5JMg3YnQut0w | 2 |
| paper-trading-market-inspection | 行情覆盖检查 | DydB2cal-M9l91IMJYHshA | 1 |
| paper-trading-strategy | 策略与回测 | DydB2cal-M9l91IMJYHshA | 1 |
| portfolio-risk-management | 组合风险与再平衡 | aMdkHzCbsc3fPsYiqMDUOA | 4 |
| quant-strategy-and-rotation | 策略、因子与轮动 | _FN7pti9TH5JMg3YnQut0w | 12 |
| report-breakdown | 研报与公告拆解 | egaYyOaZVTf0FWlLvaGAQA | 1 |
| sentiment-analysis | 公告舆情审读与跟踪 | aMdkHzCbsc3fPsYiqMDUOA | 3 |
| source-readiness-monitoring | 政务源水位与异常监测 | 1HbpcL4LaB-csKpUQgN2Ew | 2 |
| video-content-team | 视频内容团队制作与审核 | C6OQ8iJdICGH9dC9uBv0EQ | 6 |
| wanxing-control-plane | 线上运行控制平面 | z63scmeO7gW0JqkCDaxh8A | 1 |
| website-content-team | 官网内容生产与口径 | LjTJZWqSr2AOX7WEFTVlpg | 6 |
| zhiyu-bridge-guest | IM 桥与访客席位 | UMS1dhAD6eeFe4HEkZf9kQ | 2 |
| zhiyu-coattend-room | 同场分身会议室 | UMS1dhAD6eeFe4HEkZf9kQ | 1 |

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

