# Ability Catalog-Only Reconciliation

- schema: `facet.ability-catalog-reconciliation/1`
- generated_at: `2027-01-02T04:23:21Z`
- api_base: `https://facet.finddatatech.cloud`
- live_probe_performed: `True`

## Summary

- catalog-only entries: **40**
- consumer referenced: **2**
- live registered: **25**
- `catalog_only_with_pack_no_manifest`: **5**
- `consumer_referenced_missing_manifest`: **2**
- `live_published_missing_manifest`: **25**
- `stale_or_candidate_entry`: **8**

## Entries

| id | pack | skills | consumer ref | live HTTP | classification | suggested action |
|---|---|---:|---|---:|---|---|
| content-production-team | cgLRGMCCVtxhUh0Xyp1hMg | 10 | no | 404 | `catalog_only_with_pack_no_manifest` | confirm the pack binding and backfill an owner-reviewed manifest if the ability is real |
| data-source-discovery | jjTwg8Tzl3zs9qwMDaezdA | 3 | no | 404 | `catalog_only_with_pack_no_manifest` | confirm the pack binding and backfill an owner-reviewed manifest if the ability is real |
| investment-committee-workflow | YMSt-hRNiNWXrlLYC8PSiA | 3 | no | 404 | `catalog_only_with_pack_no_manifest` | confirm the pack binding and backfill an owner-reviewed manifest if the ability is real |
| video-content-team | C6OQ8iJdICGH9dC9uBv0EQ | 6 | no | 404 | `catalog_only_with_pack_no_manifest` | confirm the pack binding and backfill an owner-reviewed manifest if the ability is real |
| website-content-team | LjTJZWqSr2AOX7WEFTVlpg | 6 | no | 404 | `catalog_only_with_pack_no_manifest` | confirm the pack binding and backfill an owner-reviewed manifest if the ability is real |
| content-studio-artifacts | vG9ZfKRpcpm7cPAg9wxZhw | 13 | yes | 404 | `consumer_referenced_missing_manifest` | owner supplies ability/1 manifest or consumer removes the abilityRef; do not fabricate a shell |
| facet-tide-sprint | — | 0 | yes | 404 | `consumer_referenced_missing_manifest` | owner supplies ability/1 manifest or consumer removes the abilityRef; do not fabricate a shell |
| base-story-acceptance | L7xkQ1zHY5XnMHdtw9Dcgg | 2 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| data-stewardship | 50Tp176hW0HYTTWXZbarKA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| edu-catalog-watch | FOiQib_-akGSs2Z7A6ptSQ | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| event-and-expectation-tracking | _FN7pti9TH5JMg3YnQut0w | 12 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| facet-gateway-operations | 0RdQE184anPUaMhIvFwndA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| facet-pack-acceptance | 0RdQE184anPUaMhIvFwndA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| facet-pack-forge | 0RdQE184anPUaMhIvFwndA | 3 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| facet-pack-recommend | 0RdQE184anPUaMhIvFwndA | 3 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| independent-verdict | lQMUm4COSGNONDeAnOZ3ig | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| info-source-dashboard | 50Tp176hW0HYTTWXZbarKA | 15 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| legal-kg-citation-trace | 8b7pwPfqEjyXk4VkzZAvfQ | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| local-content-publishing | Zlq2Nry7UxydjLuML14SYQ | 4 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| marketing-collateral | Zlq2Nry7UxydjLuML14SYQ | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| marketing-landing-catalog | eAsx-RYwIdUGWG2Pufz0dA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| options-research | _FN7pti9TH5JMg3YnQut0w | 2 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| paper-trading-market-inspection | DydB2cal-M9l91IMJYHshA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| paper-trading-strategy | DydB2cal-M9l91IMJYHshA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| portfolio-risk-management | aMdkHzCbsc3fPsYiqMDUOA | 4 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| quant-strategy-and-rotation | _FN7pti9TH5JMg3YnQut0w | 12 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| report-breakdown | egaYyOaZVTf0FWlLvaGAQA | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| sentiment-analysis | aMdkHzCbsc3fPsYiqMDUOA | 3 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| source-readiness-monitoring | 1HbpcL4LaB-csKpUQgN2Ew | 2 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| wanxing-control-plane | z63scmeO7gW0JqkCDaxh8A | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| zhiyu-bridge-guest | UMS1dhAD6eeFe4HEkZf9kQ | 2 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| zhiyu-coattend-room | UMS1dhAD6eeFe4HEkZf9kQ | 1 | no | 200 | `live_published_missing_manifest` | backfill ability/1 manifest from live registry/source; until then mark coverage_gap |
| facet-artifact-ledger | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-ciyuan-hub | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-connector-hub | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-knowledge-base | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-memory-store | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-rbac-console | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-registry-catalog | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |
| facet-runtime-observability | — | 0 | no | 404 | `stale_or_candidate_entry` | after owner confirmation mark as candidate/stale or remove from domains.json catalog |

