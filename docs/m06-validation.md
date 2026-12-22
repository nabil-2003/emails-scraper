# M06 Historical Validation Report

Validation date: 2026-12-22. Service: `deduplication` on port `3006` (Docker Compose), algorithm version `m06-v1`, batch size `500`.

## Scope and method

The validation reused the already-persisted M04 observations in `maps_worker.businesses` and their M03/M05 provenance. No new Google Maps searches were launched, no M05 sessions were resumed, and no M04/M05 rows were modified or deleted. Amsterdam and Istanbul M05 sessions remained `paused`; Marrakech remained `converged`.

The historical data is from four cities/plans:

- Amsterdam, Netherlands — Gardening — 3,707 observations, 1,398 unique Place IDs.
- Istanbul, Turkey — Plumbing — 1,799 observations, 903 unique Place IDs.
- Marrakech, Morocco — Dentists — 1,527 observations, 442 unique Place IDs.
- Casablanca, Morocco — Dentists — 120 observations, 120 unique Place IDs (stored in M04; no M05 coverage session).

Two characteristics of this historical dataset matter when reading the results:

1. Every historical M04 row has a Google Maps Place ID in the reliable `0x<hex>:0x<hex>` format. As a result, exact Place ID matching dominates, and all ambiguous candidates carry a conflicting-Place-ID reason.
2. The historical M04 rows have no address values (`address` is null and raw details contain only `cardText`). Address-based strong rules (R2/R3) and fuzzy address/name rules are therefore exercised by the PostgreSQL/service integration tests, not by this historical run.

The authoritative backfill job was `28df70c2-226b-4220-bd8e-024dba3ae617` (mode `backfill`, idempotency key `m06-historical-backfill-v1`).

## Overall measured results

| Metric | Measured value |
| --- | --- |
| Raw M04 observations processed | 7,153 |
| Unique reliable Place IDs | 2,863 |
| Canonical businesses (`status = active`) | 2,863 |
| Exact duplicate observations collapsed by Place ID | 4,290 |
| Cross-identifier automatic merges | 0 |
| Active merge decisions | 0 |
| Ambiguous candidate pairs | 780 |
| Distinct candidate pairs | 0 |
| Unique normalized website URLs | 1,484 |
| Unique registered domains | 1,294 |
| Website-to-business links | 1,531 |
| Websites linked to more than one business | 35 (maximum 5 businesses on one website) |
| Social-profile URLs | 71 |
| Websites pending extraction (for M07+) | 1,484 |
| Anomalies | 134 |
| Ingestion errors | 0 |
| Batches | 15 |
| Backfill duration | 42,304 ms |
| Backfill throughput | ~169.1 rows/s |

Job outcome counters: `created = 2,541`, `exact_place_id_match = 4,290`, `ambiguous_match = 322`, `cross_identifier_merge = 0`. The 322 `ambiguous_match` observations produced 780 stored ambiguous business pairs (one observation can be near several distinct businesses).

## Per-city results

| City | Country | Raw observations | Unique Place IDs | Exact duplicate observations | Source executions | Canonical businesses | With website | With phone | Unique normalized URLs | M05 raw websites | Linked domains | Businesses with >1 observation |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Amsterdam | NL | 3,707 | 1,398 | 2,309 | 34 | 1,398 | 924 | 777 | 891 | 893 | 774 | 675 |
| Istanbul | TR | 1,799 | 903 | 896 | 26 | 903 | 374 | 855 | 365 | 366 | 343 | 268 |
| Marrakech | MA | 1,527 | 442 | 1,085 | 13 | 442 | 142 | 400 | 138 | 140 | 109 | 256 |
| Casablanca | MA | 120 | 120 | 0 | 1 | 120 | 91 | 119 | 90 | n/a | 82 | 0 |
| **Total** | | **7,153** | **2,863** | **4,290** | **74** | **2,863** | **1,531** | **2,151** | **1,484** | **1,399** | **1,294 unique overall** | **1,199** |

Notes:

- Per-city linked-domain counts sum above the overall unique domain count because some chains share domains across cities; 1,294 is the deduplicated registry count.
- M06 unique normalized URLs are slightly lower than M05 raw website counts because M06 canonicalizes scheme, `www.`, trailing slash, and tracking parameters. Examples of raw variants collapsed by M06:
  - `http://amsterdam.nl/` and `http://www.amsterdam.nl/` → `https://amsterdam.nl`
  - `http://eatwelldogood.nl/` and `https://eatwelldogood.nl/` → `https://eatwelldogood.nl`
  - `http://www.heemtuinsloterpark.nl/` and `http://heemtuinsloterpark.nl/` → `https://heemtuinsloterpark.nl`
  - Two Facebook-click-ID variants of `https://letterexchange.org/members/portfolios/sacha-de-leeuw?fbclid=...` → `https://letterexchange.org/members/portfolios/sacha-de-leeuw`
  - `http://akdemtesisat.com/` and `https://www.akdemtesisat.com/` → `https://akdemtesisat.com`
- M04 unique Place IDs exceed the M05 coverage identity counts for Amsterdam (1,398 vs 1,396) and Istanbul (903 vs 897) because the paused M05 sessions did not include every M04 observation; M06 intentionally processed all historical M04 observations. Marrakech matches at 442.

## Representative real merges (exact Place ID)

- **Hoftuin** — Place ID `0x47c609eb9efe6aed:0xc17668dad755435`, Amsterdam, 21 observations across 21 executions. Canonical business retains phone `+31203702723` and website `https://eatwelldogood.nl`; some observations had missing phone/website and one raw website value was `https://eatwelldogood.nl/`. All 21 source observations and their raw values remain stored.
- **De Tuinen Van** — Place ID `0x47c5e24b6781665d:0xdd56a8a3cb65639e`, Amsterdam, 26 observations across 26 executions. Canonical phone `+31208202904`, website `https://detuinenvan.nl` normalized from raw `http://detuinenvan.nl/`; observations with missing phone/website are preserved as missing and did not overwrite populated canonical values.
- **The Miracle Garden** — Place ID `0x47c5e26e603f07b3:0xe27d617dc520d1bd`, Amsterdam, 29 observations across 29 executions, website `https://themiraclegarden.nl`.

Because every historical row carried a reliable Place ID, all 4,290 duplicate observations merged through R1 (same reliable Place ID). No separate canonical businesses were merged cross-identifier in this historical run; cross-identifier R2/R3/F1/F2 merges, conflict blocking, transitive conflict guards, and revert are validated by the integration suite.

## Intentionally distinct businesses in real data

These cases were kept as separate canonical businesses, showing that shared phones, shared websites, similar names, and same names do not auto-merge:

- **Shared phone across parks**: `+31206241111` is shared by 5 distinct Amsterdam businesses (Gijsbrecht Aemstelpark, Park de Oeverlanden, Siegerpark, Stadspark Osdorp, Wertheimpark), each with a different reliable Place ID. All 5 remain separate and appear as ambiguous candidates.
- **Shared corporate website across branches**: `https://amsterdamsebos.nl` maps to 5 distinct Amsterdam businesses (Amsterdam Forest, De grote speelweide Information board, Het Amsterdamse Bos, Land van Bosse, Schinkelbos). The website registry has one normalized URL linked to all 5 businesses; branch-specific URLs such as `https://amsterdamsebos.nl/bloesempark` remain separate website records. Overall, 35 websites link to multiple distinct businesses (maximum 5).
- **Shared phone across dental practices**: `+212524371315` is shared by 3 distinct Marrakech dental businesses (Athmani Ali (Dentiste), Clinique Dentaire Annakhil, Dr ALI ATHMANI Chirurgien Dentiste Centre Dentaire Ennakhil). They remain distinct.
- **Same normalized name at different Place IDs/locations**: 7 Istanbul locations named `WC`, 5 Amsterdam `Action` stores, 4 `HEMA` stores, 4 `Leen Bakker` stores, and 4 `Suvera Tesisat` Istanbul businesses remain distinct.
- **Legal-suffix and spelling variants sharing a phone**: `De Verticale Tuinman B.V.`, `De Verticale Tuinman BV`, and `De Verticale Tuinman Shop` share `+31202157372` and remain distinct because their reliable Place IDs conflict.

No historical addresses were available, so real-data address-conflict examples are absent; they are covered in the test suite.

## Ambiguous candidates

All 780 stored candidate pairs have outcome `ambiguous` and are kept as separate canonical businesses. Reason breakdown (top reasons):

| Reason | Pairs |
| --- | ---: |
| `conflicting_place_id+shared_website+conflicting_location` | 231 |
| `conflicting_place_id+shared_website+conflicting_location+conflicting_phone` | 179 |
| `conflicting_place_id+similar_name+conflicting_location+conflicting_phone` | 131 |
| `conflicting_place_id+similar_name+conflicting_location` | 66 |
| `conflicting_place_id+shared_phone+conflicting_location` | 30 |
| `conflicting_place_id+shared_phone` | 28 |
| `conflicting_place_id+shared_website+similar_name+conflicting_location+conflicting_phone` | 25 |
| `conflicting_place_id+shared_phone+shared_website+conflicting_location` | 23 |
| Other `conflicting_place_id` combinations | 67 |

No automatic fuzzy merges occurred (`active_merges = 0`, `merges = 0`).

## Anomalies

| Code | Count | Notes |
| --- | ---: | --- |
| `INVALID_PHONE` | 26 | Amsterdam 1, Marrakech 25. Mostly malformed/multi-number raw strings such as `40000 + 05 24 43 80 18`, `2 + 05 24 35 80 80`, `+483 + 06 70 57 66 01`, `+228 + 07 01 76 84 56`. Raw values are preserved; invalid phones are excluded from matching. |
| `UNRELIABLE_COORDINATES` | 108 | Amsterdam 76, Istanbul 19, Marrakech 13. All were outside the M05 coverage city boundary, e.g. Tuinmanierenshop `(51.5642759, 4.875805)`, Keukenhof `(52.2697087, 4.5469336)`, A66 Tuinen `(52.2550792, 5.0239952)`. Coordinates are preserved; unreliable values do not contribute to proximity or location-conflict evidence. |
| `INVALID_WEBSITE`, `MISSING_BUSINESS_NAME`, `MISSING_COUNTRY`, `INGESTION_ERROR` | 0 | None observed in the historical data. |

Total anomalies: 134. Ingestion errors: 0.

## Idempotency, replay, and restart

- **Same idempotency key**: re-posting `m06-historical-backfill-v1` returned the existing job (`created = false`, status `completed`) and did not enqueue duplicate work.
- **Incremental ingestion after backfill**: job `08b60bf0-6897-4b95-a59d-c4b8fc9f4e5a` processed 0 rows (`skipped = 0`) in 19 ms, because all 7,153 M04 rows already had persisted source observations.
- **Full backfill replay**: job `860757b7-048c-4228-9fb8-9f96c09a2a92` scanned 7,153 rows, skipped all 7,153 already-ingested observations, and completed in 6,363 ms (~1,124 rows/s). Registry counts remained unchanged: 7,153 observations, 2,863 canonical businesses, 1,484 websites, 1,531 website-business links, 780 ambiguous candidates.
- **Service restart**: after `docker compose restart deduplication`, `GET /health` returned `{"status":"ok","service":"deduplication"}`, `GET /businesses` reported 2,863 total, and `GET /websites` reported 1,484 total. All three jobs remained `completed`.
- **Source preservation**: after all M06 activity, M04 still contained 7,153 businesses, 74 executions, and 9 search plans; M05 still had 3 sessions with Amsterdam and Istanbul `paused` and Marrakech `converged`.
- **Test suite**: 28/28 tests passed (18 unit + 10 PostgreSQL/service integration) after the clean backfill. Integration tests use isolated synthetic plans/executions and synthetic 128-bit Place IDs and clean up after themselves; no synthetic test rows remained in the live registry.

## Caveats and accuracy statement

M06 v1 is precision-first and is not claimed to be perfectly accurate. In the historical dataset, 780 ambiguous candidate pairs are intentionally left unmerged for review, no cross-identifier auto-merges occurred, and address-based evidence could not be evaluated because the source rows contain no addresses. Conversely, shared phones, shared corporate websites, and same-name branches are deliberately kept distinct. The synthetic PostgreSQL integration tests cover cross-identifier merges, address compatibility/conflicts, fuzzy rules, unreliable coordinates, transitive conflict prevention, concurrency, pause/resume/restart recovery, and reversible merges with provenance preservation.
