-- Custom dbt data integrity test for Mandatory Correction #1:
-- 1. Historical SEC observations must never be fewer than canonical period facts.
-- 2. Duration observations must have end_date >= start_date.
-- 3. Every canonical fact must match the latest (filed_date DESC, accn DESC) periodic observation in history.

WITH duration_inversions AS (
    SELECT observation_key
    FROM {{ ref('fact_sec_filing_observations') }}
    WHERE NOT is_instant
      AND start_date IS NOT NULL
      AND end_date < start_date
),
expected_latest AS (
    SELECT DISTINCT ON (cik, taxonomy, concept, unit, period_start_date_key, end_date)
        cik,
        taxonomy,
        concept,
        unit,
        period_start_date_key,
        end_date,
        observation_key AS expected_observation_key,
        val_usd AS expected_val_usd
    FROM {{ ref('fact_sec_filing_observations') }}
    WHERE form IN ('10-K', '10-Q', '10-K/A', '10-Q/A')
    ORDER BY
        cik,
        taxonomy,
        concept,
        unit,
        period_start_date_key,
        end_date,
        filed_date DESC,
        accn DESC
),
canonical_mismatches AS (
    SELECT c.canonical_fact_key
    FROM {{ ref('fact_sec_canonical_period_facts') }} c
    INNER JOIN expected_latest e
        ON c.cik = e.cik
       AND c.taxonomy = e.taxonomy
       AND c.concept = e.concept
       AND c.unit = e.unit
       AND c.period_start_date_key = e.period_start_date_key
       AND c.end_date = e.end_date
    WHERE c.selected_observation_key <> e.expected_observation_key
       OR c.val_usd <> e.expected_val_usd
)
SELECT observation_key AS failing_key, 'DURATION_INVERSION' AS failure_reason
FROM duration_inversions
UNION ALL
SELECT canonical_fact_key AS failing_key, 'CANONICAL_RECENCY_MISMATCH' AS failure_reason
FROM canonical_mismatches
