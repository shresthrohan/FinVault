-- Builds deterministic SCD Type 2 customer history from Silver customer records.
-- Tracked SCD2 attributes: location, customer_segment.
-- Untracked Type-1 attributes (customer_name, email) update in place without creating a new version.

WITH ordered AS (
    SELECT
        customer_id,
        customer_name,
        email,
        location,
        customer_segment,
        customer_creation_date,
        updated_at,
        bronze_row_id,
        cleaned_at,
        LAG(location) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at ASC, bronze_row_id ASC
        ) AS prev_location,
        LAG(customer_segment) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at ASC, bronze_row_id ASC
        ) AS prev_segment
    FROM {{ ref('stg_customers') }}
),
change_flags AS (
    SELECT
        *,
        CASE
            WHEN prev_location IS NULL AND prev_segment IS NULL THEN 1
            WHEN location IS DISTINCT FROM prev_location
              OR customer_segment IS DISTINCT FROM prev_segment THEN 1
            ELSE 0
        END AS is_new_version
    FROM ordered
),
versioned AS (
    SELECT
        *,
        SUM(is_new_version) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at ASC, bronze_row_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS version_number
    FROM change_flags
),
collapsed_versions AS (
    SELECT
        customer_id,
        version_number,
        (ARRAY_AGG(customer_name ORDER BY updated_at DESC, bronze_row_id DESC))[1] AS customer_name,
        (ARRAY_AGG(email ORDER BY updated_at DESC, bronze_row_id DESC))[1] AS email,
        (ARRAY_AGG(location ORDER BY updated_at ASC, bronze_row_id ASC))[1] AS location,
        (ARRAY_AGG(customer_segment ORDER BY updated_at ASC, bronze_row_id ASC))[1] AS customer_segment,
        MIN(customer_creation_date) AS customer_creation_date,
        CASE
            WHEN version_number = 1
            THEN LEAST(MIN(customer_creation_date)::timestamp AT TIME ZONE 'UTC', MIN(updated_at))
            ELSE MIN(updated_at)
        END AS effective_from,
        MAX(updated_at) AS source_updated_at,
        MAX(cleaned_at) AS max_cleaned_at
    FROM versioned
    GROUP BY customer_id, version_number
),
with_intervals AS (
    SELECT
        md5(customer_id || '|' || effective_from::text) AS customer_key,
        customer_id,
        customer_name,
        email,
        location,
        customer_segment,
        customer_creation_date,
        effective_from,
        LEAD(effective_from) OVER (
            PARTITION BY customer_id
            ORDER BY version_number ASC
        ) AS effective_to,
        version_number,
        source_updated_at,
        max_cleaned_at
    FROM collapsed_versions
)
SELECT
    customer_key,
    customer_id,
    customer_name,
    email,
    location,
    customer_segment,
    customer_creation_date,
    effective_from,
    effective_to,
    (effective_to IS NULL) AS is_current,
    version_number,
    source_updated_at,
    max_cleaned_at,
    MAX(max_cleaned_at) OVER (PARTITION BY customer_id) AS customer_last_cleaned_at
FROM with_intervals
