SELECT
    account_id,
    snapshot_date,
    account_balance,
    batch_id,
    bronze_row_id,
    cleaned_at
FROM {{ source('silver', 'account_snapshots') }}
