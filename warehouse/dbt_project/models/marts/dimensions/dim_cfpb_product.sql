{{ config(tags=['cfpb', 'public_data']) }}

SELECT DISTINCT
    MD5(product || '|' || COALESCE(sub_product, '')) AS product_key,
    product,
    sub_product,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin
FROM {{ ref('stg_cfpb_complaints') }}
