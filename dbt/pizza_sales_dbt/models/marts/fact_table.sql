{{
    config(
        materialized='incremental',
        unique_key='sales_key',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

SELECT
    {{ dbt_utils.generate_surrogate_key(['od.order_details_id']) }} AS sales_key,
    od.order_details_id,
    TO_NUMBER(TO_CHAR(o.order_date, 'YYYYMMDD')) AS date_key,
    dp.pizza_key,
    od.order_id,
    od.quantity,
    pz.price,
    od.quantity * pz.price AS revenue,
    o.order_time AS full_time
FROM {{ ref('stg_order_details') }} AS od
INNER JOIN {{ ref('stg_orders') }} AS o ON od.order_id = o.order_id
INNER JOIN {{ ref('stg_pizza') }} AS pz ON od.pizza_id = pz.pizza_id
INNER JOIN {{ ref('dim_pizza') }} AS dp ON od.pizza_id = dp.pizza_id

{% if is_incremental() %}
WHERE od.order_details_id > (SELECT COALESCE(MAX(order_details_id), 0) FROM {{ this }})
{% endif %}
