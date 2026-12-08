SELECT DISTINCT
    TO_NUMBER(TO_CHAR(order_date, 'YYYYMMDD')) AS date_key,
    order_date AS full_date,
    YEAR(order_date) AS year,
    MONTH(order_date) AS month,
    TO_CHAR(order_date, 'MMMM') AS month_name,
    DAY(order_date) AS day,
    TO_CHAR(order_date, 'DY') AS day_name,
    QUARTER(order_date) AS quarter,
    DAYOFWEEKISO(order_date) IN (6, 7) AS is_weekend
FROM {{ ref('stg_orders') }}
