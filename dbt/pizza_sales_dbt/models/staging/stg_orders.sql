SELECT
    CAST(order_id AS INT) AS order_id,
    TO_DATE(date, 'YYYY-MM-DD') AS order_date,
    TO_TIME(time, 'HH24:MI:SS') AS order_time
FROM {{ source('raw', 'orders_raw') }}
