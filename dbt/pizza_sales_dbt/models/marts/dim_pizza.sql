SELECT
    {{ dbt_utils.generate_surrogate_key(['p.pizza_id']) }} AS pizza_key,
    p.pizza_id,
    pt.name AS pizza_name,
    pt.category,
    p.size,
    pt.ingredients
FROM {{ ref('stg_pizza') }} AS p
INNER JOIN {{ ref('stg_pizza_types') }} AS pt
    ON p.pizza_type_id = pt.pizza_type_id
