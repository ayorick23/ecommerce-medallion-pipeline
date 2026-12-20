-- ¿Qué categorías de producto generan más ingresos?
-- Pedidos no cancelados; categoría en inglés, la traducción que publica
-- Olist. Participación sobre el total de ingresos.
select
    coalesce(p.product_category_name_english, '(sin categoría)') as categoria,
    count(distinct f.order_id) as pedidos,
    sum(f.price) as ingresos,
    round(100 * sum(f.price) / sum(sum(f.price)) over (), 1) as pct_ingresos
from fct_pedidos as f
join dim_producto as p on p.product_id = f.product_id
where f.estado <> 'cancelado'
group by categoria
order by ingresos desc
limit 10
;
