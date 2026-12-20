-- ¿Cómo evolucionan las ventas mes a mes?
-- Pedidos no cancelados, por mes de compra. Ingresos = precio de los
-- productos, sin flete. fct_pedidos tiene una fila por producto del pedido.
select
    t.anio_mes,
    count(distinct f.order_id) as pedidos,
    sum(f.price) as ingresos,
    sum(f.freight_value) as flete,
    round(sum(f.price) / count(distinct f.order_id), 2) as ticket_promedio
from fct_pedidos as f
join dim_tiempo as t on t.fecha = f.fecha_compra
where f.estado <> 'cancelado'
group by t.anio_mes
order by t.anio_mes
;
