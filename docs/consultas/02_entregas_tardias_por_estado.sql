-- ¿En qué estados de Brasil llegan tarde más pedidos?
-- Pedidos entregados, por el estado del cliente en el momento de la compra
-- (la versión de dim_cliente que el hecho tiene enlazada, ADR 0030). Tardío
-- = entregado después del día prometido (ADR 0039). Solo estados con al
-- menos 500 pedidos entregados.
with
    pedidos as (
        select
            order_id,
            any_value(cliente_sk) as cliente_sk,
            any_value(es_entrega_tardia) as es_tardia,
            any_value(dias_hasta_entrega) as dias_hasta_entrega
        from fct_pedidos
        where estado = 'entregado'
        group by order_id
    )

select
    c.customer_state as estado,
    count(*) as entregados,
    round(100 * avg(p.es_tardia::int), 1) as pct_tardios,
    round(avg(p.dias_hasta_entrega), 1) as dias_promedio_entrega
from pedidos as p
join dim_cliente as c on c.cliente_sk = p.cliente_sk
group by c.customer_state
having count(*) >= 500
order by pct_tardios desc
limit 10
;
