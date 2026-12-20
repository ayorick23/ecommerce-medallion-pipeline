-- ¿Qué cambiaría si dim_cliente guardara solo la dirección actual?
-- Ingresos por estado de Brasil con la dirección del momento de la compra
-- (SCD2, ADR 0030) y con la dirección actual de la persona (lo que daría un
-- SCD1). Solo los estados donde las dos cifras difieren.
with
    ventas as (
        select c.customer_state as estado_compra, actual.customer_state as estado_actual, f.price
        from fct_pedidos as f
        join dim_cliente as c on c.cliente_sk = f.cliente_sk
        join
            dim_cliente as actual
            on actual.customer_unique_id = c.customer_unique_id
            and actual.is_current
        where f.estado <> 'cancelado'
    ),

    por_compra as (select estado_compra as estado, sum(price) as ingresos from ventas group by 1),

    por_actual as (select estado_actual as estado, sum(price) as ingresos from ventas group by 1)

select
    estado,
    c.ingresos as ingresos_scd2,
    a.ingresos as ingresos_scd1,
    a.ingresos - c.ingresos as diferencia
from por_compra as c
full join por_actual as a using (estado)
where c.ingresos is distinct from a.ingresos
order by abs(diferencia) desc
;
