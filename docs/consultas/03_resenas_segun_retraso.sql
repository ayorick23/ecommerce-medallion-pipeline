-- ¿Cuánto castiga el cliente un retraso en la entrega?
-- Nota de las reseñas de pedidos entregados, según los días de retraso
-- frente a la fecha prometida. Una reseña puede cubrir varios pedidos: se
-- enlazan por la tabla puente (ADR 0034).
with
    pedidos as (
        select order_id, any_value(dias_retraso) as dias_retraso
        from fct_pedidos
        where estado = 'entregado'
        group by order_id
    ),

    tramos as (
        select
            p.order_id,
            case
                when p.dias_retraso <= 0
                then '1. a tiempo'
                when p.dias_retraso <= 3
                then '2. 1 a 3 días tarde'
                when p.dias_retraso <= 7
                then '3. 4 a 7 días tarde'
                when p.dias_retraso <= 14
                then '4. 8 a 14 días tarde'
                else '5. más de 14 días tarde'
            end as retraso
        from pedidos as p
    )

select
    t.retraso,
    count(distinct r.review_id) as resenas,
    round(avg(r.review_score), 2) as nota_promedio,
    round(100 * avg((r.review_score = 1)::int), 1) as pct_una_estrella
from tramos as t
join puente_review_pedido as b on b.order_id = t.order_id
join fct_reviews as r on r.review_id = b.review_id
group by t.retraso
order by t.retraso
;
