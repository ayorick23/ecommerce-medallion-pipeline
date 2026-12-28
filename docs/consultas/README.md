# Consultas de negocio sobre Gold

Cinco preguntas de negocio respondidas con SQL plano sobre `data/gold/warehouse.duckdb`, el star schema que construye el pipeline (contrato en [`schemas.md`](../schemas.md), sección 6). Cada consulta vive en su propio archivo `.sql` y se puede correr tal cual con DuckDB, sin dbt.

Los resultados son los del **Gold del replay completo en Airflow, a la fecha 2018-10-17** (774 días). Montos en reales brasileños (R$), sin flete salvo donde se indica. Para reproducirlos:

```bash
uv run python scripts/consultas_gold.py data/gold/warehouse.duckdb
```

Cada consulta trae su captura en DBeaver, conectado en solo lectura al mismo `warehouse.duckdb`.

Un test (`tests/integration/gold/test_consultas.py`) corre todas las consultas sobre el Gold del fixture en cada push: si un mart cambia de nombre o de columnas, la CI falla antes de que esta página quede desactualizada.

| # | Pregunta | Tablas |
| --- | --- | --- |
| 1 | [¿Cómo evolucionan las ventas mes a mes?](#1-cómo-evolucionan-las-ventas-mes-a-mes) | `fct_pedidos`, `dim_tiempo` |
| 2 | [¿En qué estados de Brasil llegan tarde más pedidos?](#2-en-qué-estados-de-brasil-llegan-tarde-más-pedidos) | `fct_pedidos`, `dim_cliente` |
| 3 | [¿Cuánto castiga el cliente un retraso en la entrega?](#3-cuánto-castiga-el-cliente-un-retraso-en-la-entrega) | `fct_pedidos`, `puente_review_pedido`, `fct_reviews` |
| 4 | [¿Qué categorías de producto generan más ingresos?](#4-qué-categorías-de-producto-generan-más-ingresos) | `fct_pedidos`, `dim_producto` |
| 5 | [¿Qué cambiaría si `dim_cliente` guardara solo la dirección actual?](#5-qué-cambiaría-si-dim_cliente-guardara-solo-la-dirección-actual) | `fct_pedidos`, `dim_cliente` (SCD2) |

## 1. ¿Cómo evolucionan las ventas mes a mes?

Las ventas crecen de forma sostenida durante 2017 y se estabilizan en 2018 en torno a R$ 850 mil a R$ 1 millón al mes. El pico de noviembre de 2017 (7,421 pedidos, el primer mes en pasar el millón) es la Black Friday: solo el 24 de noviembre entraron 1,166 pedidos, más del doble que cualquier otro día del mes. El ticket promedio se mantiene estable, entre R$ 125 y R$ 155, así que el crecimiento viene de más pedidos, no de pedidos más grandes. Los extremos son artefactos del dataset, no del pipeline: Olist casi no tiene pedidos en septiembre y diciembre de 2016 ni en septiembre de 2018, y no tiene ninguno en noviembre de 2016.

| anio_mes | pedidos | ingresos | flete | ticket_promedio |
| --- | --- | --- | --- | --- |
| 2016-09 | 2 | 207.86 | 71.83 | 103.93 |
| 2016-10 | 296 | 46,514.99 | 6,980.02 | 157.15 |
| 2016-12 | 1 | 10.90 | 8.72 | 10.9 |
| 2017-01 | 787 | 120,098.27 | 16,845.19 | 152.6 |
| 2017-02 | 1,718 | 244,959.35 | 38,602.34 | 142.58 |
| 2017-03 | 2,617 | 368,341.32 | 57,276.64 | 140.75 |
| 2017-04 | 2,377 | 353,842.98 | 52,005.63 | 148.86 |
| 2017-05 | 3,640 | 503,159.19 | 79,551.64 | 138.23 |
| 2017-06 | 3,205 | 429,916.61 | 69,735.63 | 134.14 |
| 2017-07 | 3,946 | 492,287.30 | 86,466.43 | 124.76 |
| 2017-08 | 4,272 | 568,245.79 | 93,657.73 | 133.02 |
| 2017-09 | 4,227 | 621,415.91 | 95,686.81 | 147.01 |
| 2017-10 | 4,547 | 660,179.62 | 104,576.41 | 145.19 |
| 2017-11 | 7,421 | 1,003,862.14 | 168,329.54 | 135.27 |
| 2017-12 | 5,618 | 742,183.79 | 119,342.98 | 132.11 |
| 2018-01 | 7,187 | 945,456.29 | 156,463.72 | 131.55 |
| 2018-02 | 6,624 | 837,895.43 | 141,590.73 | 126.49 |
| 2018-03 | 7,168 | 981,051.06 | 171,605.93 | 136.87 |
| 2018-04 | 6,919 | 993,592.98 | 162,655.91 | 143.6 |
| 2018-05 | 6,833 | 992,871.75 | 152,814.71 | 145.31 |
| 2018-06 | 6,145 | 863,265.53 | 157,116.37 | 140.48 |
| 2018-07 | 6,233 | 878,044.27 | 161,739.31 | 140.87 |
| 2018-08 | 6,421 | 848,860.10 | 148,113.41 | 132.2 |
| 2018-09 | 1 | 145.00 | 21.46 | 145.0 |

<details>
<summary>SQL: <a href="01_ventas_por_mes.sql"><code>01_ventas_por_mes.sql</code></a></summary>

```sql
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
```

</details>

![Consulta 1 en DBeaver sobre el Gold del replay completo: el SQL arriba y su resultado abajo](../assets/consultas/01_ventas_por_mes.png)

## 2. ¿En qué estados de Brasil llegan tarde más pedidos?

El promedio nacional es de 6.8 % de entregas tardías, pero el norte y el nordeste lo duplican: en Maranhão (MA) llega tarde uno de cada seis pedidos. Río de Janeiro es el caso llamativo: con un tiempo de entrega parecido al de Santa Catarina (15 días), llega tarde el 12 % frente al 8 %, así que allí el retraso no se explica solo por la distancia.

| estado | entregados | pct_tardios | dias_promedio_entrega |
| --- | --- | --- | --- |
| MA | 717 | 17.4 | 21.6 |
| CE | 1,279 | 13.8 | 21.3 |
| BA | 3,256 | 12.2 | 19.3 |
| RJ | 12,350 | 12.1 | 15.3 |
| PA | 946 | 11.2 | 23.8 |
| ES | 1,995 | 10.7 | 15.8 |
| PB | 517 | 10.4 | 20.4 |
| MS | 701 | 9.7 | 15.6 |
| PE | 1,593 | 9.6 | 18.4 |
| SC | 3,546 | 8.2 | 15.0 |

<details>
<summary>SQL: <a href="02_entregas_tardias_por_estado.sql"><code>02_entregas_tardias_por_estado.sql</code></a></summary>

```sql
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
```

</details>

![Consulta 2 en DBeaver sobre el Gold del replay completo: el SQL arriba y su resultado abajo](../assets/consultas/02_entregas_tardias_por_estado.png)

## 3. ¿Cuánto castiga el cliente un retraso en la entrega?

Es la relación más fuerte del dataset. Un pedido a tiempo tiene una nota promedio de 4.29; con apenas 1 a 3 días de retraso cae a 3.29, y a partir de una semana de retraso la mayoría de las reseñas son de una estrella. Después de dos semanas la nota ya no baja más: toca piso cerca de 1.7.

| retraso | resenas | nota_promedio | pct_una_estrella |
| --- | --- | --- | --- |
| 1. a tiempo | 89,303 | 4.29 | 6.6 |
| 2. 1 a 3 días tarde | 1,856 | 3.29 | 25.2 |
| 3. 4 a 7 días tarde | 1,755 | 2.1 | 58.5 |
| 4. 8 a 14 días tarde | 1,451 | 1.68 | 70.4 |
| 5. más de 14 días tarde | 1,340 | 1.72 | 68.9 |

<details>
<summary>SQL: <a href="03_resenas_segun_retraso.sql"><code>03_resenas_segun_retraso.sql</code></a></summary>

```sql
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
```

</details>

![Consulta 3 en DBeaver sobre el Gold del replay completo: el SQL arriba y su resultado abajo](../assets/consultas/03_resenas_segun_retraso.png)

## 4. ¿Qué categorías de producto generan más ingresos?

Ninguna categoría pasa del 10 % de los ingresos: es un catálogo muy repartido. Salud y belleza encabeza, y relojes y regalos tiene un ticket mucho más alto: más ingresos que cama, mesa y baño con 40 % menos pedidos.

| categoria | pedidos | ingresos | pct_ingresos |
| --- | --- | --- | --- |
| health_beauty | 8,800 | 1,255,695.13 | 9.3 |
| watches_gifts | 5,604 | 1,198,185.21 | 8.9 |
| bed_bath_table | 9,399 | 1,035,964.06 | 7.7 |
| sports_leisure | 7,673 | 979,740.92 | 7.3 |
| computers_accessories | 6,654 | 904,322.02 | 6.7 |
| furniture_decor | 6,425 | 727,465.05 | 5.4 |
| housewares | 5,847 | 626,825.80 | 4.6 |
| cool_stuff | 3,617 | 620,835.39 | 4.6 |
| auto | 3,873 | 586,620.73 | 4.3 |
| garden_tools | 3,505 | 481,009.94 | 3.6 |

<details>
<summary>SQL: <a href="04_categorias_con_mas_ingresos.sql"><code>04_categorias_con_mas_ingresos.sql</code></a></summary>

```sql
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
```

</details>

![Consulta 4 en DBeaver sobre el Gold del replay completo: el SQL arriba y su resultado abajo](../assets/consultas/04_categorias_con_mas_ingresos.png)

## 5. ¿Qué cambiaría si `dim_cliente` guardara solo la dirección actual?

Es la pregunta que justifica el SCD2 de `dim_cliente` (ADR 0030). Con la dirección del momento de la compra, cada venta queda en el estado adonde se despachó; con solo la dirección actual (un SCD1), las compras de quien se mudó se mueven al estado nuevo y la historia se reescribe. En Olist el efecto es chico: 252 personas cambiaron de dirección y 39 de estado, y las diferencias no pasan de R$ 2 mil por estado. Pero no es cero, y un reporte de ventas por región que cambia cuando un cliente se muda no es confiable.

| estado | ingresos_scd2 | ingresos_scd1 | diferencia |
| --- | --- | --- | --- |
| SP | 5,165,166.12 | 5,167,080.60 | 1,914.48 |
| PR | 676,883.06 | 675,928.19 | -954.87 |
| DF | 300,886.45 | 300,085.75 | -800.70 |
| MA | 119,291.62 | 119,604.42 | 312.80 |
| SC | 518,578.28 | 518,276.28 | -302.00 |
| GO | 287,870.46 | 288,157.45 | 286.99 |
| PB | 114,874.10 | 114,625.21 | -248.89 |
| MG | 1,573,667.19 | 1,573,428.17 | -239.02 |
| CE | 226,264.06 | 226,495.86 | 231.80 |
| BA | 507,108.83 | 506,878.84 | -229.99 |
| PE | 261,739.94 | 261,528.44 | -211.50 |
| SE | 58,920.85 | 59,096.94 | 176.09 |
| MS | 116,754.65 | 116,584.75 | -169.90 |
| RJ | 1,811,923.32 | 1,811,784.13 | -139.19 |
| RO | 46,031.64 | 46,150.54 | 118.90 |
| ES | 273,532.13 | 273,622.03 | 89.90 |
| MT | 156,313.53 | 156,398.63 | 85.10 |
| RS | 742,809.68 | 742,889.68 | 80.00 |

<details>
<summary>SQL: <a href="05_ventas_segun_direccion_historica.sql"><code>05_ventas_segun_direccion_historica.sql</code></a></summary>

```sql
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
```

</details>

![Consulta 5 en DBeaver sobre el Gold del replay completo: el SQL arriba y su resultado abajo](../assets/consultas/05_ventas_segun_direccion_historica.png)
