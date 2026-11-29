{{
    config(
      engine='MergeTree()',
      order_by=['O_ORDERYEAR', 'O_ORDERSTATUS', 'O_ORDERPRIORITY']
    )
}}

select
    toYear(O_ORDERDATE)               as O_ORDERYEAR,
    O_ORDERSTATUS,
    O_ORDERPRIORITY,
    count(distinct O_ORDERKEY)        as num_orders,
    count(distinct C_CUSTKEY)         as num_customers,
    sum(L_EXTENDEDPRICE * L_DISCOUNT) as revenue
from {{ ref('f_lineorder_flat') }}
group by 1, 2, 3
