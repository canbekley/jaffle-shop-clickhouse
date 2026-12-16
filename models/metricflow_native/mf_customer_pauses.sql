-- Customers' subscription pauses, an SCD Type 2 history: each row is valid from `paused_at` until
-- `resumed_at`, or still in effect while `resumed_at` is NULL.
{% if target.type == 'clickhouse' %}
select
    customer_id,
    toDateTime(paused_at_text) as paused_at,
    toDateTime(nullIf(resumed_at_text, '')) as resumed_at,
    reason
from {{ ref('raw_mf_customer_pauses') }}
{% else %}
select
    customer_id,
    cast(paused_at_text as timestamp) as paused_at,
    cast(nullif(resumed_at_text, '') as timestamp) as resumed_at,
    reason
from {{ ref('raw_mf_customer_pauses') }}
{% endif %}
