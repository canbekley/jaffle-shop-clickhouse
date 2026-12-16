-- Events with dates outside DateTime's 1970-2106 range, sub-second timestamps, and a Nullable
-- amount next to a non-Nullable one, for MetricFlow's ClickHouse edge cases.
{% if target.type == 'clickhouse' %}
select
    toUInt32(id) as id,
    category,
    -- Date32 and DateTime64 cover 1900-2299, e.g. 1960-05-05.
    -- Not parseDateTime64BestEffort, which misreads fractions of seconds before 1970.
    toDate32(toDateTime64(event_at_text, 3)) as event_date,
    toDateTime64(event_at_text, 3) as event_at,
    toDecimal64(amount_text, 2) as amount,
    toDecimal64OrNull(amount_nullable_text, 2) as amount_nullable
from {{ ref('raw_mf_edge_events') }}
{% else %}
select
    cast(id as integer) as id,
    category,
    cast(cast(event_at_text as timestamp) as date) as event_date,
    cast(event_at_text as timestamp) as event_at,
    cast(amount_text as decimal(18, 2)) as amount,
    cast(nullif(amount_nullable_text, '') as decimal(18, 2)) as amount_nullable
from {{ ref('raw_mf_edge_events') }}
{% endif %}
