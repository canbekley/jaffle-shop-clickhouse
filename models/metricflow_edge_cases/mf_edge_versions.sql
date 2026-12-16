-- Row versions of a ReplacingMergeTree, e.g. from CDC. On ClickHouse the duplicates stay in one
-- unmerged part, so only FINAL reads the latest version of each id; on the reference engine the
-- model keeps what FINAL would read.
{% if target.type == 'clickhouse' %}
{{ config(
    engine='ReplacingMergeTree(version)',
    order_by='id',
    query_settings={'optimize_on_insert': 0},
) }}
select toUInt32(id) as id, toUInt32(version) as version, toDecimal64(value, 2) as value
from {{ ref('raw_mf_edge_versions') }}
{% else %}
select cast(id as integer) as id, cast(version as integer) as version, cast(value as decimal(18, 2)) as value
from {{ ref('raw_mf_edge_versions') }}
qualify row_number() over (partition by id order by version desc) = 1
{% endif %}
