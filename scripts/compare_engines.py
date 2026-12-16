"""Run MetricFlow v2 queries on ClickHouse and DuckDB and compare the results row by row.

DuckDB is the reference engine. Each case runs on ClickHouse three ways: with the server's
defaults, with `join_use_nulls = 1`, and as a `readonly = 1` user. Queries run with
`dbtsl query --local`, which compiles them with the project's own semantics and runs them through
dbt's adapter. dbt-clickhouse can't connect as a readonly=1 user, as it sets settings such as
`mutations_sync`, so that user's queries are compiled with `dbtsl explain --local` and run over
ClickHouse's HTTP interface instead. Queries are written in Trino's dialect, as the hosted
Semantic Layer's clients send them. The MetricFlow SQL models in `models/metricflow`, written in
each warehouse's own dialect, are compared too.

A case with an oracle, plain SQL run on DuckDB directly, is compared with the oracle's rows
instead of MetricFlow's on DuckDB, and the `duckdb` column checks MetricFlow's on DuckDB too.

With `--dbt-v2 PATH`, ClickHouse's cases run with dbt v2 at PATH, `dbt sl2` instead of
`dbtsl`, while DuckDB's still run with dbt v1, so differences point at dbt v2.

Every target must be seeded and built first, and the readonly user created, see `task mf-compare`.

With `--clickhouse-target cloud`, ClickHouse's cases run on the `cloud` and `cloud_join_use_nulls`
targets instead of `dev` and `dev_join_use_nulls`, and without the readonly user, which only the local
server has.

Usage: python scripts/compare_engines.py [-k NAME_SUBSTRING] [--sql-dir DIR] [--dbt-v2 PATH]
    [--clickhouse-target TARGET]
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import duckdb  # dbt-duckdb's dependency

PROJECT_DIR = Path(__file__).resolve().parent.parent
# The readonly=1 user of macros/create_readonly_user.sql, on the `dev` target's server.
READONLY_USER = "mf_readonly"
READONLY_URL = "http://localhost:8123/"


@dataclass(frozen=True)
class Engine:
    """Where a case runs: a dbt target, or that target's compiled SQL run as a readonly user."""

    target: str
    readonly_user: str | None = None
    # Parallel dbt processes. DuckDB allows only one read-write process per file.
    workers: int = 8
    # dbt v2's executable, if the engine runs with it rather than with dbt v1 and `dbtsl`.
    dbt_v2: str | None = None

    def semantic_layer(self, command: str) -> list[str]:
        """The command running a MetricFlow subcommand, e.g. `query`."""
        if self.dbt_v2 is None:
            return ["dbtsl", command]
        return [self.dbt_v2, "sl2", command, "--quiet"]

    def dbt(self) -> str:
        return self.dbt_v2 or "dbt"


REFERENCE = Engine("duckdb", workers=1)
# Report column -> engine.
CLICKHOUSE = {
    "defaults": Engine("dev"),
    "join_use_nulls": Engine("dev_join_use_nulls"),
    "readonly": Engine("dev", readonly_user=READONLY_USER),
}
DIALECT = "trino"
REL_TOL = 1e-6
# The table `dbtsl` prints ends with a row count, e.g. `(3 rows)`.
ROW_COUNT = re.compile(r"^\((\d+) rows?\)$")
# Dates and timestamps compare by their text, e.g. `2024-09-01 00:00:00` as `2024-09-01`.
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}")
# Trailing zeros of a timestamp's fraction of a second, e.g. `.250000` or `.000`.
FRACTION_ZEROS = re.compile(r"(\.\d*?)0+$")


@dataclass(frozen=True)
class Case:
    """A semantic SQL query whose results are compared between engines."""

    name: str
    sql: str
    # The output columns identifying a row; without them, rows are compared in order.
    keys: tuple[str, ...] = ()
    # Plain DuckDB SQL whose rows are the expected answer, with the same column names.
    oracle: str | None = None


MONTH = "DATE_TRUNC('month', metric_time) AS month"
DAY = "DATE_TRUNC('day', metric_time) AS day"


def metrics(select: str, where: str = "", group_by: bool = True, tail: str = "") -> str:
    """A query of the converted v1 metrics, e.g. `metrics("month, AGG(revenue)")`."""
    return (
        f"SELECT {select} FROM legacy.metrics"
        + (f" WHERE {where}" if where else "")
        + (" GROUP BY ALL" if group_by else "")
        + (f" {tail}" if tail else "")
    )


CASES = [
    # Metric types, as converted from v1.
    Case(
        "simple",
        metrics(
            f"{MONTH}, AGG(orders), AGG(order_total), AGG(tax_paid), AGG(order_cost)"
        ),
        ("month",),
    ),
    Case(
        "simple_customers",
        metrics(
            f"{MONTH}, AGG(customers), AGG(lifetime_spend), AGG(lifetime_spend_pretax),"
            " AGG(count_lifetime_orders)"
        ),
        ("month",),
    ),
    Case(
        "average_float32",
        metrics("location.location_name AS location, AGG(average_tax_rate)"),
        ("location",),
    ),
    Case(
        "filtered",
        metrics(
            f"{MONTH}, AGG(food_orders), AGG(drink_orders), AGG(large_orders),"
            " AGG(new_customer_orders)"
        ),
        ("month",),
    ),
    Case(
        "ratio",
        metrics(f"{MONTH}, AGG(food_revenue_pct), AGG(drink_revenue_pct)"),
        ("month",),
    ),
    Case("percentile", metrics(f"{MONTH}, AGG(median_revenue)"), ("month",)),
    Case(
        "derived_offset_window",
        metrics(f"{MONTH}, AGG(revenue), AGG(revenue_growth_mom)"),
        ("month",),
    ),
    Case(
        "derived_offset_to_grain",
        metrics(f"{DAY}, AGG(revenue_growth_since_month_start)"),
        ("day",),
    ),
    Case(
        "derived_cross_model", metrics(f"{MONTH}, AGG(order_gross_profit)"), ("month",)
    ),
    Case(
        "derived_decimal_division",
        metrics("customer.id AS customer, AGG(average_order_value)"),
        ("customer",),
    ),
    Case("cumulative_all_time", metrics(f"{DAY}, AGG(cumulative_revenue)"), ("day",)),
    Case("cumulative_window", metrics(f"{DAY}, AGG(revenue_trailing_7d)"), ("day",)),
    Case(
        "cumulative_window_week",
        metrics("DATE_TRUNC('week', metric_time) AS week, AGG(revenue_trailing_7d)"),
        ("week",),
    ),
    Case("cumulative_grain_to_date", metrics(f"{DAY}, AGG(revenue_mtd)"), ("day",)),
    # v1's join_to_timespine isn't converted, and dbt-core drops fill_nulls_with from the
    # semantic manifest; this is their v2 form.
    Case(
        "fill_time_spine",
        metrics(
            f"{DAY}, COALESCE(AGG(new_customers), 0) AS new_customers",
            "metric_time >= DATE '2024-08-01' AND metric_time < DATE '2024-10-01'",
            tail="ORDER BY day WITH FILL FROM (SELECT date_day FROM legacy.time_spine__day"
            " WHERE date_day >= DATE '2024-08-01' AND date_day < DATE '2024-10-01')",
        ),
        ("day",),
    ),
    # Metrics of different datasets, joined on metric_time.
    Case("outer_join", metrics(f"{DAY}, AGG(revenue), AGG(customers)"), ("day",)),
    # Locations' metric_time is their opening date, which no order shares.
    Case(
        "outer_join_one_sided",
        metrics(f"{DAY}, AGG(average_tax_rate), AGG(revenue)"),
        ("day",),
    ),
    Case(
        "mixed_models",
        metrics(
            f"{MONTH}, AGG(revenue), AGG(orders), AGG(customers), AGG(average_tax_rate)"
        ),
        ("month",),
    ),
    # Time grains and date parts.
    Case(
        "grain_week",
        metrics("DATE_TRUNC('week', metric_time) AS week, AGG(revenue)"),
        ("week",),
    ),
    Case(
        "grain_quarter",
        metrics("DATE_TRUNC('quarter', metric_time) AS quarter, AGG(revenue)"),
        ("quarter",),
    ),
    Case(
        "grain_year",
        metrics("DATE_TRUNC('year', metric_time) AS year, AGG(revenue)"),
        ("year",),
    ),
    Case(
        "date_parts",
        metrics(
            "year(metric_time) AS y, quarter(metric_time) AS q, month(metric_time) AS m,"
            " day(metric_time) AS d, day_of_week(metric_time) AS dow,"
            " day_of_year(metric_time) AS doy, AGG(revenue)"
        ),
        ("y", "q", "m", "d", "dow", "doy"),
    ),
    Case(
        "date_parts_extract",
        metrics(
            "EXTRACT(DOW FROM metric_time) AS dow, EXTRACT(DOY FROM metric_time) AS doy,"
            " EXTRACT(WEEK FROM metric_time) AS week, AGG(revenue)"
        ),
        ("dow", "doy", "week"),
    ),
    # Time dimensions other than metric_time.
    Case(
        "time_dim_week",
        metrics("DATE_TRUNC('week', order_id.ordered_at) AS week, AGG(orders)"),
        ("week",),
    ),
    Case(
        "time_dims_customer",
        metrics(
            "DATE_TRUNC('month', customer.first_ordered_at) AS first_month,"
            " DATE_TRUNC('quarter', customer.last_ordered_at) AS last_quarter, AGG(customers)"
        ),
        ("first_month", "last_quarter"),
    ),
    Case(
        "time_dim_joined",
        metrics(
            "DATE_TRUNC('month', customer.first_ordered_at) AS first_month, AGG(order_total)"
        ),
        ("first_month",),
    ),
    # ClickHouse's toStartOfSecond and toStartOfMillisecond take only DateTime64.
    Case(
        "grain_second_datetime",
        metrics(
            "DATE_TRUNC('second', order_id.ordered_at) AS second, AGG(orders)",
            "metric_time < DATE '2024-09-03'",
        ),
        ("second",),
    ),
    Case(
        "grain_millisecond_datetime",
        metrics(
            "DATE_TRUNC('millisecond', order_id.ordered_at) AS ms, AGG(orders)",
            "metric_time < DATE '2024-09-03'",
        ),
        ("ms",),
    ),
    # Joins.
    Case(
        "join_two_models",
        metrics(
            "customer.customer_type AS customer_type, location.location_name AS location,"
            " AGG(order_total)"
        ),
        ("customer_type", "location"),
    ),
    Case(
        "join_two_hops_customer",
        metrics("order_id.customer.customer_type AS customer_type, AGG(revenue)"),
        ("customer_type",),
    ),
    Case(
        "join_two_hops_location",
        metrics("order_id.location.location_name AS location, AGG(revenue)"),
        ("location",),
    ),
    Case(
        "join_products",
        metrics("product.product_type AS product_type, AGG(revenue)"),
        ("product_type",),
    ),
    # Boolean and decimal dimensions.
    Case(
        "dim_boolean",
        metrics(
            "order_id.is_food_order AS food, order_id.is_drink_order AS drink, AGG(orders)"
        ),
        ("food", "drink"),
    ),
    Case(
        "dim_boolean_item",
        metrics("order_item.is_drink_item AS drink, AGG(revenue)"),
        ("drink",),
    ),
    Case(
        "dim_decimal",
        metrics("order_id.order_total_dim AS order_total_dim, AGG(orders)"),
        ("order_total_dim",),
    ),
    Case(
        "dim_decimal_joined",
        metrics("product.product_price AS price, AGG(revenue)"),
        ("price",),
    ),
    # Filters, ordering and limits.
    Case(
        "where_dimension",
        metrics(f"{MONTH}, AGG(revenue)", "order_id.customer.customer_type = 'new'"),
        ("month",),
    ),
    Case(
        "where_time_dimension",
        metrics(f"{MONTH}, AGG(orders)", "metric_time >= DATE '2025-01-01'"),
        ("month",),
    ),
    Case(
        "where_metric",
        metrics(
            "customer.customer_type AS customer_type, AGG(order_total)",
            "customer.id IN (SELECT customer.id FROM legacy.metrics GROUP BY 1"
            " HAVING AGG(orders) > 50)",
        ),
        ("customer_type",),
    ),
    Case(
        "start_end_time",
        metrics(
            f"{DAY}, AGG(revenue)",
            "metric_time >= DATE '2025-01-01' AND metric_time < DATE '2025-02-01'",
        ),
        ("day",),
    ),
    Case(
        "order_limit",
        metrics(
            "product.product_name AS product, AGG(revenue) AS revenue",
            tail="ORDER BY revenue DESC LIMIT 3",
        ),
    ),
    Case(
        "no_group_by",
        metrics("AGG(revenue), AGG(orders), AGG(customers)", group_by=False),
    ),
    # Edge cases, on models/metricflow_edge_cases. Dates outside DateTime's 1970-2106.
    Case(
        "far_dates_date32_day",
        "SELECT DATE_TRUNC('day', event_date) AS day, AGG(event_count) FROM mf_edge_events"
        " GROUP BY ALL",
        ("day",),
    ),
    Case(
        "far_dates_datetime64_month",
        "SELECT DATE_TRUNC('month', event_at) AS month, AGG(event_count) FROM mf_edge_events"
        " GROUP BY ALL",
        ("month",),
    ),
    Case(
        "far_dates_datetime64_year",
        "SELECT DATE_TRUNC('year', event_at) AS year, AGG(event_count) FROM mf_edge_events"
        " GROUP BY ALL",
        ("year",),
    ),
    Case(
        "grain_millisecond_datetime64",
        "SELECT DATE_TRUNC('millisecond', event_at) AS ms, AGG(event_count) FROM mf_edge_events"
        " GROUP BY ALL",
        ("ms",),
    ),
    # Aggregates over no rows are NULL in standard SQL.
    Case(
        "zero_rows",
        "SELECT AGG(event_count), AGG(total_amount), AGG(max_amount), AGG(avg_amount),"
        " AGG(total_amount_nullable) FROM mf_edge_events WHERE category = 'none'",
    ),
    Case(
        "zero_rows_filtered",
        "SELECT category, AGG(total_amount) FILTER (WHERE amount > 100) AS big_amount,"
        " AGG(max_amount) FILTER (WHERE amount > 100) AS big_max FROM mf_edge_events GROUP BY ALL",
        ("category",),
    ),
    Case(
        "nullable_sum",
        "SELECT category, AGG(total_amount_nullable) FROM mf_edge_events GROUP BY ALL",
        ("category",),
    ),
    Case(
        "percentile_decimal",
        "SELECT category, AGG(median_amount), AGG(median_amount_discrete) FROM mf_edge_events"
        " GROUP BY ALL",
        ("category",),
    ),
    # A projection aliased like a column the WHERE reads (ClickHouse#23194).
    Case(
        "alias_shadows_column",
        "SELECT category AS amount, AGG(event_count) AS events FROM mf_edge_events"
        " WHERE amount > 6 GROUP BY 1",
        ("amount",),
    ),
    # ReplacingMergeTree duplicates, which only FINAL reads as one row.
    Case(
        "replacing_merge_tree",
        "SELECT AGG(version_count), AGG(total_value) FROM mf_edge_versions",
    ),
]

# MetricFlow v2's own semantics (models/metricflow_native) for the metric shapes MetricFlow v1
# can't express, with oracles: an entity against itself across periods.
NATIVE_MONTHS = """
with m as (select distinct customer_id, date_trunc('month', ordered_at) as month from orders)
"""
NATIVE_CASES = [
    Case(
        "native_retention",
        "SELECT ordered_on.month AS month, AGG(retained_customers) AS retained,"
        " AGG(prior_month_customers) AS prior, CAST(AGG(retained_customers) AS DOUBLE)"
        " / NULLIF(AGG(prior_month_customers), 0) AS retention FROM native_orders GROUP BY ALL",
        ("month",),
        NATIVE_MONTHS
        + """, months as (
            select month, (select count(*) from m p where p.month = c.month - interval 1 month)
              as prior
            from (select distinct month from m) c
        )
        select months.month, count(p.customer_id) as retained, months.prior,
          cast(count(p.customer_id) as double) / nullif(months.prior, 0) as retention
        from months join m c on c.month = months.month
        left join m p on p.customer_id = c.customer_id and p.month = c.month - interval 1 month
        group by months.month, months.prior""",
    ),
    # Thresholds per entity before counting.
    Case(
        "native_threshold",
        "SELECT ordered_on.month AS month, AGG(customers_with_3_orders) AS customers"
        " FROM native_orders GROUP BY ALL",
        ("month",),
        """select month, sum(case when n >= 3 then 1 else 0 end) as customers from (
          select customer_id, date_trunc('month', ordered_at) as month, count(*) as n
          from orders group by all
        ) group by all""",
    ),
    # Withholding values: a ratio that's NULL below 30 orders.
    Case(
        "native_suppressed_ratio",
        "SELECT ordered_on.date_day AS day, location_id, AGG(orders) AS orders,"
        " AGG(large_order_share) AS share FROM native_orders GROUP BY ALL",
        ("day", "location_id"),
        """select cast(ordered_at as date) as day, location_id, count(*) as orders,
          case when count(*) >= 30
            then count(*) filter (where order_total >= 20) / count(*) end as share
        from orders group by all""",
    ),
    # State as of each day, carried forward over days without rows.
    Case(
        "native_carry_forward",
        "SELECT ordered_on.date_day AS day, AGG(customers_last_order_large) AS customers"
        " FROM native_orders GROUP BY ALL",
        ("day",),
        """with daily as (
          select customer_id, cast(ordered_at as date) as day,
            arg_max(order_total, ordered_at) as last_total
          from orders group by all
        ), days as (
          select unnest(generate_series(min(day), max(day), interval 1 day))::date as day
          from daily
        ), grid as (
          select c.customer_id, days.day from (
            select customer_id, min(day) as first_day from daily group by all
          ) c join days on days.day >= c.first_day
        )
        select day, sum(case when last_total >= 20 then 1 else 0 end) as customers from (
          select grid.day, last_value(daily.last_total ignore nulls) over (
            partition by grid.customer_id order by grid.day
            rows between unbounded preceding and current row
          ) as last_total
          from grid left join daily using (customer_id, day)
        ) group by all""",
    ),
    # State as of a moment, through an SCD Type 2 relationship.
    Case(
        "native_as_of",
        "SELECT pause_at_order.reason AS pause_reason, AGG(orders) AS orders,"
        " AGG(revenue) AS revenue FROM native_orders GROUP BY ALL",
        ("pause_reason",),
        """select p.reason as pause_reason, count(*) as orders, sum(o.order_total) as revenue
        from orders o left join mf_customer_pauses p on p.customer_id = o.customer_id
          and o.ordered_at >= p.paused_at and (p.resumed_at is null or o.ordered_at < p.resumed_at)
        group by all""",
    ),
    # Data completeness: whether a month's data reaches its last day.
    Case(
        "native_completeness",
        "SELECT ordered_on.month AS month, AGG(revenue) AS revenue, AGG(latest_order_at)"
        " >= ordered_on.month + INTERVAL '1' MONTH - INTERVAL '1' DAY AS is_complete"
        " FROM native_orders GROUP BY ALL",
        ("month",),
        """select month, revenue,
          latest_order_at >= month + interval 1 month - interval 1 day as is_complete
        from (
          select date_trunc('month', ordered_at) as month, sum(order_total) as revenue,
            max(ordered_at) as latest_order_at
          from orders group by all
        )""",
    ),
]
CASES += NATIVE_CASES

# MetricFlow SQL models, compared by their built tables: name -> keys.
MODELS = {
    "mf_order_metrics": ("metric_time__day",),
    "mf_revenue_metrics": ("metric_time__day",),
    "mf_customer_order_metrics": ("customer",),
}

# The error of a case that doesn't apply to an engine, e.g. a dbt model for the readonly user.
SKIPPED = "skipped"
# A query's rows, each a mapping of column to value, or the error it failed with.
Rows = list[dict[str, str | None]]
Result = tuple[Rows | None, str | None]


def run(
    command: Sequence[str], target: str, target_path: Path
) -> subprocess.CompletedProcess[str]:
    # Each process parses into its own target path, so they run concurrently.
    env = {**os.environ, "DBT_TARGET_PATH": str(target_path)}
    return subprocess.run(
        [*command, "--target", target],
        check=False,
        cwd=PROJECT_DIR,
        env=env,
        capture_output=True,
        text=True,
    )


def error_of(output: str) -> str:
    """The most telling line of a failed command's output, e.g. the database's exception."""
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    for marker in ("DB::Exception", "MetricFlow:", "Error", "error"):
        for line in lines:
            if marker in line:
                return re.sub(r"\s+", " ", line)[:300]
    return " ".join(lines[-3:])[:300]


def parse_table(output: str) -> Rows:
    """Rows of the aligned table `dbtsl query` prints, e.g. `plan | revenue`, `-----+---`, ..."""
    lines = output.splitlines()
    header = next(
        i for i in range(len(lines) - 1) if re.fullmatch(r"[-+]+", lines[i + 1])
    )
    columns = [column.strip() for column in lines[header].split(" | ")]
    rows = []
    for line in lines[header + 2 :]:
        if ROW_COUNT.match(line):
            break
        values = [value.strip() for value in line.split(" | ")]
        values += [""] * (len(columns) - len(values))
        rows.append({c: None if v == "NULL" else v for c, v in zip(columns, values)})
    return rows


def query(case: Case, engine: Engine, temp_dir: Path, sql_dir: Path | None) -> Result:
    target_path = temp_dir / f"{engine.target}-{engine.readonly_user}-{case.name}"
    if engine.readonly_user is not None:
        return query_as(case, engine, target_path)
    result = run(
        [*engine.semantic_layer("query"), "--local", "--dialect", DIALECT, case.sql],
        engine.target,
        target_path,
    )
    if sql_dir is not None:
        explain = run(
            [
                *engine.semantic_layer("explain"),
                "--local",
                "--dialect",
                DIALECT,
                case.sql,
            ],
            engine.target,
            target_path,
        )
        (sql_dir / f"{case.name}.{engine.target}.sql").write_text(
            explain.stdout or explain.stderr
        )
    if result.returncode != 0:
        return None, error_of(result.stdout + result.stderr)
    return parse_table(result.stdout), None


def query_as(case: Case, engine: Engine, target_path: Path) -> Result:
    """Compiles `case` for `engine`'s target, and runs it over HTTP as its readonly user."""
    explain = run(
        [*engine.semantic_layer("explain"), "--local", "--dialect", DIALECT, case.sql],
        engine.target,
        target_path,
    )
    if explain.returncode != 0:
        return None, error_of(explain.stdout + explain.stderr)
    # dbt v2 prints `Waiting for lease on ...` to stdout while another process holds its packages.
    compiled = "\n".join(
        line
        for line in explain.stdout.splitlines()
        if not line.startswith("Waiting for lease")
    )
    # A FORMAT clause, as a readonly=1 user can't set `default_format`.
    sql = compiled.strip() + "\nFORMAT JSON"
    url = READONLY_URL + "?" + urllib.parse.urlencode({"user": engine.readonly_user})
    try:
        with urllib.request.urlopen(
            urllib.request.Request(url, data=sql.encode())
        ) as response:
            data = json.load(response)["data"]
    except urllib.error.HTTPError as error:
        return None, error_of(error.read().decode())
    return [
        {k: None if v is None else str(v) for k, v in row.items()} for row in data
    ], None


def read_model(model: str, engine: Engine, temp_dir: Path) -> Result:
    if engine.readonly_user is not None:
        return None, SKIPPED
    command = [
        engine.dbt(), "show", "--quiet", "--output", "json", "--limit", "-1",
        "--inline", f"select * from {{{{ ref('{model}') }}}}",
    ]  # fmt: skip
    result = run(command, engine.target, temp_dir / f"{engine.target}-{model}")
    if result.returncode != 0:
        return None, error_of(result.stdout + result.stderr)
    # dbt v1 prints `{"show": [...]}`, dbt v2 the rows alone, e.g. `[{"a": 1}]`.
    start = min(i for i in (result.stdout.find("{"), result.stdout.find("[")) if i >= 0)
    shown, _ = json.JSONDecoder().raw_decode(result.stdout[start:])
    if not isinstance(shown, list):
        shown = shown["show"]
    return [
        {k: None if v is None else str(v) for k, v in row.items()} for row in shown
    ], None


def run_engine(
    engine: Engine, jobs: dict[str, Callable[[Engine, Path], Result]], temp_dir: Path
) -> dict[str, Result]:
    with ThreadPoolExecutor(max_workers=engine.workers) as pool:
        futures = {
            name: pool.submit(job, engine, temp_dir) for name, job in jobs.items()
        }
        return {name: future.result() for name, future in futures.items()}


def normalize(value: str | None) -> float | str | None:
    # An empty string isn't NULL, e.g. ClickHouse's default for a String a LEFT JOIN didn't match.
    if value is None or value in ("nan", "NaN", "inf", "-inf"):
        return None if value is None else value.lower()
    if value in ("True", "true"):
        return 1.0
    if value in ("False", "false"):
        return 0.0
    try:
        return float(value)
    except ValueError:
        pass
    if DATE.match(value):
        value = FRACTION_ZEROS.sub(
            r"\1", value.replace("T", " ").removesuffix("+00:00")
        )
        return value.removesuffix(".").removesuffix(" 00:00:00")
    return value


def equal(a: float | str | None, b: float | str | None) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=REL_TOL)
    return a == b


def compare(
    keys: tuple[str, ...], actual: Rows, expected: Rows, labels: tuple[str, str]
) -> list[str]:
    """Differences between the actual and expected rows, named by `labels`."""
    a_label, e_label = labels
    if actual and expected and list(actual[0]) != list(expected[0]):
        return [f"columns: {a_label}={list(actual[0])} {e_label}={list(expected[0])}"]
    a_rows = [{k: normalize(v) for k, v in row.items()} for row in actual]
    e_rows = [{k: normalize(v) for k, v in row.items()} for row in expected]
    if keys:
        a_map = {tuple(r[k] for k in keys): r for r in a_rows}
        e_map = {tuple(r[k] for k in keys): r for r in e_rows}
        diffs = [
            f"{k}: only in {a_label}"
            for k in sorted(a_map.keys() - e_map.keys(), key=str)
        ]
        diffs += [
            f"{k}: only in {e_label}"
            for k in sorted(e_map.keys() - a_map.keys(), key=str)
        ]
        if diffs:
            return diffs
        pairs = [
            (k, a_map[k], e_map[k])
            for k in sorted(a_map.keys() & e_map.keys(), key=str)
        ]
    else:
        if len(a_rows) != len(e_rows):
            return [f"row count: {a_label}={len(a_rows)} {e_label}={len(e_rows)}"]
        pairs = [(i, a, e) for i, (a, e) in enumerate(zip(a_rows, e_rows))]
    return [
        f"{key} {column}: {a_label}={a[column]} {e_label}={e[column]}"
        for key, a, e in pairs
        for column in e
        if not equal(a[column], e[column])
    ]


def run_oracles(cases: Sequence[Case]) -> dict[str, Result]:
    """Each oracle's rows, on the `duckdb` target's file, read-only."""
    results: dict[str, Result] = {}
    with duckdb.connect(str(PROJECT_DIR / "jaffle_shop.duckdb"), read_only=True) as con:
        con.sql("USE jaffle_shop.jaffle_shop")
        for case in cases:
            if case.oracle is None:
                continue
            try:
                relation = con.sql(case.oracle)
                rows = [
                    dict(
                        zip(
                            relation.columns,
                            (None if v is None else str(v) for v in row),
                        )
                    )
                    for row in relation.fetchall()
                ]
                results[case.name] = (rows, None)
            except duckdb.Error as error:
                results[case.name] = (None, f"oracle: {error}")
    return results


def outcome(
    keys: tuple[str, ...], actual: Result, expected: Result, labels: tuple[str, str]
) -> tuple[str, list[str]]:
    """A case's status on one engine, e.g. PASS, and what's behind it."""
    (a_rows, a_error), (e_rows, e_error) = actual, expected
    a_label, e_label = labels
    if a_error == SKIPPED:
        return "SKIP", []
    if e_error:
        return "REF-ERROR", [f"{e_label}: {e_error}", f"{a_label}: {a_error or 'ran'}"]
    if a_error:
        return "ERROR", [a_error]
    diffs = compare(keys, a_rows or [], e_rows or [], labels)
    return ("DIFF", diffs) if diffs else ("PASS", [])


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("-k", help="only run cases whose name contains this substring")
    parser.add_argument(
        "--sql-dir", type=Path, help="also write each case's compiled SQL here"
    )
    parser.add_argument(
        "--dbt-v2", help="run ClickHouse's cases with this dbt v2 executable"
    )
    parser.add_argument(
        "--clickhouse-target",
        default="dev",
        help="the ClickHouse target, e.g. `cloud`; its join_use_nulls one is `<target>_join_use_nulls`",
    )
    args = parser.parse_args()
    if args.sql_dir is not None:
        args.sql_dir.mkdir(parents=True, exist_ok=True)

    cases = [case for case in CASES if not args.k or args.k in case.name]
    models = {
        name: keys for name, keys in MODELS.items() if not args.k or args.k in name
    }
    jobs: dict[str, Callable[[Engine, Path], Result]] = {
        case.name: lambda t, d, c=case: query(c, t, d, args.sql_dir) for case in cases
    }
    jobs |= {
        f"model:{name}": lambda t, d, m=name: read_model(m, t, d) for name in models
    }
    keys = {case.name: case.keys for case in cases} | {
        f"model:{m}": k for m, k in models.items()
    }

    # CLICKHOUSE's targets are `dev`'s, e.g. `dev_join_use_nulls` becomes `cloud_join_use_nulls`.
    clickhouse = {
        column: dataclasses.replace(
            engine,
            target=args.clickhouse_target + engine.target.removeprefix("dev"),
            dbt_v2=args.dbt_v2,
        )
        for column, engine in CLICKHOUSE.items()
        if engine.readonly_user is None or args.clickhouse_target == "dev"
    }
    engines = {"duckdb": REFERENCE, **clickhouse}
    with (
        tempfile.TemporaryDirectory() as temp_dir,
        ThreadPoolExecutor(len(engines)) as pool,
    ):
        futures = {
            c: pool.submit(run_engine, e, jobs, Path(temp_dir))
            for c, e in engines.items()
        }
        results = {column: future.result() for column, future in futures.items()}
    # After the dbt processes, which keep DuckDB's file open for writing.
    oracles = run_oracles(cases)

    width = max(len(name) for name in jobs)
    columns = [*clickhouse, "duckdb"]
    print(f"{'case'.ljust(width)}  " + "  ".join(c.ljust(14) for c in columns))
    details = []
    passed = 0
    for name in jobs:
        expected = oracles.get(name, results["duckdb"][name])
        statuses = []
        for column in columns:
            if column == "duckdb" and name not in oracles:
                statuses.append("-")
                continue
            labels = (
                "duckdb" if column == "duckdb" else "clickhouse",
                "oracle" if name in oracles else "duckdb",
            )
            status, notes = outcome(keys[name], results[column][name], expected, labels)
            statuses.append(status)
            if notes:
                details.append((name, column, notes))
        passed += statuses[0] == "PASS"
        print(f"{name.ljust(width)}  " + "  ".join(s.ljust(14) for s in statuses))

    print(f"\n{passed}/{len(jobs)} passed with ClickHouse's defaults\n")
    for name, column, notes in details:
        print(
            f"{name} [{column}]: "
            + (f"({len(notes)}) " if len(notes) > 1 else "")
            + notes[0]
        )
        for note in notes[1:3]:
            print(f"    {note}")
    sys.exit(0 if passed == len(jobs) else 1)


if __name__ == "__main__":
    main()
