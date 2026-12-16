-- The `revenue_metrics` saved query as a MetricFlow v2 SQL model, which replaces v1's exports.
{{ config(materialized='table', metricflow=true) }}

SELECT
  DATE_TRUNC('day', metric_time) AS metric_time__day,
  AGG(revenue) AS revenue,
  AGG(food_revenue) AS food_revenue,
  AGG(drink_revenue) AS drink_revenue
FROM legacy.metrics
GROUP BY ALL
