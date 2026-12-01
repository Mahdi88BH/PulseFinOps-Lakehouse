-- Analytical queries used by the dashboards and exports.
-- Gold tables accumulate one snapshot per pipeline run, so always pin
-- window_ts to MAX(window_ts) unless you intentionally compare runs.

-- 1) Latest snapshot spend by GPU model.
SELECT gpu_model,
       round(sum(gpu_hours), 2) AS gpu_hours,
       round(sum(cost_usd), 2) AS cost_usd
FROM lakehouse.gold.finops_gpu_cost_attribution
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.finops_gpu_cost_attribution
)
GROUP BY gpu_model
ORDER BY cost_usd DESC;

-- 2) Spend by QoS and demand class (latest snapshot).
SELECT qos, demand_class,
       round(sum(cost_usd), 2) AS cost_usd
FROM lakehouse.gold.finops_gpu_cost_attribution
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.finops_gpu_cost_attribution
)
GROUP BY qos, demand_class
ORDER BY cost_usd DESC;

-- 3) Top 20 pods by cost (latest snapshot).
SELECT pod_name,
       round(sum(gpu_hours), 2) AS gpu_hours,
       round(sum(cost_usd), 2) AS cost_usd
FROM lakehouse.gold.finops_gpu_cost_attribution
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.finops_gpu_cost_attribution
)
GROUP BY pod_name
ORDER BY cost_usd DESC
LIMIT 20;

-- 4) No-double-count audit: SUM(share_factor) per pod must be 1.0.
SELECT pod_name,
       count(*) AS model_rows,
       round(sum(share_factor), 6) AS share_sum,
       round(sum(cost_usd), 2) AS cost_usd
FROM lakehouse.gold.finops_gpu_cost_attribution
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.finops_gpu_cost_attribution
)
GROUP BY pod_name
HAVING abs(sum(share_factor) - 1.0) > 1e-6;

-- 5) Eligibility summary by demand class (latest snapshot).
SELECT demand_class,
       count(*) AS pods,
       sum(CASE WHEN is_eligible THEN 1 ELSE 0 END) AS eligible_pods,
       round(avg(CASE WHEN is_eligible THEN 1.0 ELSE 0.0 END), 4)
         AS eligibility_rate
FROM lakehouse.gold.pod_scheduling_eligibility
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.pod_scheduling_eligibility
)
GROUP BY demand_class
ORDER BY pods DESC;

-- 6) Eligibility rate per allowed GPU model (bridge join).
SELECT b.gpu_model,
       count(*) AS pods,
       round(avg(CASE WHEN e.is_eligible THEN 1.0 ELSE 0.0 END), 4)
         AS eligibility_rate
FROM lakehouse.silver.bridge_pod_allowed_gpu_models b
JOIN lakehouse.gold.pod_scheduling_eligibility e
  ON b.pod_name = e.pod_name
WHERE e.window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.pod_scheduling_eligibility
)
GROUP BY b.gpu_model
ORDER BY b.gpu_model;

-- 7) Pool supply vs demand, latest snapshot.
SELECT gpu_model, total_nodes, total_gpu_capacity,
       pinned_demand_gpus, flexible_demand_gpus, utilization_ratio
FROM lakehouse.gold.gpu_pool_supply_vs_demand
WHERE window_ts = (
  SELECT max(window_ts) FROM lakehouse.gold.gpu_pool_supply_vs_demand
)
ORDER BY gpu_model;

-- 8) Queue wait percentiles by QoS (Silver, one row per pod).
SELECT qos,
       count(*) AS pods,
       percentile_approx(queue_wait_sec, 0.5) AS p50_queue_wait_sec,
       percentile_approx(queue_wait_sec, 0.95) AS p95_queue_wait_sec
FROM lakehouse.silver.fct_pods
GROUP BY qos
ORDER BY qos;
