-- flink; UTC window_start supplied by canonical source
-- metric payment_success_rate version 2.1.0
WITH components AS (
 SELECT window_start, merchant_id, payment_method, country,
 SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS numerator,
 SUM(CASE WHEN status IN ('SUCCESS', 'FAILED', 'PENDING') THEN 1 ELSE 0 END) AS denominator
 FROM payment_attempts_canonical
 GROUP BY window_start, merchant_id, payment_method, country
)
SELECT window_start, merchant_id, payment_method, country, numerator, denominator,
 CASE WHEN denominator = 0 THEN NULL ELSE ROUND(CAST(numerator AS DECIMAL(30,8))*100 / denominator, 2) END AS metric_value
FROM components;
