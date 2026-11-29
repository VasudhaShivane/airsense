-- Run in the BigQuery console (replace YOUR_PROJECT). These are the tables a BI tool
-- (Looker Studio, free) reads. Views keep business logic in ONE place.
CREATE OR REPLACE VIEW `YOUR_PROJECT.airsense.v_worst_cities_now` AS
SELECT city, state, aqi_pm25, aqi_category, risk_score, risk_level, observed_at
FROM `YOUR_PROJECT.airsense.gold_city_latest`
ORDER BY risk_score DESC;

CREATE OR REPLACE VIEW `YOUR_PROJECT.airsense.v_daily_alert_counts` AS
SELECT DATE(observed_at) AS day, city, severity, COUNT(*) AS alerts
FROM `YOUR_PROJECT.airsense.gold_alerts`
GROUP BY day, city, severity;

-- Ranking cities by how much their air worsened vs the previous window (window functions)
CREATE OR REPLACE VIEW `YOUR_PROJECT.airsense.v_pollution_momentum` AS
SELECT city, window_start, avg_pm2_5,
       avg_pm2_5 - LAG(avg_pm2_5) OVER (PARTITION BY city ORDER BY window_start) AS change_vs_prev_window
FROM `YOUR_PROJECT.airsense.gold_city_window_stats`;
