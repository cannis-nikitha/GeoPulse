-- Precomputed analytical aggregates (refresh: python -m src.analytics.views).
-- Coverage rule: the incident series covers the full loaded period, so a borough-day / NTA-month with
-- no incident is a CONFIRMED ZERO. Weather, congestion and pollution can be missing; missing stays NULL
-- and every metric carries its own observation count.

DROP MATERIALIZED VIEW IF EXISTS mv_borough_day_panel;
CREATE MATERIALIZED VIEW mv_borough_day_panel AS
WITH bounds AS (SELECT min(occurred_at_local)::date AS d0, max(occurred_at_local)::date AS d1 FROM incidents),
grid AS (SELECT b.name AS borough, d::date AS day
         FROM areas b, bounds, generate_series(bounds.d0, bounds.d1, interval '1 day') d
         WHERE b.area_type = 'borough'),
inc AS (SELECT borough, occurred_at_local::date AS day, count(*) AS incidents,
               count(*) FILTER (WHERE severity <> 'property_damage') AS casualty_incidents,
               count(*) FILTER (WHERE severity = 'fatal') AS fatal_incidents
        FROM incidents WHERE borough IS NOT NULL GROUP BY 1, 2),
wx AS (SELECT place AS borough, observed_at_local::date AS day, sum(precipitation_mm) AS precip_mm,
              avg(temperature_c) AS temp_c, sum(snowfall_cm) AS snow_cm, count(*) AS weather_hours
       FROM weather_hourly GROUP BY 1, 2),
cg AS (SELECT borough, hour_local::date AS day, avg(avg_speed_kmh) AS speed_kmh, count(*) AS speed_hours
       FROM congestion_borough_hourly GROUP BY 1, 2),
aq AS (SELECT s.borough, h.observed_at_local::date AS day,
              avg(h.value) FILTER (WHERE h.parameter = 'pm25') AS pm25,
              count(*) FILTER (WHERE h.parameter = 'pm25') AS pm25_hours,
              avg(h.value) FILTER (WHERE h.parameter = 'no2') AS no2_ppb,
              count(*) FILTER (WHERE h.parameter = 'no2') AS no2_hours
       FROM aq_hourly h JOIN aq_stations s USING (station_id) GROUP BY 1, 2)
SELECT g.borough, g.day, extract(isodow FROM g.day)::int AS dow,
       coalesce(inc.incidents, 0) AS incidents, coalesce(inc.casualty_incidents, 0) AS casualty_incidents,
       coalesce(inc.fatal_incidents, 0) AS fatal_incidents,
       wx.precip_mm, wx.temp_c, wx.snow_cm, wx.weather_hours,
       cg.speed_kmh, cg.speed_hours, aq.pm25, aq.pm25_hours, aq.no2_ppb, aq.no2_hours
FROM grid g LEFT JOIN inc USING (borough, day) LEFT JOIN wx USING (borough, day)
LEFT JOIN cg USING (borough, day) LEFT JOIN aq USING (borough, day);
CREATE UNIQUE INDEX ux_mv_borough_day ON mv_borough_day_panel (borough, day);

DROP MATERIALIZED VIEW IF EXISTS mv_nta_month;
CREATE MATERIALIZED VIEW mv_nta_month AS
WITH bounds AS (SELECT date_trunc('month', min(occurred_at_local)) AS m0,
                       date_trunc('month', max(occurred_at_local)) AS m1 FROM incidents),
grid AS (SELECT a.area_id, a.name, a.borough, a.area_km2, m::date AS month
         FROM areas a, bounds, generate_series(bounds.m0, bounds.m1, interval '1 month') m
         WHERE a.area_type = 'nta'),
inc AS (SELECT nta_id AS area_id, date_trunc('month', occurred_at_local)::date AS month, count(*) AS incidents,
               count(*) FILTER (WHERE severity <> 'property_damage') AS casualty_incidents
        FROM incidents WHERE nta_id IS NOT NULL GROUP BY 1, 2)
SELECT g.area_id, g.name, g.borough, g.area_km2, g.month,
       coalesce(inc.incidents, 0) AS incidents, coalesce(inc.casualty_incidents, 0) AS casualty_incidents
FROM grid g LEFT JOIN inc USING (area_id, month);
CREATE UNIQUE INDEX ux_mv_nta_month ON mv_nta_month (area_id, month);

DROP MATERIALIZED VIEW IF EXISTS mv_hour_weekday;
CREATE MATERIALIZED VIEW mv_hour_weekday AS
SELECT borough, extract(isodow FROM occurred_at_local)::int AS dow, extract(hour FROM occurred_at_local)::int AS hour,
       count(*) AS incidents, count(*) FILTER (WHERE severity <> 'property_damage') AS casualty_incidents
FROM incidents WHERE borough IS NOT NULL GROUP BY 1, 2, 3;
CREATE UNIQUE INDEX ux_mv_hour_weekday ON mv_hour_weekday (borough, dow, hour);
