# GeoPulse: Two-Minute Demonstration Script

**Before the evaluation (about 5 minutes):** start Docker Desktop, then run these in PowerShell from the project root:

```powershell
docker compose --profile all up -d            # wait ~60 s for HBase
.\scripts\start_dashboard.ps1   # leave running; open http://localhost:8501
```

Optional rehearsal: `.\scripts\start_streaming.ps1 -Reset`, then `.\scripts\stop_streaming.ps1`.

---

## 0:00–0:20 Problem and data (Executive overview)
- "GeoPulse processes 3.4 million CPCB air-quality records from 2015–2020 across 26 cities and 110 stations."
- Point to the **Historical data** strip: "We separate the observation time, the app run time and the replay time.
  Nothing here is presented as live."
- Point to the KPIs, then hover over **Core completeness** to show the formula in the tooltip.

## 0:20–0:40 ETL and data quality (Data engineering & quality)
- Show the raw-file inventory: exact row counts, 0 duplicate keys, and "no coordinates in any file".
- Show the missing-value heatmap and the validation-failures table. "Implausible readings are nulled and counted,
  never zero-filled. Every row keeps its source file and line number."

## 0:40–1:00 Spatial (Spatial intelligence)
- "Cities are drawn at cited GeoNames reference points, not at invented station locations. Jorapokhar is
  deliberately left unmapped because the gazetteer match was 150 km off."
- Click Ahmedabad and run the **Nearest monitored cities** lookup (Haversine).

## 1:00–1:30 Streaming (Streaming operations)
- Turn on **Reset**, click **Start consumer**, wait ~20 s, then click **Start replay**.
- Point out: topic messages rising, broker acknowledgements, valid vs invalid events (injected malformed
  messages rejected with reasons), 1-hour windows aligned to IST, and rows written to HBase.
- "This is Spark Structured Streaming reading Kafka, with checkpoints and a watermark."

## 1:30–1:50 Spark ML (Predictive analytics)
- "Next-day AQI with pyspark.ml, a chronological split and no future leakage. RandomForest cuts MAE by 9.9% against
  persistence, but R² shows most of the signal is already in today's AQI." Then read one limitation.

## 1:50–2:00 Architecture and status
- **Big Data architecture**: every node's status badge comes from a real check, plus the requirement matrix.
- Close: "Tests: 70 on the host and 4 Spark tests in the container, all passing."

## If something is down
- Docker not running: the data pages still work. The Streaming and System status pages show **Unavailable** with
  setup steps, which is a good demonstration of honest status reporting.
- To show Spark from the terminal: `.\scripts\run_spark_jobs.ps1 rdd`, which runs in about 10 s.
