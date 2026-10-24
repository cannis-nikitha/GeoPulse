# GeoPulse: College Evaluation & 2-Minute Demonstration Script

## 1. Project Objective & Academic Context
**Title**: GeoPulse: Real-Time Spatial Big Data Analytics and Air Quality Intelligence  
**Dataset**: Kaggle Central Pollution Control Board (CPCB) Air Quality in India (2015–2020)  
**Core Technologies**: Python, Apache Spark (RDD, SQL, ML), Kafka & Spark Structured Streaming, HBase Wide-Column Storage Architecture, Geospatial Haversine Models, Streamlit.

---

## 2. Two-Minute Live Demonstration Script (Step-by-Step)

### Step 1: Open the Terminal & Run the Automated Pipeline (0:00 - 0:30)
1. Open PowerShell in the project directory.
2. Run the test suite:
   ```powershell
   python -m pytest tests/
   ```
   **Say to Evaluator**: *"Good morning/afternoon. Before showing the dashboard, we demonstrate our automated testing suite. Here, 17 unit and integration tests validate our CPCB physical range validation, composite-key deduplication, Haversine spherical distance models, HBase row-key reverse timestamps, and streaming schema validation."*

3. Run the ETL pipeline:
   ```powershell
   python run_etl.py
   ```
   **Say to Evaluator**: *"Our modular ETL pipeline cleans 29,531 daily records and generates clean Parquet and CSV files, alongside structured JSON event streams for our streaming replay layer."*

---

### Step 2: Launch & Navigate the Intelligence Hub (0:30 - 1:15)
1. Launch the Streamlit application:
   ```powershell
   python -m streamlit run app/streamlit_app.py
   ```
2. **Page 1: Executive Overview**:
   - Highlight the 5 KPI cards (29,531 observations, 26 cities, 2015–2020 timeline, national average AQI, and severe air pollution episodes).
   - Point to the multi-city boxplot showing regional AQI variations across Delhi, Patna, and Ahmedabad.
3. **Page 3: Spatial Intelligence**:
   - Show the national spatial map.
   - **Academic Honesty Point**: *"In the raw Kaggle dataset, `stations.csv` omits explicit GPS latitude/longitude. Rather than inventing fake station coordinates, we integrated authentic coordinates for the 26 Indian urban centers and implemented a true Haversine geodesic distance model to locate nearest monitoring stations."*
   - Test the live coordinate lookup box (e.g., input Noida coordinates: 28.53°N, 77.39°E -> dynamically finds Delhi, 19.8 km away).

---

### Step 3: Demonstrate Spark Analytics, Streaming, and HBase Architecture (1:15 - 2:00)
1. **Page 5: Predictive Analytics (Spark ML)**:
   - **Highlight**: *"For time-series forecasting, we strictly avoided random train/test splits that leak future atmospheric conditions. Using forward chronological separation (training on 2015–2018, testing on 2019–2020), our Spark ML Random Forest regressor achieves an R² of 0.860 and MAE of 30.08, decisively outperforming the persistence baseline."*
2. **Page 4: Streaming Monitor (Kafka/Spark Structured Streaming)**:
   - Show the streaming replay controls:
     ```powershell
     python src/streaming/kafka_producer.py --rate 10 --limit 50 --city Delhi
     python src/streaming/spark_streaming_consumer.py
     ```
   - Show how the consumer aggregates 1-hour tumbling windows with severe air quality alert flags.
3. **Page 7: Big Data Architecture & HBase Storage**:
   - Walk through the Mermaid architecture diagram: Ingestion -> Kafka -> Spark Structured Streaming -> HBase -> Streamlit.
   - Explain the HBase row-key design: `<City>#<9999999999999 - Epoch_MS>`. This reverse timestamp guarantees newest records sort first for time-series range queries without hot-spotting.

---

## 3. Anticipated Questions from Professors & Answers

### Q1: "Why did you use reverse timestamps in the HBase row key?"
> **Answer**: *"HBase stores rows in ascending lexicographical order based on the row key. In air quality intelligence, 95% of queries request the most recent readings. If we used standard timestamps, the newest records would append to the end of regions, causing hot-spotting. Inverting the timestamp (`MAX - epoch`) places the newest records first, enabling fast prefix and range scans with zero cluster re-indexing."*

### Q2: "Did you use random k-fold cross validation for Spark ML?"
> **Answer**: *"No, because air quality is a non-stationary time-series. Random splitting shuffles future observations into the training set, causing catastrophic data leakage and artificially inflated scores. We enforced strict forward chronological splitting: training exclusively on 2015 to 2018, and evaluating on unseen 2019 to 2020 data."*

### Q3: "Is Kafka and HBase running natively on Windows?"
> **Answer**: *"Our system provides full enterprise integration code: `docker-compose.yml` configures Zookeeper, Kafka, and HBase. Additionally, GeoPulse implements a resilient design: our diagnostic engine probes ports 9092 and 9090. When Docker is not active, the system cleanly displays 'NOT CONNECTED' or falls back to an active file-sink streaming buffer and mock HBase wide-column memory store, ensuring full operational integrity without pretending the external daemon is present."*
