@echo off
echo ===============================================================
echo   GeoPulse: Full Automated Big Data Pipeline Execution
echo ===============================================================

echo [1/5] Running Automated Test Suite...
python -m pytest tests\
if errorlevel 1 (
    echo [ERROR] Unit tests failed!
    pause
    exit /b 1
)

echo [2/5] Running Modular ETL Pipeline...
python run_etl.py

echo [3/5] Running Apache Spark RDD Demo...
python src\spark\spark_rdd_demo.py

echo [4/5] Running Apache Spark SQL Demo...
python src\spark\spark_sql_demo.py

echo [5/5] Running Apache Spark ML Predictive Experiment...
python src\spark\spark_ml_demo.py

echo.
echo ===============================================================
echo   All components executed successfully!
echo   Launching GeoPulse Streamlit Dashboard...
echo ===============================================================
python -m streamlit run app\streamlit_app.py
pause
