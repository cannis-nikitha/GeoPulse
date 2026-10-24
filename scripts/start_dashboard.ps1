# GeoPulse - launch the Streamlit dashboard at http://localhost:8501
Set-Location (Split-Path $PSScriptRoot -Parent)
python -m streamlit run app/streamlit_app.py --server.port 8501
