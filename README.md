# Airline Route Optimizer (dev)

## Prereqs
- Python 3.9/3.10
- Java (for Spark)
- Apache Spark installed (matching pyspark version)
- pip

## Setup
1. Create venv:
   python -m venv venv
   source venv/bin/activate   # on Windows: venv\Scripts\activate

2. Install deps:
   pip install -r requirements.txt

3. Put CSVs:
   - data/routes_200.csv (downloaded earlier)
   - data/airports.csv (provided above)

4. Set env var:
   export WEATHER_API_KEY="your_openweathermap_key"
   # on Windows use set

5. Run app:
   python app.py

6. Open browser:
   http://localhost:5000
   Spark UI is embedded at /spark-ui/ (proxied from Spark's UI port)

Notes:
- If Spark UI port 4040 is occupied, set SPARK_UI_PORT env var before running:
  export SPARK_UI_PORT=4041
