# CityPulse

## Dataset and API Sources

- **Weather API:** [Open-Meteo Historical Weather API](https://archive-api.open-meteo.com/v1/archive) — hourly temperature, precipitation, relative humidity, and wind speed for Jersey City (USA), London (UK), and Paris (France).
- **Mobility dataset:** [Citi Bike System Data](https://citibikenyc.com/system-data) — [January 2024 Jersey City trip data](https://s3.amazonaws.com/tripdata/JC-202401-citibike-tripdata.csv.zip).

**Date range:** 1 January 2024 – 31 January 2024.

## Setup Instructions

1. Install Python, PostgreSQL, and Apache Airflow.
2. Create and activate a Python virtual environment.
3. Install the Python packages listed below.
4. Create the PostgreSQL database `CityPulse_Warehouse` (see Database Configuration).
5. Keep the project files together. The Airflow DAG file must be in the Airflow `dags` folder, and `citypulse_pipeline_utils.py` must be importable by the DAG (for example, place it in the same folder).
6. Configure the database environment variables before running the Airflow pipeline.

## Python Packages

Install the project packages:

```bash
pip install pandas requests sqlalchemy psycopg2-binary scikit-learn joblib
```

Apache Airflow is also required to run the DAG. Install it by following the [official Apache Airflow installation guide](https://airflow.apache.org/docs/apache-airflow/stable/installation/index.html).

## Database Configuration

Create the database in PostgreSQL:

```sql
CREATE DATABASE "CityPulse_Warehouse";
```

The notebook asks for the PostgreSQL username and password when connecting. The Airflow pipeline reads its connection settings from environment variables:

```bash
export CITYPULSE_DB_USER="your_postgresql_username"
export CITYPULSE_DB_PASSWORD="your_postgresql_password"
export CITYPULSE_DB_HOST="localhost"
export CITYPULSE_DB_PORT="5432"
export CITYPULSE_DB_NAME="CityPulse_Warehouse"
```

Replace the username and password with your local PostgreSQL credentials. Do not store credentials in the submitted code.

## How to Run the Pipeline

### Run the notebook

Open `citypulse_project.ipynb` in Jupyter Notebook or JupyterLab and run its cells in order.

### Run the Airflow pipeline

1. Place `citypulse_mobility_pipeline.py` and `citypulse_pipeline_utils.py` in the Airflow DAGs folder (or otherwise make the utility module importable).
2. Set the database environment variables listed above in the environment where Airflow runs.
3. Start Airflow using your configured installation. For a local standalone setup, run:

   ```bash
   airflow standalone
   ```

4. Open the Airflow web interface and find the DAG named `citypulse_mobility_pipeline`.
5. Trigger the DAG manually. It is configured with `schedule=None`.

The DAG extracts weather and mobility data, transforms and validates them, loads the PostgreSQL warehouse, and then runs the insights and demand-model tasks.
