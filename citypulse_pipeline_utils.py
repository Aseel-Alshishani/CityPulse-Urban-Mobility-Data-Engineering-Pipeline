"""
Reusable functions for the CityPulse Airflow DAG.

"""
from __future__ import annotations

import json
import logging
import os
import zipfile
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Any

logger = logging.getLogger("citypulse")

LOCATIONS = [
    {"Location_ID": 1, "Location_Name": "Jersey City", "Country": "United States", "Latitude": 40.7178, "Longitude": -74.0431, "Timezone": "America/New_York"},
    {"Location_ID": 2, "Location_Name": "London", "Country": "United Kingdom", "Latitude": 51.5072, "Longitude": -0.1276, "Timezone": "Europe/London"},
    {"Location_ID": 3, "Location_Name": "Paris", "Country": "France", "Latitude": 48.8566, "Longitude": 2.3522, "Timezone": "Europe/Paris"},
]
START_DATE = "2024-01-01"
END_DATE = "2024-01-31"
MOBILITY_SOURCE = "https://s3.amazonaws.com/tripdata/JC-202401-citibike-tripdata.csv.zip"


def data_dir() -> Path:
    path = Path(os.getenv("CITYPULSE_DATA_DIR", "/tmp/citypulse_airflow"))
    path.mkdir(parents=True, exist_ok=True)
    return path


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def write_alert(alert_type: str, message: str, details: dict[str, Any] | None = None) -> Path:
    alerts_dir = data_dir() / "alerts"
    alerts_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "alert_type": alert_type,
        "message": message,
        "details": details or {},
    }
    path = alerts_dir / f"alert_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')}.json"
    write_json(path, payload)
    logger.warning("CITYPULSE ALERT: %s | %s | %s", alert_type, message, details or {})
    return path


def extract_weather() -> str:
    import pandas as pd
    import requests

    records = []
    url = "https://archive-api.open-meteo.com/v1/archive"
    for location in LOCATIONS:
        params = {
            "latitude": location["Latitude"],
            "longitude": location["Longitude"],
            "start_date": START_DATE,
            "end_date": END_DATE,
            "hourly": ["temperature_2m", "precipitation", "relative_humidity_2m", "wind_speed_10m"],
            "timezone": location["Timezone"],
            "temperature_unit": "celsius",
            "wind_speed_unit": "kmh",
            "precipitation_unit": "mm",
        }
        response = requests.get(url, params=params, timeout=(20, 90))
        response.raise_for_status()
        hourly = response.json().get("hourly")
        if not hourly or "time" not in hourly:
            raise ValueError(f"Open-Meteo returned no hourly data for {location['Location_Name']}")
        frame = pd.DataFrame({
            "Location_ID": location["Location_ID"],
            "Location_Name": location["Location_Name"],
            "Country": location["Country"],
            "Date": hourly["time"],
            "Temperature_Celsius": hourly["temperature_2m"],
            "Rainfall_mm": hourly["precipitation"],
            "Relative_Humidity_Percent": hourly["relative_humidity_2m"],
            "Wind_Speed_kmh": hourly["wind_speed_10m"],
        })
        records.append(frame)

    weather = pd.concat(records, ignore_index=True)
    output = data_dir() / "raw" / "weather_raw.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    weather.to_csv(output, index=False)
    logger.info("Extracted %s weather rows to %s", len(weather), output)
    return str(output)


def extract_mobility() -> str:
    import pandas as pd
    import requests

    response = requests.get(MOBILITY_SOURCE, timeout=(30, 180))
    response.raise_for_status()
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        csv_names = [name for name in archive.namelist() if name.lower().endswith(".csv")]
        if not csv_names:
            raise ValueError("Citi Bike archive did not contain a CSV file")
        frames = [pd.read_csv(archive.open(name), encoding="latin-1", dtype={"start_station_id": "string", "end_station_id": "string"}) for name in csv_names]
    mobility = pd.concat(frames, ignore_index=True)
    output = data_dir() / "raw" / "mobility_raw.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    mobility.to_csv(output, index=False)
    logger.info("Extracted %s mobility rows to %s", len(mobility), output)
    return str(output)


def validate_dataframes(weather, mobility) -> dict[str, int]:
    """Raise ValueError on missing required fields, invalid timestamps/ranges, or empty input."""
    required_weather = {
        "Location_ID", "Location_Name", "Country", "Date", "Temperature_Celsius",
        "Rainfall_mm", "Relative_Humidity_Percent", "Wind_Speed_kmh",
    }
    required_mobility = {"Ride_ID", "Date", "End_Date", "Start_Station_ID", "End_Station_ID"}
    missing_weather = sorted(required_weather - set(weather.columns))
    missing_mobility = sorted(required_mobility - set(mobility.columns))
    if missing_weather:
        raise ValueError(f"Weather dataset is missing required columns: {missing_weather}")
    if missing_mobility:
        raise ValueError(f"Mobility dataset is missing required columns: {missing_mobility}")
    if weather.empty or mobility.empty:
        raise ValueError("Weather and mobility datasets must both contain at least one row")

    weather_dates = __import__("pandas").to_datetime(weather["Date"], errors="coerce")
    mobility_dates = __import__("pandas").to_datetime(mobility["Date"], errors="coerce")
    if weather_dates.isna().any():
        raise ValueError(f"Weather contains {int(weather_dates.isna().sum())} invalid timestamps")
    if mobility_dates.isna().any():
        raise ValueError(f"Mobility contains {int(mobility_dates.isna().sum())} invalid timestamps")

    for col in ["Rainfall_mm", "Relative_Humidity_Percent", "Wind_Speed_kmh", "Temperature_Celsius"]:
        values = __import__("pandas").to_numeric(weather[col], errors="coerce")
        if values.isna().any():
            raise ValueError(f"Weather column {col} contains missing or non-numeric values")
    if (weather["Rainfall_mm"] < 0).any() or (weather["Wind_Speed_kmh"] < 0).any():
        raise ValueError("Weather rainfall and wind speed must not be negative")
    if not weather["Relative_Humidity_Percent"].between(0, 100).all():
        raise ValueError("Relative humidity must be between 0 and 100")
    if not weather["Temperature_Celsius"].between(-50, 60).all():
        raise ValueError("Temperature is outside the accepted range [-50, 60] Celsius")
    if mobility["Ride_ID"].isna().any() or mobility["Start_Station_ID"].isna().any() or mobility["End_Station_ID"].isna().any():
        raise ValueError("Mobility contains missing ride or station identifiers")
    return {"weather_rows": int(len(weather)), "mobility_rows": int(len(mobility))}


def transform_and_validate(weather_path: str, mobility_path: str) -> dict[str, str]:
    import pandas as pd

    try:
        weather = pd.read_csv(weather_path)
        mobility = pd.read_csv(mobility_path, dtype={"start_station_id": "string", "end_station_id": "string"})

        weather["Date"] = pd.to_datetime(weather["Date"], errors="coerce")
        numeric_weather = ["Temperature_Celsius", "Rainfall_mm", "Relative_Humidity_Percent", "Wind_Speed_kmh"]
        for column in numeric_weather:
            weather[column] = pd.to_numeric(weather[column], errors="coerce")
        weather = weather.drop_duplicates(subset=["Location_ID", "Date"])
        weather = weather.dropna(subset=["Date", *numeric_weather]).copy()
        weather = weather[
            weather["Rainfall_mm"].ge(0)
            & weather["Relative_Humidity_Percent"].between(0, 100)
            & weather["Wind_Speed_kmh"].ge(0)
            & weather["Temperature_Celsius"].between(-50, 60)
        ].copy()
        weather["Rainfall_Category"] = "No Rain"
        weather.loc[weather["Rainfall_mm"].gt(0), "Rainfall_Category"] = "Light Rain"
        weather.loc[weather["Rainfall_mm"].ge(2.5), "Rainfall_Category"] = "Moderate Rain"
        weather.loc[weather["Rainfall_mm"].ge(7.5), "Rainfall_Category"] = "Heavy Rain"
        weather["Heavy_Rain_Flag"] = weather["Rainfall_mm"].ge(7.5).astype(int)

        rename_map = {
            "ride_id": "Ride_ID", "started_at": "Date", "ended_at": "End_Date",
            "start_station_id": "Start_Station_ID", "start_station_name": "Start_Station_Name",
            "end_station_id": "End_Station_ID", "end_station_name": "End_Station_Name",
            "start_lat": "Start_Latitude", "start_lng": "Start_Longitude",
            "end_lat": "End_Latitude", "end_lng": "End_Longitude", "member_casual": "Member_Type",
        }
        mobility = mobility.rename(columns=rename_map)
        mobility["Date"] = pd.to_datetime(mobility["Date"], errors="coerce")
        mobility["End_Date"] = pd.to_datetime(mobility["End_Date"], errors="coerce")
        mobility = mobility.dropna(axis=1, how="all")
        mobility = mobility.drop_duplicates(subset=["Ride_ID"])
        mobility = mobility.dropna(subset=["Ride_ID", "Date", "End_Date", "Start_Station_ID", "End_Station_ID"]).copy()
        mobility["Trip_Duration_Minutes"] = (mobility["End_Date"] - mobility["Date"]).dt.total_seconds() / 60
        mobility = mobility[mobility["Trip_Duration_Minutes"].gt(0) & mobility["Trip_Duration_Minutes"].le(1440)].copy()
        mobility["Location_ID"] = 1
        mobility["Location_Name"] = "Jersey City"
        mobility["Country"] = "United States"
        mobility["Trip_Count"] = 1
        mobility["Hour"] = mobility["Date"].dt.hour
        mobility["Day_of_Week"] = mobility["Date"].dt.day_name()
        mobility["Month"] = mobility["Date"].dt.month
        mobility["Day_Type"] = mobility["Date"].dt.dayofweek.ge(5).map({True: "Weekend", False: "Weekday"})
        mobility["Hour_Date"] = mobility["Date"].dt.floor("h")

        start_locations = mobility[["Start_Station_ID", "Start_Station_Name", "Start_Latitude", "Start_Longitude"]].copy()
        start_locations.columns = ["Station_ID", "Station_Name", "Latitude", "Longitude"]
        end_locations = mobility[["End_Station_ID", "End_Station_Name", "End_Latitude", "End_Longitude"]].copy()
        end_locations.columns = ["Station_ID", "Station_Name", "Latitude", "Longitude"]
        locations = pd.concat([start_locations, end_locations], ignore_index=True)
        locations = locations.dropna(subset=["Station_ID"]).drop_duplicates(subset=["Station_ID"]).copy()
        locations["Station_ID"] = locations["Station_ID"].astype(str)
        locations["Location_ID"] = 1
        locations["Location_Name"] = "Jersey City"
        locations["Area_or_District"] = "Jersey City (city-wide)"
        locations["Transport_Mode"] = "Bicycle Sharing"

        # Validate the cleaned datasets before they are allowed into the warehouse.
        counts = validate_dataframes(weather, mobility)
        if locations.empty:
            raise ValueError("No station locations remain after cleaning")

        output_dir = data_dir() / "clean"
        output_dir.mkdir(parents=True, exist_ok=True)
        weather_out = output_dir / "weather_clean.csv"
        mobility_out = output_dir / "mobility_clean.csv"
        locations_out = output_dir / "mobility_locations_clean.csv"
        weather.to_csv(weather_out, index=False)
        mobility.to_csv(mobility_out, index=False)
        locations.to_csv(locations_out, index=False)
        write_json(output_dir / "validation_summary.json", {
            "status": "passed", "counts": counts,
            "mobility_location_rows": int(len(locations)),
            "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        })
        return {"weather": str(weather_out), "mobility": str(mobility_out), "locations": str(locations_out)}
    except Exception as exc:
        write_alert("DATA_QUALITY_FAILURE", str(exc), {"weather_path": weather_path, "mobility_path": mobility_path})
        raise


def database_engine():
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL

    required = ["CITYPULSE_DB_USER", "CITYPULSE_DB_PASSWORD"]
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise EnvironmentError(f"Missing database environment variables: {missing}")
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["CITYPULSE_DB_USER"],
        password=os.environ["CITYPULSE_DB_PASSWORD"],
        host=os.getenv("CITYPULSE_DB_HOST", "localhost"),
        port=int(os.getenv("CITYPULSE_DB_PORT", "5432")),
        database=os.getenv("CITYPULSE_DB_NAME", "CityPulse_Warehouse"),
    )
    return create_engine(url, pool_pre_ping=True, future=True)


def load_to_warehouse(paths: dict[str, str]) -> dict[str, int]:
    import pandas as pd
    from sqlalchemy import MetaData, Table, text
    from sqlalchemy.dialects.postgresql import insert

    weather = pd.read_csv(paths["weather"], parse_dates=["Date"])
    mobility = pd.read_csv(paths["mobility"], parse_dates=["Date", "End_Date", "Hour_Date"], dtype={"Start_Station_ID": "string", "End_Station_ID": "string"})
    locations = pd.read_csv(paths["locations"], dtype={"Station_ID": "string"})

    engine = database_engine()
    ddl = """
    CREATE TABLE IF NOT EXISTS mobility_locations (
        station_id VARCHAR(100) PRIMARY KEY, station_name TEXT,
        latitude DOUBLE PRECISION, longitude DOUBLE PRECISION,
        location_id INTEGER NOT NULL, location_name VARCHAR(100) NOT NULL,
        area_or_district VARCHAR(150), transport_mode VARCHAR(100) NOT NULL
    );
    CREATE TABLE IF NOT EXISTS weather_data (
        location_id INTEGER NOT NULL, location_name VARCHAR(100) NOT NULL,
        country VARCHAR(100) NOT NULL, date TIMESTAMP NOT NULL,
        temperature_celsius DOUBLE PRECISION,
        rainfall_mm DOUBLE PRECISION CHECK (rainfall_mm >= 0),
        relative_humidity_percent DOUBLE PRECISION CHECK (relative_humidity_percent BETWEEN 0 AND 100),
        wind_speed_kmh DOUBLE PRECISION CHECK (wind_speed_kmh >= 0),
        rainfall_category VARCHAR(50), heavy_rain_flag INTEGER CHECK (heavy_rain_flag IN (0, 1)),
        PRIMARY KEY (location_id, date)
    );
    CREATE TABLE IF NOT EXISTS mobility_trips (
        ride_id VARCHAR(100) PRIMARY KEY, rideable_type VARCHAR(100),
        date TIMESTAMP NOT NULL, end_date TIMESTAMP,
        start_station_id VARCHAR(100), start_station_name TEXT,
        end_station_id VARCHAR(100), end_station_name TEXT,
        start_latitude DOUBLE PRECISION, start_longitude DOUBLE PRECISION,
        end_latitude DOUBLE PRECISION, end_longitude DOUBLE PRECISION,
        member_type VARCHAR(50), location_id INTEGER NOT NULL,
        location_name VARCHAR(100) NOT NULL, country VARCHAR(100),
        trip_count INTEGER CHECK (trip_count >= 0),
        trip_duration_minutes DOUBLE PRECISION,
        hour INTEGER CHECK (hour BETWEEN 0 AND 23), day_of_week VARCHAR(20),
        month INTEGER CHECK (month BETWEEN 1 AND 12), day_type VARCHAR(20),
        hour_date TIMESTAMP,
        FOREIGN KEY (start_station_id) REFERENCES mobility_locations(station_id),
        FOREIGN KEY (end_station_id) REFERENCES mobility_locations(station_id)
    );
    """
    with engine.begin() as connection:
        for statement in ddl.split(";"):
            if statement.strip():
                connection.execute(text(statement))

    metadata = MetaData()
    weather_table = Table("weather_data", metadata, autoload_with=engine)
    locations_table = Table("mobility_locations", metadata, autoload_with=engine)
    trips_table = Table("mobility_trips", metadata, autoload_with=engine)

    def records_for(frame, mapping):
        frame = frame.rename(columns=mapping)
        frame = frame.astype(object).where(pd.notna(frame), None)
        return frame.to_dict(orient="records")

    location_records = records_for(locations, {
        "Station_ID": "station_id", "Station_Name": "station_name", "Latitude": "latitude", "Longitude": "longitude",
        "Location_ID": "location_id", "Location_Name": "location_name", "Area_or_District": "area_or_district", "Transport_Mode": "transport_mode",
    })
    weather_records = records_for(weather, {
        "Location_ID": "location_id", "Location_Name": "location_name", "Country": "country", "Date": "date",
        "Temperature_Celsius": "temperature_celsius", "Rainfall_mm": "rainfall_mm", "Relative_Humidity_Percent": "relative_humidity_percent",
        "Wind_Speed_kmh": "wind_speed_kmh", "Rainfall_Category": "rainfall_category", "Heavy_Rain_Flag": "heavy_rain_flag",
    })
    trip_mapping = {
        "Ride_ID": "ride_id", "Date": "date", "End_Date": "end_date", "Start_Station_ID": "start_station_id",
        "Start_Station_Name": "start_station_name", "End_Station_ID": "end_station_id", "End_Station_Name": "end_station_name",
        "Start_Latitude": "start_latitude", "Start_Longitude": "start_longitude", "End_Latitude": "end_latitude",
        "End_Longitude": "end_longitude", "Member_Type": "member_type", "Location_ID": "location_id",
        "Location_Name": "location_name", "Country": "country", "Trip_Count": "trip_count",
        "Trip_Duration_Minutes": "trip_duration_minutes", "Hour": "hour", "Day_of_Week": "day_of_week",
        "Month": "month", "Day_Type": "day_type", "Hour_Date": "hour_date",
    }
    if "rideable_type" not in mobility.columns and "Rideable_Type" in mobility.columns:
        trip_mapping["Rideable_Type"] = "rideable_type"
    trip_records = records_for(mobility, trip_mapping)

    def upsert(table, records, conflict_columns):
        if not records:
            raise ValueError(f"Refusing to load zero rows into {table.name}")
        statement = insert(table).on_conflict_do_nothing(index_elements=conflict_columns)
        with engine.begin() as connection:
            for offset in range(0, len(records), 500):
                connection.execute(statement, records[offset:offset + 500])

    # Parent station records must exist before trips because of foreign keys.
    upsert(locations_table, location_records, ["station_id"])
    upsert(weather_table, weather_records, ["location_id", "date"])
    upsert(trips_table, trip_records, ["ride_id"])

    with engine.connect() as connection:
        counts = {
            "weather_rows_in_warehouse": int(connection.execute(text("SELECT COUNT(*) FROM weather_data")).scalar_one()),
            "mobility_rows_in_warehouse": int(connection.execute(text("SELECT COUNT(*) FROM mobility_trips")).scalar_one()),
            "location_rows_in_warehouse": int(connection.execute(text("SELECT COUNT(*) FROM mobility_locations")).scalar_one()),
        }
    engine.dispose()
    logger.info("Warehouse load completed idempotently: %s", counts)
    return counts


def generate_insights() -> str:
    import pandas as pd
    from sqlalchemy import text

    engine = database_engine()
    queries = {
        "query_1_station_hour_demand": """
            SELECT l.location_name, l.station_id, COALESCE(l.station_name, 'Unknown station') AS station_name,
                   EXTRACT(HOUR FROM hourly.hour_date)::INTEGER AS hour_of_day,
                   ROUND(AVG(hourly.trip_count)::NUMERIC, 2) AS average_trips_per_active_hour,
                   SUM(hourly.trip_count) AS total_trips
            FROM mobility_locations l
            JOIN (SELECT start_station_id, date_trunc('hour', date) AS hour_date, COUNT(*) AS trip_count
                  FROM mobility_trips GROUP BY start_station_id, date_trunc('hour', date)) hourly
              ON hourly.start_station_id = l.station_id
            GROUP BY l.location_name, l.station_id, l.station_name, EXTRACT(HOUR FROM hourly.hour_date)
            ORDER BY average_trips_per_active_hour DESC, total_trips DESC LIMIT 15
        """,
        "query_2_rainfall_comparison": """
            WITH hourly_weather AS (
              SELECT location_id, date_trunc('hour', date) AS hour_date, MAX(rainfall_mm) AS rainfall_mm
              FROM weather_data GROUP BY location_id, date_trunc('hour', date)
            ), hourly_mobility AS (
              SELECT location_id, date_trunc('hour', date) AS hour_date, COUNT(*) AS trip_count
              FROM mobility_trips GROUP BY location_id, date_trunc('hour', date)
            )
            SELECT CASE WHEN w.rainfall_mm > 0 THEN 'Rainy' ELSE 'Non-rainy' END AS weather_group,
                   COUNT(*) AS number_of_hours,
                   ROUND(AVG(COALESCE(m.trip_count, 0))::NUMERIC, 2) AS average_trips_per_hour,
                   SUM(COALESCE(m.trip_count, 0)) AS total_trips
            FROM hourly_weather w LEFT JOIN hourly_mobility m
              ON m.location_id = w.location_id AND m.hour_date = w.hour_date
            WHERE w.location_id = 1 AND w.rainfall_mm IS NOT NULL
            GROUP BY CASE WHEN w.rainfall_mm > 0 THEN 'Rainy' ELSE 'Non-rainy' END
            ORDER BY weather_group
        """,
        "query_3_weekday_weekend": """
            SELECT l.area_or_district, l.transport_mode, l.station_id,
                   COALESCE(l.station_name, 'Unknown station') AS station_name,
                   CASE WHEN EXTRACT(ISODOW FROM t.date) IN (6, 7) THEN 'Weekend' ELSE 'Weekday' END AS day_type,
                   ROUND(COUNT(*)::NUMERIC / COUNT(DISTINCT t.date::DATE), 2) AS average_trips_per_active_day,
                   COUNT(*) AS total_trips
            FROM mobility_trips t JOIN mobility_locations l ON l.station_id = t.start_station_id
            GROUP BY l.area_or_district, l.transport_mode, l.station_id, l.station_name,
                     CASE WHEN EXTRACT(ISODOW FROM t.date) IN (6, 7) THEN 'Weekend' ELSE 'Weekday' END
            ORDER BY l.station_id, day_type
        """,
    }
    output_dir = data_dir() / "reports"
    output_dir.mkdir(parents=True, exist_ok=True)
    report_files = {}
    try:
        for name, sql in queries.items():
            frame = pd.read_sql_query(text(sql), engine)
            output = output_dir / f"{name}.csv"
            frame.to_csv(output, index=False)
            report_files[name] = str(output)

        hourly = pd.read_sql_query(text("SELECT date_trunc('hour', date) AS hour_date, COUNT(*) AS trip_count FROM mobility_trips GROUP BY 1"), engine)
        if not hourly.empty:
            threshold = float(hourly["trip_count"].quantile(0.90))
            peak = int(hourly["trip_count"].max())
            if peak > threshold:
                write_alert("HIGH_DEMAND", "Hourly mobility demand exceeded the 90th-percentile reference threshold.", {"threshold_90th_percentile": threshold, "maximum_hourly_trips": peak})
        write_json(output_dir / "report_manifest.json", {"reports": report_files, "generated_at_utc": datetime.now(timezone.utc).isoformat()})
        return str(output_dir / "report_manifest.json")
    finally:
        engine.dispose()


def train_demand_model() -> str:
    import joblib
    import pandas as pd
    from sqlalchemy import text
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    sql = """
    WITH hourly_mobility AS (
      SELECT location_id, date_trunc('hour', date) AS hour_date, COUNT(*) AS trip_count
      FROM mobility_trips GROUP BY location_id, date_trunc('hour', date)
    )
    SELECT w.location_id, date_trunc('hour', w.date) AS hour_date,
           COALESCE(m.trip_count, 0)::INTEGER AS trip_count,
           EXTRACT(HOUR FROM w.date)::INTEGER AS hour,
           EXTRACT(ISODOW FROM w.date)::INTEGER AS day_of_week,
           EXTRACT(MONTH FROM w.date)::INTEGER AS month,
           CASE WHEN EXTRACT(ISODOW FROM w.date) IN (6, 7) THEN 1 ELSE 0 END AS is_weekend,
           p.temperature_celsius AS previous_temperature_celsius,
           p.rainfall_mm AS previous_rainfall_mm,
           p.relative_humidity_percent AS previous_relative_humidity_percent,
           p.wind_speed_kmh AS previous_wind_speed_kmh
    FROM weather_data w
    JOIN (SELECT DISTINCT location_id FROM mobility_trips) ids ON ids.location_id = w.location_id
    LEFT JOIN hourly_mobility m ON m.location_id = w.location_id AND m.hour_date = date_trunc('hour', w.date)
    LEFT JOIN weather_data p ON p.location_id = w.location_id
      AND date_trunc('hour', p.date) = date_trunc('hour', w.date) - INTERVAL '1 hour'
    WHERE w.location_id = 1
    ORDER BY w.date
    """
    engine = database_engine()
    try:
        frame = pd.read_sql_query(text(sql), engine)
    finally:
        engine.dispose()
    frame["hour_date"] = pd.to_datetime(frame["hour_date"])
    frame = frame.sort_values("hour_date").reset_index(drop=True)
    if len(frame) < 20:
        raise ValueError(f"Not enough hourly rows to train a model: {len(frame)}")

    features = ["hour", "day_of_week", "month", "is_weekend", "previous_temperature_celsius", "previous_rainfall_mm", "previous_relative_humidity_percent", "previous_wind_speed_kmh"]
    split = int(len(frame) * 0.80)
    train, test = frame.iloc[:split].copy(), frame.iloc[split:].copy()
    if train.empty or test.empty:
        raise ValueError("Chronological train/test split produced an empty partition")
    threshold = float(train["trip_count"].quantile(0.75))
    y_train = (train["trip_count"] >= threshold).astype(int)
    y_test = (test["trip_count"] >= threshold).astype(int)
    if y_train.nunique() < 2:
        raise ValueError("Training target has only one class; cannot fit Logistic Regression")
    model = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),
        ("classifier", LogisticRegression(max_iter=1000, class_weight="balanced", random_state=42)),
    ])
    model.fit(train[features], y_train)
    predictions = model.predict(test[features])
    metrics = {
        "accuracy": float(accuracy_score(y_test, predictions)),
        "precision": float(precision_score(y_test, predictions, zero_division=0)),
        "recall": float(recall_score(y_test, predictions, zero_division=0)),
        "f1_score": float(f1_score(y_test, predictions, zero_division=0)),
        "high_demand_threshold_trips_per_hour": threshold,
        "training_rows": int(len(train)), "testing_rows": int(len(test)),
        "feature_columns": features,
    }
    model_dir = data_dir() / "models"
    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = model_dir / "citypulse_demand_model.joblib"
    joblib.dump({"model": model, "features": features, "high_demand_threshold": threshold}, model_path)
    write_json(model_dir / "model_metrics.json", metrics)
    logger.info("Demand model saved to %s; metrics=%s", model_path, metrics)
    return str(model_path)


def record_validation_failure_demo() -> str:
    """Demonstrate that a missing required field is detected and recorded as an alert."""
    import pandas as pd

    deliberately_invalid_weather = pd.DataFrame({"Location_ID": [1], "Date": ["not-a-date"]})
    deliberately_invalid_mobility = pd.DataFrame({"Ride_ID": ["demo-1"]})
    try:
        validate_dataframes(deliberately_invalid_weather, deliberately_invalid_mobility)
    except ValueError as exc:
        path = write_alert("VALIDATION_FAILURE_DEMO", "Expected validation failure was detected successfully.", {"captured_error": str(exc)})
        logger.info("Validation failure demonstration passed; alert saved to %s", path)
        return str(path)
    raise AssertionError("Validation failure demonstration failed: invalid sample was accepted")


def task_failure_alert(context: dict[str, Any]) -> None:
    task_instance = context.get("task_instance")
    task_id = getattr(task_instance, "task_id", "unknown_task")
    exception = context.get("exception")
    write_alert("AIRFLOW_TASK_FAILURE", f"Airflow task {task_id} failed after retries or execution failure.", {"task_id": task_id, "exception": str(exception)})
