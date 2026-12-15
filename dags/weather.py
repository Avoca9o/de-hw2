import json
import logging
import os
import time
from hashlib import sha256
from pathlib import Path
from urllib.parse import quote

import requests
from airflow.sdk import DAG, Param, task


def get_json(endpoint, **params):
    url = f"https://api.openweathermap.org/{endpoint}"
    params["appid"] = os.environ["OPENWEATHER_API_KEY"]
    for attempt in range(2):
        try:
            response = requests.get(url, params=params, timeout=30)
            if response.status_code in (401, 403):
                raise RuntimeError("OpenWeatherMap отклонил API-ключ")
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            status = exc.response.status_code if exc.response is not None else type(exc).__name__
            if attempt:
                raise RuntimeError(f"Ошибка OpenWeatherMap: {endpoint}, {status}") from None
            logging.warning("Повтор запроса к %s (%s)", endpoint, status)
            time.sleep(1)


with DAG(
    "weather",
    schedule=None,
    max_active_runs=1,
    params={
        "cities": Param(
            ["Tokyo", "Paris", "London"],
            type="array", minItems=1, items={"type": "string", "pattern": r"\S"},
        )
    },
):
    @task
    def extract(params, run_id):
        observations = []
        for city in params["cities"]:
            matches = get_json("geo/1.0/direct", q=city, limit=1)
            if not matches or not isinstance(matches, list):
                logging.warning("Не найдены координаты для %s", city)
                continue

            lat, lon = matches[0]["lat"], matches[0]["lon"]
            payload = get_json("data/2.5/weather", lat=lat, lon=lon, units="metric", lang="en")
            if not isinstance(payload, dict) or not payload.get("main"):
                logging.warning("Нет погоды для %s", city)
                continue

            main = payload["main"]
            observations.append({
                "city": city,
                "lat": lat,
                "lon": lon,
                "dt": payload.get("dt"),
                "temp": main.get("temp"),
                "feels_like": main.get("feels_like"),
                "pressure": main.get("pressure"),
                "humidity": main.get("humidity"),
                "clouds": (payload.get("clouds") or {}).get("all"),
                "wind_speed": (payload.get("wind") or {}).get("speed"),
                "weather": payload.get("weather"),
            })

        if not observations:
            raise RuntimeError("Не удалось получить погоду ни для одного города")

        path = Path("/opt/airflow/data") / f"weather_{quote(run_id, safe='')}.json"
        path.write_text(json.dumps(observations, ensure_ascii=False, indent=2), encoding="utf-8")
        return str(path)

    @task
    def load_stg(path):
        import psycopg

        raw = Path(path).read_bytes()
        batch_id = sha256(raw).hexdigest()
        with psycopg.connect(
            host="postgres", dbname="weather", user="weather",
            password=os.environ["POSTGRES_PASSWORD"],
        ) as conn:
            result = conn.execute(
                """
                INSERT INTO stg.weather (batch_id, row_num, payload)
                SELECT %s, ordinality, value
                FROM jsonb_array_elements(%s::jsonb) WITH ORDINALITY
                ON CONFLICT DO NOTHING
                """,
                (batch_id, raw.decode("utf-8")),
            )
            logging.info("Пакет %s, добавлено строк: %s", batch_id, result.rowcount)

    @task.bash(do_xcom_push=False)
    def load_ods():
        return """
        cd /opt/airflow/dbt &&
        source /home/airflow/dbt-venv/bin/activate &&
        dbt test && dbt run
        """

    load_stg(extract()) >> load_ods()
