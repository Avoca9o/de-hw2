FROM apache/airflow:3.4.1

COPY requirements.txt /tmp/requirements.txt
RUN uv venv /home/airflow/dbt-venv \
    && uv pip install --no-cache --python /home/airflow/dbt-venv/bin/python -r /tmp/requirements.txt
