FROM apache/airflow:2.10.5

USER airflow
COPY requirements-airflow.txt /opt/airflow/requirements-airflow.txt
# Pin Airflow so installing extra packages cannot upgrade or downgrade it.
RUN pip install --no-cache-dir "apache-airflow==2.10.5" -r /opt/airflow/requirements-airflow.txt \
    && pip check
