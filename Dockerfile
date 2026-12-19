FROM apache/airflow:2.10.5-python3.11

USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
USER airflow

COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root dbt /opt/airflow/project/dbt
COPY --chown=airflow:root src /opt/airflow/project/src
COPY --chown=airflow:root scripts /opt/airflow/project/scripts
COPY --chown=airflow:root tests /opt/airflow/project/tests
COPY --chown=airflow:root benchmarks /opt/airflow/project/benchmarks
COPY --chown=airflow:root sql /opt/airflow/project/sql
COPY --chown=airflow:root configs /opt/airflow/project/configs

ENV PYTHONPATH=/opt/airflow/project \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False \
    AIRFLOW__CORE__DEFAULT_TIMEZONE=UTC \
    AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False \
    EVIDENCE_DIR=/opt/airflow/evidence
WORKDIR /opt/airflow/project
