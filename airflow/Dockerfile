ARG AIRFLOW_IMAGE_VERSION=2.10.5
ARG PYTHON_IMAGE_VERSION=3.11

FROM apache/airflow:${AIRFLOW_IMAGE_VERSION}-python${PYTHON_IMAGE_VERSION}

ARG AIRFLOW_IMAGE_VERSION
ARG PYTHON_IMAGE_VERSION

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_IMAGE_VERSION}/constraints-${PYTHON_IMAGE_VERSION}.txt" \
    apache-airflow-providers-postgres \
    pandas \
    sqlalchemy
