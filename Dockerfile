FROM python:3.11.18-slim AS runtime
ENV PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false PYTHONPATH=/app/src
WORKDIR /app
COPY pyproject.toml requirements.lock ./
RUN pip install --no-cache-dir -r requirements.lock
COPY src ./src
COPY dbt ./dbt
COPY config ./config
COPY dashboard ./dashboard
COPY tests ./tests
COPY scripts ./scripts
COPY airflow ./airflow
COPY compose.yaml ./
RUN pip install --no-deps --no-build-isolation -e .
ENTRYPOINT ["credit"]
CMD ["--help"]

# The isolated venv prevents Airflow's dependency constraints affecting dbt/sklearn.
FROM apache/airflow:2.10.5-python3.11 AS airflow
USER root
COPY --from=runtime /usr/local/lib/python3.11/site-packages /opt/pipeline-libs
COPY --from=runtime /app /app
RUN python -m venv /opt/pipeline-venv && \
    echo /opt/pipeline-libs > /opt/pipeline-venv/lib/python3.11/site-packages/pipeline.pth && \
    chown -R airflow:root /app /opt/pipeline-venv
USER airflow
ENV PYTHONPATH=/app/src PIPELINE_PYTHON=/opt/pipeline-venv/bin/python
