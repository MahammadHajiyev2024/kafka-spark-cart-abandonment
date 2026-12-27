# Shared image for every Spark-side service: spark-master, spark-worker-1/2, producer,
# bronze_ingest, silver_gold_job, optimize_tables (selected via docker-compose `command:`).
#
# PySpark requires the driver and every executor to run an *identical* Python build. The base
# image ships Python 3.10.12, but this project targets 3.12. Rather than fight that version
# mismatch across driver/executor env vars, uv provisions its own standalone CPython 3.12 and
# every service built from this image shares that one interpreter by construction.
FROM apache/spark:4.1.4-python3

USER root
WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:0.11.26 /uv /usr/local/bin/uv

# uv runs as root during the build, so its managed CPython would otherwise land under /root
# (unreadable by the non-root `spark` user this image runs as). Keep it inside /app so the
# chown below covers it too.
ENV UV_PYTHON_INSTALL_DIR=/app/.uv-python

COPY pyproject.toml .python-version ./
RUN uv sync --no-install-project

COPY . .
RUN uv sync

# Pre-warm the Ivy cache for the Kafka connector + Delta Lake jars at build time instead of on
# first job run, so bronze_ingest/silver_gold_job don't depend on network access at startup.
RUN /opt/spark/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,io.delta:delta-spark_4.1_2.13:4.4.1 \
    --conf spark.jars.ivy=/opt/spark/.ivy2 \
    /opt/spark/examples/src/main/python/pi.py 2

ENV PYSPARK_PYTHON=/app/.venv/bin/python
ENV PYSPARK_DRIVER_PYTHON=/app/.venv/bin/python
ENV PATH="/app/.venv/bin:${PATH}"

# Created here so the named volume mounted on it inherits the spark user's ownership.
RUN mkdir -p /app/lakehouse && chown -R spark:spark /app /opt/spark/.ivy2
USER spark
