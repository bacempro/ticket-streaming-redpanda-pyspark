FROM apache/spark:4.0.2-python3

USER root

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY spark_tickets_stream_export.py .
COPY check_parquet_exports.py .

# Writable directories for Spark outputs and Ivy cache
RUN mkdir -p /app \
    /opt/spark-data/exports \
    /opt/spark-data/checkpoints \
    /opt/spark/.ivy2 \
 && chmod -R 777 /app /opt/spark-data /opt/spark/.ivy2

ENV HOME=/opt/spark
ENV IVY_HOME=/opt/spark/.ivy2
ENV JAVA_TOOL_OPTIONS="-Duser.home=/opt/spark"

CMD ["sleep", "infinity"]