FROM apache/spark:3.5.1-python3
USER root
WORKDIR /app

# Pre-download Kafka connector and transitive JARs at image build time into
# /opt/spark/jars so the container starts 100% offline with zero Maven lookups.
RUN pip install --no-cache-dir redis==5.0.8 && \
    mkdir -p /tmp/ivy /checkpoints && \
    python3 -c "import pathlib; pathlib.Path('/tmp/resolve.py').write_text('print(\"kafka jars resolved\")\n')" && \
    /opt/spark/bin/spark-submit \
      --master local[1] \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      /tmp/resolve.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    ls /opt/spark/jars/*spark-sql-kafka*.jar && \
    rm -rf /tmp/ivy /tmp/resolve.py

COPY common /app/common
COPY streaming /app/streaming
ENV PYTHONPATH=/app \
    STREAM_DRIVER_MEMORY=2g

CMD ["/bin/sh", "-c", "/opt/spark/bin/spark-submit --driver-memory ${STREAM_DRIVER_MEMORY:-2g} /app/streaming/main.py"]
