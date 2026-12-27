FROM apache/spark:4.0.0
USER root
RUN python3 -m pip install --no-cache-dir --retries 10 --timeout 120 --target /opt/warehouse-deps \
    numpy==1.26.4 pandas==2.2.2 pyarrow==16.1.0 neo4j==5.28.1
RUN python3 -m pip install --no-cache-dir --retries 5 --timeout 120 --target /opt/warehouse-deps \
    vaderSentiment==3.3.2
ENV SPARK_HOME=/opt/spark
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/opt/warehouse-deps:/opt/spark/python:/app/python
WORKDIR /app
