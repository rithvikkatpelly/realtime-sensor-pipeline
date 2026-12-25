FROM spark:4.0.2-scala2.13-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir "psycopg[binary]==3.3.11" "pytest>=8,<10"
ENV SPARK_HOME=/opt/spark
# Makes "import pyspark" work with plain python3.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/app
