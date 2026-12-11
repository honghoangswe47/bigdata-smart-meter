# Spark image for master, workers and the test runner.
# apache/spark + the repo's Python requirements, so executors can run the project's analytics code
# (the repo itself is bind-mounted at /opt/app and put on PYTHONPATH by compose.yaml).
ARG SPARK_IMAGE_TAG=3.5.9-scala2.12-java17-python3-ubuntu
FROM apache/spark:${SPARK_IMAGE_TAG}

USER root
COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt \
    && chmod 1777 /tmp

# HOME=/tmp lets the non-root spark user write the Ivy cache (connector jars) and pytest caches.
ENV PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    HOME=/tmp

USER spark
WORKDIR /opt/app
