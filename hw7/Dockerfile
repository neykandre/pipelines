FROM python:3.11-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DEFAULT_TIMEOUT=1000 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_PYTHON=python3

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jre-headless \
    bash \
    curl \
    git \
    procps \
    tini \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN JAVA_BIN="$(readlink -f /usr/bin/java)" \
    && JAVA_HOME_DIR="$(dirname "$(dirname "$JAVA_BIN")")" \
    && ln -s "$JAVA_HOME_DIR" /opt/java-home

ENV JAVA_HOME=/opt/java-home
ENV PATH="$JAVA_HOME/bin:$PATH"

RUN python -m pip install --upgrade pip setuptools wheel

# pyspark is large on PyPI (~300MB source archive), so use a long timeout and retries.
RUN pip install --retries 10 --default-timeout=1000 \
    pyspark==3.5.3

RUN pip install --retries 10 --default-timeout=1000 \
    delta-spark==3.3.2 \
    jupyterlab==4.4.1 \
    pandas==2.2.3 \
    pyarrow==20.0.0 \
    ipykernel==6.29.5

WORKDIR /workspace

EXPOSE 8888 4040

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash", "-lc", "jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --ServerApp.token='' --ServerApp.password='' --ServerApp.allow_origin='*' --ServerApp.disable_check_xsrf=True"]
