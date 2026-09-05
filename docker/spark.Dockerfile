ARG PYTHON_IMAGE=python:3.11.14-slim-bookworm
FROM ${PYTHON_IMAGE}

ARG SPARK_VERSION=4.2.0
ARG LAB_UID=1000
ARG LAB_GID=1000

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    SPARK_HOME=/opt/spark \
    JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH}

RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        ca-certificates \
        curl \
        hostname \
        libgomp1 \
        libstdc++6 \
        openjdk-17-jdk-headless \
        procps \
        tini \
    && rm -rf /var/lib/apt/lists/* \
    && java_home="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" \
    && mkdir -p /opt/java \
    && ln -s "${java_home}" /opt/java/openjdk \
    && (getent group "${LAB_GID}" || groupadd --gid "${LAB_GID}" lab) \
    && (getent passwd "${LAB_UID}" || useradd --uid "${LAB_UID}" --gid "${LAB_GID}" --create-home --shell /bin/bash lab)

COPY requirements /tmp/requirements
RUN python -m pip install --no-cache-dir --requirement /tmp/requirements/spark.txt \
    && pyspark_home="$(python -c 'import pathlib, pyspark; print(pathlib.Path(pyspark.__file__).parent)')" \
    && ln -s "${pyspark_home}" /opt/spark \
    && test "$(python -c 'import pyspark; print(pyspark.__version__)')" = "${SPARK_VERSION}" \
    && rm -rf /tmp/requirements

WORKDIR /workspace
USER ${LAB_UID}:${LAB_GID}
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["sleep", "infinity"]
