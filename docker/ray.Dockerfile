ARG PYTHON_IMAGE=python:3.11.14-slim-bookworm
FROM ${PYTHON_IMAGE}

ARG RAY_VERSION=2.58.0
ARG LAB_UID=1000
ARG LAB_GID=1000

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace \
    RAY_USAGE_STATS_ENABLED=0

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl libstdc++6 libgomp1 procps tini \
    && rm -rf /var/lib/apt/lists/* \
    && (getent group "${LAB_GID}" || groupadd --gid "${LAB_GID}" lab) \
    && (getent passwd "${LAB_UID}" || useradd --uid "${LAB_UID}" --gid "${LAB_GID}" --create-home --shell /bin/bash lab)

COPY requirements /tmp/requirements
RUN python -m pip install --no-cache-dir --requirement /tmp/requirements/ray.txt \
    && test "$(python -c 'import ray; print(ray.__version__)')" = "${RAY_VERSION}" \
    && rm -rf /tmp/requirements

WORKDIR /workspace
USER ${LAB_UID}:${LAB_GID}
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["sleep", "infinity"]
