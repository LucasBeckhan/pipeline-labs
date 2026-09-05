ARG PYTHON_IMAGE=python:3.11.14-slim-bookworm
FROM ${PYTHON_IMAGE}

ARG LAB_UID=1000
ARG LAB_GID=1000

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates libstdc++6 libgomp1 tini \
    && rm -rf /var/lib/apt/lists/* \
    && (getent group "${LAB_GID}" || groupadd --gid "${LAB_GID}" lab) \
    && (getent passwd "${LAB_UID}" || useradd --uid "${LAB_UID}" --gid "${LAB_GID}" --create-home --shell /bin/bash lab)

COPY requirements /tmp/requirements
RUN python -m pip install --no-cache-dir --requirement /tmp/requirements/common.txt \
    && rm -rf /tmp/requirements

WORKDIR /workspace
USER ${LAB_UID}:${LAB_GID}
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["sleep", "infinity"]
