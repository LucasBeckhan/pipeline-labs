ARG MAVEN_IMAGE=maven:3.9.9-eclipse-temurin-17
ARG FLINK_IMAGE=flink:2.2.1-java17

FROM ${MAVEN_IMAGE} AS maven
FROM ${FLINK_IMAGE}

ARG FLINK_VERSION=2.2.1
ARG MAVEN_VERSION=3.9.9
ARG LAB_UID=1000
ARG LAB_GID=1000

USER root
# Flink's runtime base may contain only a JRE; copy the JDK as well so javac is
# available when this same image builds labs/flink with Maven.
COPY --from=maven /opt/java/openjdk /opt/java/openjdk
COPY --from=maven /usr/share/maven /usr/share/maven
RUN ln -s /usr/share/maven/bin/mvn /usr/local/bin/mvn \
    && javac --version \
    && mvn --version \
    && /opt/flink/bin/flink --version \
    && chmod -R a+rwX /opt/flink/conf /opt/flink/log \
    && (getent group "${LAB_GID}" || groupadd --gid "${LAB_GID}" lab) \
    && (getent passwd "${LAB_UID}" || useradd --uid "${LAB_UID}" --gid "${LAB_GID}" --create-home --shell /bin/bash lab)

ENV MAVEN_HOME=/usr/share/maven \
    MAVEN_CONFIG=/workspace/.cache/m2 \
    PATH=/usr/share/maven/bin:${PATH}

WORKDIR /workspace
USER ${LAB_UID}:${LAB_GID}
