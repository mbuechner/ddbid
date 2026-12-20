# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
FROM docker.io/library/maven:3-amazoncorretto-25@sha256:cff2fcc05d57ecaab71da8db855afc92e7d7277f8e6491c2810d7dcc3f2761cd AS build

# The image sets a directory here, but mvnw passes this variable as CLI arguments.
ENV MAVEN_CONFIG=""
WORKDIR /workspace
COPY --chmod=0755 mvnw .
COPY .mvn .mvn
COPY pom.xml .
# Warm project dependencies without traversing plugin/report graphs. The broader
# dependency:go-offline goal can trip over stale npm WebJar version ranges.
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -ntp dependency:resolve
COPY src ./src
ARG SOURCE_DATE_EPOCH
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -ntp \
    ${SOURCE_DATE_EPOCH:+"-Dproject.build.outputTimestamp=$SOURCE_DATE_EPOCH"} verify

FROM docker.io/library/amazoncorretto:25@sha256:84b86f379f8e04caf7b1ddc5326411f5eac161dbcdd2b547de7023902be7f5a5

# The Corretto 25 base still ships expat 2.8.3. Use a fixed AL2023 snapshot
# until the base contains 2.11.0 or later. Upgrade never downgrades a newer RPM.
RUN dnf --releasever=2023.12.20261211 -y upgrade expat && dnf clean all

ENV TZ=Europe/Berlin \
    HOME=/app \
    XDG_CONFIG_HOME=/app/.config \
    SCHEDULER_ENABLED=false \
    JAVA_TOOL_OPTIONS="-Duser.home=/app"

# Preserve the Alpine image's IDs for files created in existing data volumes.
RUN ! getent passwd 100 \
    && ! getent group 101 \
    && printf '%s\n' 'ddbid:!:100:101:DDBid:/app:/sbin/nologin' >> /etc/passwd \
    && printf '%s\n' 'ddbid:!:101:' >> /etc/group \
    && mkdir -p /app/.config/jgit /app/data/dumps/item /app/data/dumps/person /app/data/dumps/organization \
    && chown -R ddbid:0 /app \
    && chmod -R g=u /app

WORKDIR /app
COPY --from=build --chown=ddbid:0 --chmod=0644 /workspace/target/ddbid.jar /app/ddbid.jar
COPY --from=build --chown=ddbid:0 --chmod=0644 /workspace/target/classes/META-INF/sbom/application.cdx.json /app/ddbid-sbom.json

USER ddbid
# Tomcat creates its working directory even when the root filesystem is read-only.
VOLUME ["/app/data", "/tmp"]
EXPOSE 8080

ENTRYPOINT ["java", "-Xms512M", "-Xmx1G", "-jar", "/app/ddbid.jar"]
