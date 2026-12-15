# Build from the repository root:  docker build -f agent/Dockerfile -t atlas-openshift-agent .
FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN mvn -B -ntp -pl :atlas-openshift-agent -am package -DskipTests

FROM eclipse-temurin:21-jre
LABEL org.opencontainers.image.title="atlas-openshift-agent" \
      org.opencontainers.image.source="https://github.com/Atlas-job-orchestration-engine/atlas-connector-openshift"
WORKDIR /app
COPY --from=build /src/agent/target/atlas-openshift-agent-0.1.0-SNAPSHOT.jar /app/agent.jar
# The reviewed job catalog ships with the agent: a catalog change is a new, digest-pinned image.
COPY catalog/ /app/catalog/
# OpenShift runs the pod with an arbitrary UID in group 0: keep everything group-readable.
RUN chgrp -R 0 /app && chmod -R g=u /app
USER 10001:0
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/agent.jar"]
