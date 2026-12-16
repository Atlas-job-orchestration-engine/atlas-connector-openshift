# Runtime-only agent image for an OpenShift binary build (scripts/openshift.sh): the jar is built on your
# machine with `mvn package` and uploaded; same runtime stage as agent/Dockerfile.
FROM docker.io/library/eclipse-temurin:21-jre
LABEL org.opencontainers.image.title="atlas-openshift-agent" \
      org.opencontainers.image.source="https://github.com/Atlas-job-orchestration-engine/atlas-connector-openshift"
WORKDIR /app
COPY agent.jar /app/agent.jar
COPY catalog/ /app/catalog/
RUN chgrp -R 0 /app && chmod -R g=u /app
USER 10001:0
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/agent.jar"]
