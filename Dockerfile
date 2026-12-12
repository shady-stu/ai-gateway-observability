# Build stage: JDK 21 + sbt 1.13.1 + Scala 2.13.18 (matches build.sbt / project/build.properties)
FROM sbtscala/scala-sbt:eclipse-temurin-21.0.13.1_2_1.13.1_2.13.18 AS build
WORKDIR /build
COPY build.sbt ./
COPY project/build.properties project/plugins.sbt ./project/
COPY src ./src
RUN sbt -Dsbt.color=false assembly

# Runtime stage: same Spark image used by spark-master / spark-worker in docker-compose.yml.
# The assembly JAR lives outside /opt/app so the ./:/opt/app bind mount cannot shadow it.
FROM apache/spark:4.3.0-scala2.13-java21-ubuntu AS runtime
USER root
RUN mkdir -p /opt/jobs /opt/app/checkpoints && chown -R spark:spark /opt/jobs /opt/app
COPY --from=build --chown=spark:spark /build/target/scala-2.13/ai-gateway-observability.jar /opt/jobs/ai-gateway-observability.jar
WORKDIR /opt/app
USER spark
