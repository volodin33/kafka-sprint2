FROM maven:3.9.12-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml ./
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp verify

FROM eclipse-temurin:21-jre-jammy AS worker
WORKDIR /app
RUN groupadd --gid 10001 worker \
    && useradd --uid 10001 --gid 10001 --no-create-home worker \
    && install -d -o worker -g worker /app/state
COPY --from=build /build/target/chat-stream-worker-0.1.0-SNAPSHOT.jar /app/worker.jar
USER worker
ENTRYPOINT ["java", "-jar", "/app/worker.jar"]
