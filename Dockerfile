# Stage 1: Build with Maven & Java 17
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app

COPY pom.xml .
COPY src ./src

RUN mvn -B -DskipTests package

# Stage 2: Minimal Java 17 runtime image
FROM eclipse-temurin:17-jre
WORKDIR /app

COPY --from=build /app/target/raft-kv-engine-1.0.0-SNAPSHOT.jar /app/app.jar
COPY --from=build /app/target/lib /app/lib

ENTRYPOINT ["java", "-cp", "/app/app.jar:/app/lib/*", "com.raftlite.cli.RaftNodeMain"]
