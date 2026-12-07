# Stage 1: Build pure-JDK21 runnable JAR
FROM maven:3.9-eclipse-temurin-21-alpine AS builder
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -DskipTests clean package

# Stage 2: Minimal JRE 21 runtime image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=builder /build/target/minidis-1.0-SNAPSHOT.jar /app/minidis.jar

ENV PORT=8080
ENV MINIDIS_TCP_PORT=6380
ENV MINIDIS_MODE=virtual-threads

EXPOSE 8080 6380

ENTRYPOINT ["sh", "-c", "exec java -XX:+UseG1GC -XX:MaxRAMPercentage=60.0 -Xss256k -jar /app/minidis.jar"]
