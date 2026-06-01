FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

# Cache dependencies before copying source
COPY pom.xml .
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn clean package -q -DskipTests

# ---- runtime ----
FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=build /build/target/kafka-consumer-1.0-SNAPSHOT.jar app.jar

ENV BOOTSTRAP_SERVERS=kafka:29092
ENV GROUP_ID=link-monitor-group
ENV STATE_DIR=/data/state

VOLUME /data/state

ENTRYPOINT ["java", "-jar", "app.jar"]
