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

COPY --from=build /build/target/consumer.jar app.jar

VOLUME /data/state

# Settings are command-line arguments (see ConsumerCommand); docker-compose.yml passes them.
ENTRYPOINT ["java", "-jar", "app.jar"]
