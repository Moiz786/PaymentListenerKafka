FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src/main ./src/main
RUN mvn --batch-mode --no-transfer-progress -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/payment-listener-kafka-*.jar /app/payment-ledger.jar
USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/payment-ledger.jar"]
