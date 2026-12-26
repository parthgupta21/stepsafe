FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src/main src/main
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package -Dmaven.test.skip=true

FROM eclipse-temurin:21-jre
RUN useradd --system stepsafe
USER stepsafe
COPY --from=build /app/target/stepsafe-*.jar /app.jar
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-jar", "/app.jar"]
