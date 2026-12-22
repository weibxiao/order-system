# One Dockerfile for all services:  docker build --build-arg MODULE=order-service -t ordering/order-service:1.0.0 .
FROM maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /workspace
COPY pom.xml .
COPY ordering-common/pom.xml ordering-common/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY payment-service/pom.xml payment-service/pom.xml
COPY shipping-service/pom.xml shipping-service/pom.xml
COPY notification-service/pom.xml notification-service/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl ${MODULE} -am dependency:go-offline || true
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl ${MODULE} -am -DskipTests package \
 && cp ${MODULE}/target/${MODULE}-*.jar /workspace/app.jar

FROM eclipse-temurin:21-jre
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /workspace/app.jar app.jar
USER 10001:10001
# each service listens on its own SERVER_PORT (8081-8085), see the Kubernetes manifests
# JVM flags come from JAVA_TOOL_OPTIONS (set in the Kubernetes ConfigMap)
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
