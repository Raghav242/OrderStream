# syntax=docker/dockerfile:1
# Builds every module once, then packages one service:
#   docker build --build-arg SERVICE=order-service .
FROM eclipse-temurin:17-jdk-alpine AS build
WORKDIR /workspace
COPY . .
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q -DskipTests package

FROM eclipse-temurin:17-jre-alpine
ARG SERVICE
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY --from=build /workspace/${SERVICE}/target/${SERVICE}-0.0.1-SNAPSHOT.jar app.jar
USER app
# The container hostname makes the instance id (and the outbox producer's
# transactional.id) unique per replica.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar --app.instance-id=${INSTANCE_ID:-$(hostname)}"]
