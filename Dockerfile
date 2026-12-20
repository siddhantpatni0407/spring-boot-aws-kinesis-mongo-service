# Image versions come from ".env" through docker-compose (build args). The defaults below are only used
# when you build with plain "docker build" without Compose.
ARG GRADLE_IMAGE=gradle:8.14.3-jdk21
ARG JRE_IMAGE=eclipse-temurin:21-jre

# ---------- Stage 1: build the jar ----------
# The build happens inside Docker, so you do NOT need Java or Gradle installed to run the demo.
FROM ${GRADLE_IMAGE} AS build
WORKDIR /build

# Gradle keeps every downloaded library in GRADLE_USER_HOME. That folder is mounted as a Docker build CACHE,
# so libraries survive between builds, and even a build that failed halfway does not download them again.
ENV GRADLE_USER_HOME=/gradle-cache

# gradle.properties holds all the library versions.
COPY build.gradle settings.gradle gradle.properties ./
COPY src ./src

# Maven Central sometimes drops a connection ("Remote host terminated the handshake"). That is a network
# hiccup, not a problem of the project, so the build is retried up to 6 times. Each retry continues
# with the libraries that were already downloaded.
RUN --mount=type=cache,target=/gradle-cache \
    for attempt in 1 2 3 4 5 6; do \
        echo "Gradle build, attempt ${attempt} of 6"; \
        gradle --no-daemon -q -PskipFormat bootJar && exit 0; \
        echo "Build failed, retrying in 5 seconds"; \
        sleep 5; \
    done; \
    exit 1
# ---------- Stage 2: small runtime image ----------
FROM ${JRE_IMAGE}
ARG APP_VERSION=1.0.0
WORKDIR /app

# Run as a non-root user. The log directory must be writable for that user (logback writes /app/logs/app.log).
RUN useradd --system --uid 1001 appuser \
    && mkdir -p /app/logs \
    && chown appuser /app/logs
COPY --from=build /build/build/libs/spring-boot-aws-kinesis-mongo-service-${APP_VERSION}.jar app.jar
USER appuser

ENV LOG_DIR=/app/logs

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
