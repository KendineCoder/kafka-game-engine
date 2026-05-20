FROM eclipse-temurin:17-jdk AS builder
WORKDIR /app

# Install sbt manually to avoid Docker Hub tag issues
RUN curl -fL https://github.com/sbt/sbt/releases/download/v1.9.7/sbt-1.9.7.tgz | tar xz -C /usr/local
ENV PATH="/usr/local/sbt/bin:${PATH}"

COPY option-a/project /app/project
COPY option-a/build.sbt /app/
RUN sbt update
COPY option-a/src /app/src
RUN sbt stage

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
RUN apk add --no-cache bash
COPY --from=builder /app/target/universal/stage /app
EXPOSE 8080 2551 2552 2553
ENTRYPOINT ["/app/bin/ring-of-the-middle-earth"]
