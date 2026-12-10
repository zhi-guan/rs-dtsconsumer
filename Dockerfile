# Build a Linux binary:
#   docker build -t rs-dtsconsumer .
#   docker run --rm -v /path/to/xxx.config:/app/xxx.config rs-dtsconsumer /app/xxx.config
FROM rust:1-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake build-essential && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY vendor ./vendor
RUN cargo build --release

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata && rm -rf /var/lib/apt/lists/*
ENV TZ=Asia/Shanghai
COPY --from=build /src/target/release/dts-consumer /usr/local/bin/dts-consumer
ENTRYPOINT ["/usr/local/bin/dts-consumer"]
