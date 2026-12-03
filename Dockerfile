FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release --workspace --locked

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /var/lib/sentry --create-home sentry \
    && chmod 0700 /var/lib/sentry
COPY --from=builder /src/target/release/sentry-service /usr/local/bin/sentry-service
COPY --from=builder /src/target/release/sentry-worker /usr/local/bin/sentry-worker
USER sentry
ENV SENTRY_DATA_DIR=/var/lib/sentry SENTRY_BIND=0.0.0.0:8080
VOLUME /var/lib/sentry
EXPOSE 8080
CMD ["sentry-service"]
