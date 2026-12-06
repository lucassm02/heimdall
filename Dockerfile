FROM node:24.15.0-bookworm-slim AS console-builder
WORKDIR /ui
COPY console/package.json console/package-lock.json ./
RUN npm ci
COPY console ./
RUN npm run build

FROM rust:1.100.1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release --workspace --locked

FROM debian:bookworm-slim
ARG HEIMDALL_VERSION=1.0.0
LABEL org.opencontainers.image.title="Heimdall" \
      org.opencontainers.image.source="https://github.com/lucassm02/heimdall" \
      org.opencontainers.image.version="$HEIMDALL_VERSION"
RUN useradd --system --uid 10001 --home-dir /var/lib/heimdall --create-home heimdall \
    && chmod 0700 /var/lib/heimdall
COPY --from=builder /src/target/release/heimdall-service /usr/local/bin/heimdall-service
COPY --from=builder /src/target/release/heimdall-worker /usr/local/bin/heimdall-worker
COPY --from=console-builder /ui/dist /opt/heimdall/console
USER heimdall
ENV HEIMDALL_DATA_DIR=/var/lib/heimdall HEIMDALL_BIND=0.0.0.0:47821 HEIMDALL_CONSOLE_DIR=/opt/heimdall/console
VOLUME /var/lib/heimdall
EXPOSE 47821
CMD ["heimdall-service"]
