FROM rust:1.92 AS build
WORKDIR /app
COPY . .
RUN cargo build --release

# Bench pods: a shell, sleep and cat for `kubectl exec`, plus every binary.
FROM debian:trixie-slim AS tools
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/cam-router /usr/local/bin/router
COPY --from=build /app/target/release/mock /usr/local/bin/mock
COPY --from=build /app/target/release/bench /usr/local/bin/bench
CMD ["router"]

# Default target, the deployed image: glibc + CA certs, no shell.
FROM gcr.io/distroless/cc-debian13
COPY --from=build /app/target/release/cam-router /usr/local/bin/router
COPY --from=build /app/target/release/mock /usr/local/bin/mock
# No ENTRYPOINT: K8s `args` / compose `command` select the binary directly
# (ENTRYPOINT ["router"] would turn args:["mock"] into `router mock`).
CMD ["router"]
