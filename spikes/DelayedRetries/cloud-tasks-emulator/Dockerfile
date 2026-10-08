FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

ARG VERSION=2.0.0
# The binary inside the tarball is named 'emulator'.
# Detect host architecture and download the matching release.
RUN ARCH="$(dpkg --print-architecture)"; \
    case "$ARCH" in \
        amd64) SUFFIX="linux_amd64" ;; \
        arm64) SUFFIX="linux_arm64" ;; \
        *) echo "Unsupported arch: $ARCH" && exit 1 ;; \
    esac; \
    curl -fsSL \
    "https://github.com/aertje/cloud-tasks-emulator/releases/download/v${VERSION}/cloud-tasks-emulator_${VERSION}_${SUFFIX}.tar.gz" \
    | tar -xz -C /usr/local/bin emulator \
    && mv /usr/local/bin/emulator /usr/local/bin/cloud-tasks-emulator

EXPOSE 8123
ENTRYPOINT ["cloud-tasks-emulator"]
CMD ["-port", "8123"]
