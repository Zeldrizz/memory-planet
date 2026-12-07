# syntax=docker/dockerfile:1
FROM ubuntu:24.04@sha256:008173c23f95b170204355c12626cb5a965d779a7e1283b09e9cffbb1bf33ca3
RUN apt-get update \
 && apt-get install -y --no-install-recommends apparmor \
 && rm -rf /var/lib/apt/lists/*
COPY deploy/security/worker-seccomp.json /profiles/worker-v1.json
COPY deploy/security/memoryplanet-worker.apparmor /profiles/memoryplanet-worker.apparmor
COPY --chmod=0555 deploy/security/install-profiles.sh /usr/local/bin/install-profiles
USER 0:0
ENTRYPOINT ["/usr/local/bin/install-profiles"]
