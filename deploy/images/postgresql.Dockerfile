# syntax=docker/dockerfile:1
FROM ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-18-postgis-3 postgresql-18-postgis-3-scripts \
 && rm -rf /var/lib/apt/lists/*
USER 26:26
