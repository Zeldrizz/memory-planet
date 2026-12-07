# syntax=docker/dockerfile:1
FROM golang:1.27.1-bookworm@sha256:69a7b9788769bec032d238959b61854e9ae87f57be9029ec04e9885fabf99195 AS build
ENV GOWORK=off CGO_ENABLED=0
ARG BUILD_GO_JOBS=2
WORKDIR /src
COPY contracts/ contracts/
COPY pkg/platform/ pkg/platform/
COPY services/media/ services/media/
WORKDIR /src/services/media
RUN --mount=type=cache,id=memoryplanet-ms-go-mod,target=/go/pkg/mod \
    --mount=type=cache,id=memoryplanet-ms-go-build,target=/root/.cache/go-build \
    GOMAXPROCS="${BUILD_GO_JOBS}" go build -p "${BUILD_GO_JOBS}" -trimpath -buildvcs=false -ldflags='-s -w' -o /out/media ./cmd/media \
    && cd /src/pkg/platform \
    && GOMAXPROCS="${BUILD_GO_JOBS}" go build -p "${BUILD_GO_JOBS}" -trimpath -buildvcs=false -ldflags='-s -w' -o /out/sandbox-check ./cmd/sandbox-check

FROM ubuntu:24.04@sha256:008173c23f95b170204355c12626cb5a965d779a7e1283b09e9cffbb1bf33ca3 AS codec
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
 && apt-get install -y --no-install-recommends ca-certificates tzdata libvips-tools libheif-plugin-libde265 ffmpeg bubblewrap util-linux tini \
 && mkdir -p /app/build-info /scratch && chmod 1777 /scratch \
 && dpkg-query -W > /app/build-info/packages.txt && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/media /usr/local/bin/mp-media
COPY --from=build /out/sandbox-check /usr/local/bin/mp-sandbox-check
USER 10001:10001
ENV MP_SCRATCH_DIR=/scratch
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/mp-media"]
CMD ["codec-worker"]

FROM scratch AS api
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/media /media
USER 10001:10001
EXPOSE 8443
ENTRYPOINT ["/media"]
