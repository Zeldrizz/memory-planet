# syntax=docker/dockerfile:1
FROM golang:1.27.1-bookworm@sha256:69a7b9788769bec032d238959b61854e9ae87f57be9029ec04e9885fabf99195 AS build
ARG BUILD_GO_JOBS=2
ENV GOWORK=off CGO_ENABLED=0 GOMAXPROCS=${BUILD_GO_JOBS} GOFLAGS=-p=${BUILD_GO_JOBS}
WORKDIR /src
COPY contracts/ contracts/
COPY pkg/platform/ pkg/platform/
COPY services/archives/ services/archives/
WORKDIR /src/services/archives
RUN --mount=type=cache,id=memoryplanet-ms-go-mod,target=/go/pkg/mod \
    --mount=type=cache,id=memoryplanet-ms-go-build,target=/root/.cache/go-build \
    go build -trimpath -buildvcs=false -ldflags='-s -w' -o /out/archives ./cmd/archives \
    && go build -trimpath -buildvcs=false -ldflags='-s -w' -o /out/archive-inspect ./cmd/archive-inspect \
    && cd /src/pkg/platform \
    && go build -trimpath -buildvcs=false -ldflags='-s -w' -o /out/sandbox-check ./cmd/sandbox-check

FROM ubuntu:24.04@sha256:008173c23f95b170204355c12626cb5a965d779a7e1283b09e9cffbb1bf33ca3 AS worker
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
 && apt-get install -y --no-install-recommends ca-certificates tzdata bubblewrap util-linux \
 && mkdir -p /app/build-info /scratch && chmod 1777 /scratch \
 && dpkg-query -W > /app/build-info/packages.txt && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/archives /archives
COPY --from=build /out/archive-inspect /usr/local/libexec/mp-archive-inspect
COPY --from=build /out/sandbox-check /usr/local/bin/mp-sandbox-check
USER 10001:10001
ENV MP_ARCHIVE_INSPECTOR=/usr/local/libexec/mp-archive-inspect
ENTRYPOINT ["/archives"]
CMD ["worker"]

FROM scratch AS api
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/archives /archives
USER 10001:10001
EXPOSE 8443
ENTRYPOINT ["/archives"]
