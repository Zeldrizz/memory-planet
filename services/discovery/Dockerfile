# syntax=docker/dockerfile:1
FROM golang:1.27.1-bookworm@sha256:69a7b9788769bec032d238959b61854e9ae87f57be9029ec04e9885fabf99195 AS build
ARG BUILD_GO_JOBS=2
ENV GOWORK=off CGO_ENABLED=0 GOMAXPROCS=${BUILD_GO_JOBS} GOFLAGS=-p=${BUILD_GO_JOBS}
WORKDIR /src
COPY contracts/ contracts/
COPY pkg/platform/ pkg/platform/
COPY services/discovery/ services/discovery/
WORKDIR /src/services/discovery
RUN --mount=type=cache,id=memoryplanet-ms-go-mod,target=/go/pkg/mod \
    --mount=type=cache,id=memoryplanet-ms-go-build,target=/root/.cache/go-build \
    go build -trimpath -buildvcs=false -ldflags='-s -w' -o /out/discovery ./cmd/discovery

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/discovery /discovery
USER 10001:10001
EXPOSE 8443
ENTRYPOINT ["/discovery"]
