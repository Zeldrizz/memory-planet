# syntax=docker/dockerfile:1
FROM node:24.21.0-bookworm-slim@sha256:0e0ff40c39bc087845bfb27465a0df4ea419520094bc35842ff83dd8cbe6f9b6 AS web-build
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --ignore-scripts
COPY web/ ./
RUN npm run build

FROM golang:1.27.1-bookworm@sha256:69a7b9788769bec032d238959b61854e9ae87f57be9029ec04e9885fabf99195 AS build
ENV GOWORK=off CGO_ENABLED=0
ARG BUILD_GO_JOBS=2
WORKDIR /src
COPY contracts/ contracts/
COPY pkg/platform/ pkg/platform/
COPY services/web-bff/ services/web-bff/
WORKDIR /src/services/web-bff
RUN --mount=type=cache,id=memoryplanet-ms-go-mod,target=/go/pkg/mod \
    --mount=type=cache,id=memoryplanet-ms-go-build,target=/root/.cache/go-build \
    GOMAXPROCS="$BUILD_GO_JOBS" go build -p "$BUILD_GO_JOBS" -trimpath -buildvcs=false -ldflags='-s -w' -o /out/web-bff ./cmd/web-bff

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/web-bff /web-bff
USER 10001:10001
COPY --from=web-build /src/web/dist/ /app/web/
EXPOSE 8080
ENTRYPOINT ["/web-bff"]
