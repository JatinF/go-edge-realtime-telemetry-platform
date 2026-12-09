# Toolchain tag matches go.mod (go 1.26.11). The image is built and scanned by the
# docker job in .github/workflows/ci.yml.
FROM golang:1.26.11 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/gateway ./cmd/gateway \
    && CGO_ENABLED=0 go build -o /out/device-simulator ./cmd/device-simulator \
    && CGO_ENABLED=0 go build -o /out/cloud-receiver ./cmd/cloud-receiver

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway /gateway
COPY --from=build /out/device-simulator /device-simulator
COPY --from=build /out/cloud-receiver /cloud-receiver
USER nonroot
ENTRYPOINT ["/gateway"]
