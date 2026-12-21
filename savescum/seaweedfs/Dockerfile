# Builds weed from this checkout, so a run exercises the source at its git ref.
FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -extldflags -static" -o /out/weed ./weed

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/weed /usr/bin/weed
COPY docker/filer.toml /etc/seaweedfs/filer.toml
RUN mkdir -p /data/filerldb2
VOLUME /data
WORKDIR /data
ENTRYPOINT ["/usr/bin/weed"]
