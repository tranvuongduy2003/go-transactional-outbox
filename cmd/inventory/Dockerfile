FROM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/inventory ./cmd/inventory
COPY internal/inventory ./internal/inventory
COPY internal/platform ./internal/platform

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/inventory ./cmd/inventory

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/inventory /usr/local/bin/inventory

EXPOSE 8080
ENTRYPOINT ["inventory"]
