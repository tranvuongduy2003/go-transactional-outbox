FROM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ordering ./cmd/ordering
COPY internal/ordering ./internal/ordering
COPY internal/platform ./internal/platform

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ordering ./cmd/ordering

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/ordering /usr/local/bin/ordering

EXPOSE 8080
ENTRYPOINT ["ordering"]
