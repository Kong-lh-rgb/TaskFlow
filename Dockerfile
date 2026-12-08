# syntax=docker/dockerfile:1

# ---------- build ----------
FROM golang:1.26-alpine AS build

WORKDIR /src

ENV CGO_ENABLED=0 \
    GOOS=linux

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/taskflow \
    ./cmd/taskflow

# ---------- runtime ----------
FROM alpine:3.20

RUN adduser -D -u 10001 app \
    && apk add --no-cache ca-certificates

WORKDIR /app

COPY --from=build /out/taskflow /app/taskflow

USER app

ENTRYPOINT ["/app/taskflow"]
