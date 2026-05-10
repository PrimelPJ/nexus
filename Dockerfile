FROM golang:1.21-alpine AS builder
RUN apk add --no-cache gcc musl-dev sqlite-dev

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=1 GOOS=linux go build -ldflags="-w -s" -o nexus ./cmd/nexus

FROM alpine:3.19
RUN apk add --no-cache ca-certificates sqlite-libs
WORKDIR /app
COPY --from=builder /app/nexus .

ENV PORT=8080
ENV NEXUS_DB=/data/nexus.db
VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["./nexus"]
