# Build stage
FROM golang:1.23-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build server binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /bin/server ./cmd/server

# Build producer binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /bin/producer ./cmd/producer

# Runtime stage
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

COPY --from=builder /bin/server /bin/server
COPY --from=builder /bin/producer /bin/producer

EXPOSE 8080

ENTRYPOINT ["/bin/server"]
