FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/scheduler ./cmd/scheduler

FROM alpine:3.21
RUN adduser -D -u 10001 appuser
COPY --from=builder /out/scheduler /usr/local/bin/scheduler
USER appuser
EXPOSE 8080
ENTRYPOINT ["scheduler"]
