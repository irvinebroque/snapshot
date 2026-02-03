# Stage 1: Build Go binary
FROM golang:1.24-alpine AS builder
RUN sed -i 's/https/http/' /etc/apk/repositories && \
    apk update && \
    apk add --no-cache ca-certificates git && \
    update-ca-certificates && \
    sed -i 's/http/https/' /etc/apk/repositories
WORKDIR /build
COPY container_src/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -mod=vendor -o /server .

# Stage 2: Runtime with Node.js + Git
FROM node:22-alpine
RUN sed -i 's/https/http/' /etc/apk/repositories && \
    apk update && \
    apk add --no-cache git && \
    sed -i 's/http/https/' /etc/apk/repositories
COPY --from=builder /server /server
RUN mkdir -p /workspace
WORKDIR /workspace
EXPOSE 8080
CMD ["/server"]
