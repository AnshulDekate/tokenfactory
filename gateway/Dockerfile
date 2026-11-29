# Build:  docker build -t gateway:dev gateway/
# Stage 1: compile. Dependencies first, so code changes don't re-download them.
FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /gateway .

# Stage 2: tiny runtime image with just the binary, running as non-root.
FROM gcr.io/distroless/static:nonroot
COPY --from=builder /gateway /gateway
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/gateway"]
