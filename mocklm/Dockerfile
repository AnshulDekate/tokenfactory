# Build:  docker build -t mocklm:dev mocklm/
# Stage 1: compile a static binary.
FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mocklm .

# Stage 2: tiny runtime image with just the binary, running as non-root.
FROM gcr.io/distroless/static:nonroot
COPY --from=builder /mocklm /mocklm
USER 65532:65532
EXPOSE 8000
ENTRYPOINT ["/mocklm"]
