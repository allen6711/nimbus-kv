# syntax=docker/dockerfile:1
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download || true
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/nimbus-server ./cmd/nimbus-server
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/nimbus-cli   ./cmd/nimbus-cli

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/nimbus-server /usr/local/bin/nimbus-server
COPY --from=build /out/nimbus-cli    /usr/local/bin/nimbus-cli
USER nonroot:nonroot
EXPOSE 7070
ENTRYPOINT ["/usr/local/bin/nimbus-server"]
CMD ["--data-dir", "/data", "--port", "7070"]
