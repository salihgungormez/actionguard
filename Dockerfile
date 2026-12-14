ARG GO_IMAGE=golang:1.27.5-bookworm
FROM ${GO_IMAGE} AS build
WORKDIR /src
COPY . .
RUN GOTOOLCHAIN=local go mod download && CGO_ENABLED=0 go build -trimpath -o /out/actionguard ./cmd/actionguard-experimental && CGO_ENABLED=0 go build -trimpath -o /out/provision ./cmd/dev-provision
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd -u 10001 -m actionguard && install -d -m 0700 -o 10001 -g 10001 /var/lib/actionguard
COPY --from=build /out/ /app/
COPY contracts/ /app/contracts/
WORKDIR /app
USER 10001:10001
ENTRYPOINT ["/app/actionguard"]
