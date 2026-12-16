FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
COPY api/ api/
COPY pkg/ pkg/
COPY client/ client/
COPY proto/ proto/
COPY bin/agent-identity-provider/web-agent/main.go bin/agent-identity-provider/web-agent/main.go
RUN CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath -o /web-agent ./bin/agent-identity-provider/web-agent

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates bash coreutils passwd \
    && apt-get clean
COPY --from=builder /web-agent /usr/local/bin/web-agent
USER 0:0
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/web-agent"]
