FROM golang:1.27.4-alpine3.24 AS builder

ARG GO_LDFLAGS

COPY . /go/src/github.com/kubeedge/kubeedge

RUN CGO_ENABLED=0 GO111MODULE=off go build -v -o /usr/local/bin/iptables-manager -ldflags "$GO_LDFLAGS -w -s" \
    github.com/kubeedge/kubeedge/cloud/cmd/iptablesmanager


FROM alpine:3.24

COPY --from=builder /usr/local/bin/iptables-manager /usr/local/bin/iptables-manager

# iptables in nft mode is used by default
RUN apk upgrade --no-cache \
    && apk add --no-cache iptables

ENTRYPOINT ["iptables-manager"]
