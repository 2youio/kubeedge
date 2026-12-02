FROM golang:1.27.4-alpine3.24 AS builder

ARG GO_LDFLAGS

COPY . /go/src/github.com/kubeedge/kubeedge

RUN CGO_ENABLED=0 GO111MODULE=off go build -v -o /usr/local/bin/iptables-manager -ldflags "$GO_LDFLAGS -w -s" \
    github.com/kubeedge/kubeedge/cloud/cmd/iptablesmanager


FROM alpine:3.24

COPY --from=builder /usr/local/bin/iptables-manager /usr/local/bin/iptables-manager

# Legacy iptables as the default instead of nft, as update-alternatives did on Debian
RUN apk upgrade --no-cache \
    && apk add --no-cache iptables iptables-legacy \
    && for t in iptables ip6tables; do \
        for s in "" -save -restore; do ln -sf xtables-legacy-multi /usr/sbin/$t$s; done; \
    done

ENTRYPOINT ["iptables-manager"]
