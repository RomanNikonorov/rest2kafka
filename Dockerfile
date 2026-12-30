# Base images are pinned by digest; Renovate (.github/renovate.json)
# refreshes the digests so pinned images still receive upstream patches.
FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder
WORKDIR /src
# GOTOOLCHAIN=local: fail loudly instead of downloading an unpinned
# toolchain if the go directive in go.mod rises above this builder's Go.
ENV CGO_ENABLED=0 GOOS=linux GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY . .
ARG VERSION=dev
RUN go vet ./... && go test ./... \
    && go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=${VERSION}" -o /out/rest2kafka .

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
# ca-certificates: Mozilla bundle + Russian Trusted (Mint Tsifry) root/sub CAs.
# The three Russian Trusted PEMs are bundled in certs/ (no build-time fetch from gu-st.ru)
# and verified by SHA256 fingerprint below before update-ca-certificates.
# Heads-up: Russian Trusted Sub CA (the non-2024 one) expires 2027-03-06;
# Sub CA 2024 runs to 2029 and Root to 2032.
RUN apk add --no-cache ca-certificates openssl
COPY certs/*.crt /usr/local/share/ca-certificates/
RUN openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_root_ca_pem.crt -noout -fingerprint -sha256 | grep -qi 'D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31' \
    && openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_sub_ca_pem.crt -noout -fingerprint -sha256 | grep -qi 'BB:BD:E2:10:3E:79:0B:99:9E:C6:2B:D0:3C:F6:25:A5:A2:E7:C3:16:E1:0A:FE:6A:49:0E:ED:EA:D8:B3:FD:9B' \
    && openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_sub_ca_2024_pem.crt -noout -fingerprint -sha256 | grep -qi '21:55:78:50:36:C9:00:DB:B5:F1:BB:2A:15:69:C8:0C:55:59:5B:D6:BF:94:86:7A:29:BB:DD:BC:7D:88:A3:F2' \
    && update-ca-certificates \
    && apk del openssl \
    && adduser -D -u 10001 app
COPY --chmod=755 healthcheck.sh /usr/local/bin/rest2kafka-healthcheck
WORKDIR /app
COPY --from=builder /out/rest2kafka /app/rest2kafka
USER app
EXPOSE 8080
# The healthcheck derives scheme (http/https) and host:port from the actual
# command line, so it keeps working with -tls-cert/-tls-key and custom
# -listen values. --start-period: the process blocks in sarama.NewSyncProducer
# before the HTTP server starts, so give a slow broker time before counting
# failures.
HEALTHCHECK --interval=30s --timeout=10s --retries=3 --start-period=30s \
  CMD ["rest2kafka-healthcheck"]
ENTRYPOINT ["/app/rest2kafka"]
