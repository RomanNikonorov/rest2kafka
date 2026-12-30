FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder
WORKDIR /src
ENV CGO_ENABLED=0 GOOS=linux
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY . .
RUN go vet ./... && go test ./... \
    && go build -trimpath -buildvcs=false -ldflags="-s -w" -o /out/rest2kafka .

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
# ca-certificates: Mozilla bundle + Russian Trusted (Mint Tsifry) root/sub CAs,
# downloaded at build time and verified by SHA256 fingerprint.
RUN apk add --no-cache ca-certificates openssl \
    && wget -qO /usr/local/share/ca-certificates/russian_trusted_root_ca_pem.crt https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt \
    && wget -qO /usr/local/share/ca-certificates/russian_trusted_sub_ca_pem.crt https://gu-st.ru/content/lending/russian_trusted_sub_ca_pem.crt \
    && wget -qO /usr/local/share/ca-certificates/russian_trusted_sub_ca_2024_pem.crt https://gu-st.ru/content/lending/russian_trusted_sub_ca_2024_pem.crt \
    && openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_root_ca_pem.crt -noout -fingerprint -sha256 | grep -qi 'D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31' \
    && openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_sub_ca_pem.crt -noout -fingerprint -sha256 | grep -qi 'BB:BD:E2:10:3E:79:0B:99:9E:C6:2B:D0:3C:F6:25:A5:A2:E7:C3:16:E1:0A:FE:6A:49:0E:ED:EA:D8:B3:FD:9B' \
    && openssl x509 -in /usr/local/share/ca-certificates/russian_trusted_sub_ca_2024_pem.crt -noout -fingerprint -sha256 | grep -qi '21:55:78:50:36:C9:00:DB:B5:F1:BB:2A:15:69:C8:0C:55:59:5B:D6:BF:94:86:7A:29:BB:DD:BC:7D:88:A3:F2' \
    && update-ca-certificates \
    && apk del openssl \
    && adduser -D -u 10001 app
WORKDIR /app
COPY --from=builder /out/rest2kafka /app/rest2kafka
USER app
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8080/ || exit 1
ENTRYPOINT ["./rest2kafka"]
