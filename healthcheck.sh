#!/bin/sh
# rest2kafka Docker HEALTHCHECK.
#
# Probes the HTTP(S) listener using the actual command line of PID 1, so
# the check survives -tls-cert/-tls-key (HTTPS) and custom -listen values
# instead of assuming plaintext :8080. Certificate verification is skipped
# for the self-signed case — the probe only checks that the listener
# answers.
#
# Parsing follows Go flag-package semantics: the last occurrence of a flag
# wins; both "-flag value" and "-flag=value" forms are accepted (single or
# double dash); a flag that takes a value consumes the next argument, so a
# value that happens to read "-listen" is not mistaken for the flag itself.
# The list of value-taking flags below must stay in sync with the flag
# declarations in rest2kafka.go.
#
# $1 optionally overrides the cmdline source (for local testing).
cl_file=${1:-/proc/1/cmdline}
args=$(tr '\0' '\n' < "$cl_file")

scheme=http
tls_flag=
listen=

set -f # flag values must never be glob-expanded
oldIFS=$IFS
IFS='
'
next_is_value=
for arg in $args; do
	if [ -n "$next_is_value" ]; then
		[ "$next_is_value" = listen ] && listen=$arg
		next_is_value=
		continue
	fi
	case "$arg" in
	-listen=* | --listen=*)
		listen=${arg#*=}
		;;
	-tls-cert=* | --tls-cert=*)
		scheme=https
		tls_flag=--no-check-certificate
		;;
	-listen | --listen)
		next_is_value=listen
		;;
	-tls-cert | --tls-cert)
		scheme=https
		tls_flag=--no-check-certificate
		next_is_value=other # skip the certificate path
		;;
	# value-taking flags that the probe does not care about (keep in sync
	# with rest2kafka.go): their values are skipped, so a value that reads
	# "-listen" cannot be mistaken for the flag itself.
	-username | -passwd | -passwd-file | -brokers | -scram-sha | -encription | -kafka-ca-file | -api-token-file | -bodylimit | -max-inflight | -send-timeout | -max-messages-per-request | -max-key-bytes | -allowed-topics | -tls-key)
		next_is_value=other
		;;
	esac
done
IFS=$oldIFS
set +f

host=
port=
case "$listen" in
'['*)
	# [addr]:port — IPv6 literal; keep the bare address, brackets are
	# re-added below when building the URL.
	inner=${listen#\[}
	host=${inner%%\]*}
	port=${listen#*\]}
	port=${port#:}
	;;
*:* )
	host=${listen%:*}
	port=${listen##*:}
	;;
*)
	host=127.0.0.1
	port=$listen
	;;
esac

# Wildcards and empty hosts probe loopback; a bare IPv6 literal needs
# brackets in the URL.
case "$host" in
'' | '*') host=127.0.0.1 ;;
*:* ) host="[$host]" ;;
esac
[ -n "$port" ] || port=8080

# The root endpoint needs no authentication; any HTTP answer is a success.
# -O is mandatory: busybox wget otherwise saves the body to a file named
# after the URL in the (read-only) working directory and fails the check.
wget -q -T 4 -O /dev/null $tls_flag "$scheme://$host:$port/" || exit 1