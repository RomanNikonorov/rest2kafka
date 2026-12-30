#!/bin/sh
# rest2kafka Docker HEALTHCHECK.
#
# Probes the HTTP(S) listener using the actual command line of PID 1, so
# the check survives -tls-cert/-tls-key (HTTPS) and custom -listen values
# instead of assuming plaintext :8080. Certificate verification is skipped
# for the self-signed case — the probe only checks that the listener
# answers.
#
# $1 optionally overrides the cmdline source (for local testing).
cl_file=${1:-/proc/1/cmdline}
args=$(tr '\0' '\n' < "$cl_file")

scheme=http
tls_flag=
if printf '%s\n' "$args" | grep -Eq '^--?tls-cert(=|$)'; then
	scheme=https
	tls_flag=--no-check-certificate
fi

# -listen value: either "-listen=VALUE" on one line, or "-listen" followed
# by the value on the next line (null-separated cmdline → one arg per line).
listen=$(printf '%s\n' "$args" | grep -E '^--?listen(=|$)' | head -n1)
val=
case "$listen" in
	*=*) val=${listen#*=} ;;
	'-listen' | '--listen')
		val=$(printf '%s\n' "$args" | grep -A1 -x -e '-listen' -e '--listen' | sed -n '2p')
		;;
esac

host=
port=
case "$val" in
	'') host=127.0.0.1; port=8080 ;;
	*:*) host=${val%%:*}; port=${val##*:}
	     [ -n "$host" ] || host=127.0.0.1
	     ;;
	*) host=127.0.0.1; port=$val ;;
esac
[ -n "$port" ] || port=8080

# The root endpoint needs no authentication; any HTTP answer is a success.
wget -q -T 4 $tls_flag "$scheme://$host:$port/" >/dev/null || exit 1