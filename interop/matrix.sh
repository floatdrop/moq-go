#!/bin/sh
# matrix.sh — run the relay built from this repo against several third-party
# MoQT test clients that speak the draft it does (moqt-22), over each transport
# they support, and print a pass/skip/fail matrix.
#
# Assumes the relay image (moq-relay:latest, overridable via RELAY_IMAGE) is
# already built and certs exist under interop/certs — the `make interop-matrix`
# target arranges both. Clients are pulled on demand by docker compose, but an
# image already present is used as it is: `docker pull` it to test the latest.
#
# The media clients carry CMSF and MPEG-TS through the relay and check what comes
# out. They are slow: per transport, stitcher-moq-media takes about 100s (one
# case leaves the catalog idle for 70s) and moq-net-media-ts about 45s.
#
# Override the client set via the CLIENTS env var; each line is
#   <name>|<image>|<space-separated transports>[|advisory]
# where a transport is "quic" or "webtransport". A 4th "advisory" field marks a
# client whose failures are NOT attributed to the relay (e.g. the client diverges
# from the draft we track): its row is still shown, but it does not affect the
# exit status.
set -eu

COMPOSE="docker compose -f interop/docker-compose.yml"
RELAY_IMAGE="${RELAY_IMAGE:-moq-relay:latest}"
# The published client images are linux/amd64 only, and on an arm64 host Docker
# refuses to pull some of them unasked. Set it empty for images built locally.
export CLIENT_PLATFORM="${CLIENT_PLATFORM-linux/amd64}"

# moq-dev-js is advisory: it fails subscribe-namespace-lifecycle because its
# namespace withdrawal does not reach the relay as a cancellation. The relay
# rightly keeps the namespace on a FIN alone (§6.4.2.2), and does withdraw it on
# a FIN and STOP_SENDING (§6.4.2.3), which is what that client means to send.
CLIENTS="${CLIENTS:-\
moq-dev-rs|ghcr.io/englishm/moq-interop-runner-moq-dev-rs-client:latest|quic webtransport
moq-dev-js|ghcr.io/englishm/moq-interop-runner-moq-dev-js-client:latest|webtransport|advisory
stitcher-moq-media|ghcr.io/englishm/moq-interop-runner-stitcher-moq-media-client:latest|quic webtransport
moq-net-media-ts|ghcr.io/englishm/moq-interop-runner-moq-net-media-ts-client:latest|quic webtransport}"

strip_ansi() { sed -E 's/\x1b\[[0-9;]*m//g'; }

# Map a transport name to the RELAY_URL the client should dial.
relay_url() {
	case "$1" in
	quic) echo "moqt://relay:4443" ;;
	webtransport) echo "https://relay:4443/moq" ;;
	*) echo "moqt://relay:4443" ;;
	esac
}

printf '%-18s %-13s %5s %5s %5s %5s  %s\n' CLIENT TRANSPORT PASS SKIP FAIL TOTAL RESULT
printf '%-18s %-13s %5s %5s %5s %5s  %s\n' ------ --------- ---- ---- ---- ----- ------

overall=0

# Iterate clients. IFS split on newline only so the transport list (with
# spaces) stays in one field.
OLDIFS=$IFS
IFS='
'
for line in $CLIENTS; do
	IFS='|'
	# shellcheck disable=SC2086
	set -- $line
	IFS=$OLDIFS
	name=$1
	image=$2
	transports=$3
	advisory=${4:-}

	for t in $transports; do
		url=$(relay_url "$t")
		log=$(RELAY_IMAGE="$RELAY_IMAGE" CLIENT_IMAGE="$image" \
			MOQT_TRANSPORT="$t" RELAY_URL="$url" \
			$COMPOSE up --abort-on-container-exit 2>&1 || true)
		$COMPOSE down -v >/dev/null 2>&1 || true

		tap=$(printf '%s\n' "$log" | strip_ansi | sed -n 's/^test-client-1[ ]*| //p')
		oks=$(printf '%s\n' "$tap" | grep -cE '^ok [0-9]' || true)
		skip=$(printf '%s\n' "$tap" | grep -cE '# SKIP' || true)
		fail=$(printf '%s\n' "$tap" | grep -cE '^not ok [0-9]' || true)
		pass=$((oks - skip))
		total=$((pass + skip + fail))

		bad=0
		if [ "$total" -eq 0 ]; then
			result="ERROR (no TAP — client image or connection failed)"
			bad=1
		elif [ "$fail" -gt 0 ]; then
			result="FAIL"
			bad=1
		elif [ "$skip" -gt 0 ]; then
			result="OK (with skips)"
		else
			result="OK"
		fi
		if [ -n "$advisory" ]; then
			result="$result [advisory]"
		elif [ "$bad" -eq 1 ]; then
			overall=1
		fi

		printf '%-18s %-13s %5d %5d %5d %5d  %s\n' \
			"$name" "$t" "$pass" "$skip" "$fail" "$total" "$result"
	done
done

echo
echo "PASS = test exercised and passed   SKIP = client opted out (its API/limitation)"
echo "FAIL = test ran and failed         ERROR = client never produced TAP"
echo "[advisory] rows are shown for visibility but do not affect the exit status."
echo
echo "For the full registered matrix (all clients, classified vs the target draft),"
echo "use the runner:  cd ../moq-interop-runner && make interop-relay RELAY=moq-go"

exit $overall
