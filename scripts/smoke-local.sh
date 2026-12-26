#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIND="${INLINE_SIDECAR_BIND:-127.0.0.1:29342}"
URL="${INLINE_SIDECAR_URL:-http://${BIND}}"
STORE="${INLINE_CLIENT_STORE:-}"
DATABASE="${MATRIX_INLINE_BRIDGE_DB:-}"
ADAPTER_PID=""
SCRATCH=""
ARGS=(--url "${URL}")

function cleanup {
	if [[ -n "${ADAPTER_PID}" ]]; then
		kill -TERM "${ADAPTER_PID}" 2>/dev/null || true
		wait "${ADAPTER_PID}" 2>/dev/null || true
	fi
	if [[ -n "${SCRATCH}" ]]; then
		rm -rf -- "${SCRATCH}"
	fi
}
trap cleanup EXIT
trap 'exit 1' INT TERM

if [[ "${1:-}" == "--start-adapter" ]]; then
	if [[ "${URL}" != "http://${BIND}" ]] || curl -q --noproxy '*' -s --max-time 2 "${URL}/health" >/dev/null; then
		echo "Use an unused local bind address for --start-adapter, or omit it to check a running service." >&2
		exit 1
	fi
	if [[ -z "${STORE}" ]]; then
		if [[ -n "${DATABASE}" ]]; then
			echo "Set INLINE_CLIENT_STORE to the adapter store paired with this bridge database." >&2
			exit 1
		fi
		SCRATCH=$(mktemp -d)
		STORE="${SCRATCH}/probe.sqlite3"
		ARGS+=(--fresh)
	fi
	mkdir -p "$(dirname "${STORE}")"
	# Compile first so a cold build cannot run out the health check timeout.
	binary=$(cd "${ROOT}" && cargo build --locked -p matrix-inline-adapter --message-format=json |
		jq -r 'select(.reason=="compiler-artifact" and .target.name=="matrix-inline-adapter") | .executable // empty')
	"${binary}" --bind "${BIND}" --store "${STORE}" \
		--api-base-url "${INLINE_API_BASE_URL:-https://api.inline.chat/v1}" \
		--realtime-url "${INLINE_REALTIME_URL:-wss://api.inline.chat/realtime}" &
	ADAPTER_PID=$!
elif [[ $# != 0 ]]; then
	echo "Usage: scripts/smoke-local.sh [--start-adapter]" >&2
	exit 1
fi

if [[ -n "${DATABASE}" ]]; then
	[[ "${DATABASE}" == /* ]] || DATABASE="${PWD}/${DATABASE}"
	ARGS+=(--bridge-db "${DATABASE}" --mxid "${MATRIX_INLINE_MXID:-}")
fi

echo "==> Waiting for adapter health"
for _ in $(seq 1 60); do
	if [[ -n "${ADAPTER_PID}" ]]; then
		kill -0 "${ADAPTER_PID}" || exit 1
	fi
	if curl -q --noproxy '*' -fsS --max-time 2 "${URL}/health" >/dev/null 2>&1; then
		break
	fi
	sleep 1
done

(cd "${ROOT}" && go run -tags goolm ./scripts/adaptercheck "${ARGS[@]}") | jq .
echo "Smoke check passed."
