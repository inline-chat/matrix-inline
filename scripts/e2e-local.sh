#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMMAND="${1:-}"
DEFAULT_E2E_ROOT="${ROOT}/data/e2e"
DEFAULT_PROJECT="matrix-inline-e2e"
if [[ "${COMMAND}" == fixture-* ]]; then
	DEFAULT_E2E_ROOT="${ROOT}/data/e2e-fixture"
	DEFAULT_PROJECT="matrix-inline-e2e-fixture"
fi
E2E_ROOT="${MATRIX_INLINE_E2E_ROOT:-${DEFAULT_E2E_ROOT}}"
if [[ "${E2E_ROOT}" != /* ]]; then
	E2E_ROOT="${ROOT}/${E2E_ROOT}"
fi
PROJECT="${MATRIX_INLINE_E2E_PROJECT:-${DEFAULT_PROJECT}}"

SYNAPSE_IMAGE="${MATRIX_INLINE_E2E_SYNAPSE_IMAGE:-matrixdotorg/synapse:latest}"
SYNAPSE_MEMORY="${MATRIX_INLINE_E2E_SYNAPSE_MEMORY:-768m}"
SYNAPSE_CPUS="${MATRIX_INLINE_E2E_SYNAPSE_CPUS:-1.0}"
SERVER_NAME="${MATRIX_INLINE_E2E_SERVER_NAME:-localhost}"
SYNAPSE_PORT="${MATRIX_INLINE_E2E_SYNAPSE_PORT:-18008}"
BRIDGE_PORT="${MATRIX_INLINE_E2E_BRIDGE_PORT:-29343}"
APPSERVICE_HOSTNAME="${MATRIX_INLINE_E2E_APPSERVICE_HOSTNAME:-0.0.0.0}"
APPSERVICE_ADDRESS="${MATRIX_INLINE_E2E_APPSERVICE_ADDRESS:-http://host.docker.internal:${BRIDGE_PORT}}"
HOMESERVER_ADDRESS="${MATRIX_INLINE_E2E_HOMESERVER_ADDRESS:-http://127.0.0.1:${SYNAPSE_PORT}}"

SIDECAR_BIND="${INLINE_SIDECAR_BIND:-127.0.0.1:29342}"
SIDECAR_URL="${INLINE_SIDECAR_URL:-http://${SIDECAR_BIND}}"
SIDECAR_MODE="${MATRIX_INLINE_E2E_SIDECAR:-rust}"
INLINE_API_BASE_URL="${INLINE_API_BASE_URL:-https://api.inline.chat/v1}"
INLINE_REALTIME_URL="${INLINE_REALTIME_URL:-wss://api.inline.chat/realtime}"

TEST_USER="${MATRIX_INLINE_E2E_USER:-alice}"
TEST_PASSWORD="${MATRIX_INLINE_E2E_PASSWORD:-matrix-inline-e2e-password}"
TEST_DEVICE_ID="${MATRIX_INLINE_E2E_DEVICE_ID:-matrix-inline-e2e}"

BIN_DIR="${E2E_ROOT}/bin"
RUN_DIR="${E2E_ROOT}/run"
LOG_DIR="${E2E_ROOT}/logs"
BRIDGE_DATA="${E2E_ROOT}/bridge"
SYNAPSE_DATA="${E2E_ROOT}/synapse"

BRIDGE_BIN="${BIN_DIR}/matrix-inline"
ADAPTER_BIN="${ROOT}/target/debug/matrix-inline-adapter"
FIXTURE_SIDECAR_BIN="${BIN_DIR}/matrix-inline-fixture-sidecar"
BRIDGE_CONFIG="${BRIDGE_DATA}/config.yaml"
BRIDGE_REGISTRATION="${BRIDGE_DATA}/registration.yaml"
SYNAPSE_CONFIG="${SYNAPSE_DATA}/homeserver.yaml"
SYNAPSE_REGISTRATION="${SYNAPSE_DATA}/matrix-inline-registration.yaml"
COMPOSE_FILE="${E2E_ROOT}/docker-compose.yml"
REGISTRATION_SECRET_FILE="${SYNAPSE_DATA}/registration_shared_secret"

function usage {
	cat <<EOF
Usage: scripts/e2e-local.sh <prepare|start|smoke|live-check|live-restart-check|fixture-check|fixture-restart-check|fixture-thread-check|fixture-status|fixture-logs|fixture-stop|status|logs|stop|restart>

Commands:
  prepare  Build host binaries and generate local Synapse/bridge configs.
  start    Start Synapse in Docker plus host bridge and adapter binaries.
  smoke    Start if needed, then verify adapter health and Matrix appservice bot round-trip.
  live-check
           After Inline login, verify adapter RPCs, bridge status, visible portals,
           and at least one bridged message when Inline history is available.
  live-restart-check
           Run live-check, restart the Rust adapter and Go bridge, then verify
           the existing Inline login reconnects.
  fixture-check
           Run a deterministic fake-sidecar E2E check for login, portals,
           backfill, outbound Matrix -> Inline, and inbound realtime delivery.
  fixture-restart-check
           Run fixture-check plus bridge/sidecar restart recovery and missed
           message catch-up checks.
  fixture-thread-check
           Check reply threads both ways against the fake sidecar, including a
           bridge restart, deletions and read receipts.
  fixture-status, fixture-logs, fixture-stop
           Inspect or stop the fixture E2E environment.
  status   Print local service status.
  logs     Tail bridge, adapter, and Synapse logs.
  stop     Stop host bridge/adapter and stop the Synapse container.
  restart  Stop then start the local E2E environment.

Data is stored under:
  ${E2E_ROOT}
EOF
}

function require_cmd {
	if ! command -v "$1" >/dev/null 2>&1; then
		echo "Missing required command: $1" >&2
		exit 1
	fi
}

function require_base_commands {
	require_cmd go
	require_cmd curl
	require_cmd jq
	if [[ "${SIDECAR_MODE}" != "fixture" ]]; then
		require_cmd cargo
	fi
}

function require_live_commands {
	require_cmd sqlite3
}

function require_docker_commands {
	require_cmd docker
}

function compose {
	docker compose -p "${PROJECT}" -f "${COMPOSE_FILE}" "$@"
}

function write_compose {
	mkdir -p "${E2E_ROOT}"
	cat >"${COMPOSE_FILE}" <<EOF
services:
  synapse:
    image: ${SYNAPSE_IMAGE}
    mem_limit: ${SYNAPSE_MEMORY}
    cpus: ${SYNAPSE_CPUS}
    environment:
      SYNAPSE_CONFIG_PATH: /data/homeserver.yaml
      # Synapse runs as whoever runs this script, so both can use its files.
      UID: "$(id -u)"
      GID: "$(id -g)"
    ports:
      - "127.0.0.1:${SYNAPSE_PORT}:8008"
    volumes:
      - "${SYNAPSE_DATA}:/data"
    extra_hosts:
      - "host.docker.internal:host-gateway"
EOF
}

function random_hex {
	if command -v openssl >/dev/null 2>&1; then
		openssl rand -hex 32
	else
		uuidgen | tr '[:upper:]' '[:lower:]' | tr -d '-'
	fi
}

function registration_secret {
	mkdir -p "$(dirname "${REGISTRATION_SECRET_FILE}")"
	if [[ ! -f "${REGISTRATION_SECRET_FILE}" ]]; then
		random_hex >"${REGISTRATION_SECRET_FILE}"
		chmod 600 "${REGISTRATION_SECRET_FILE}"
	fi
	cat "${REGISTRATION_SECRET_FILE}"
}

function build_binaries {
	mkdir -p "${BIN_DIR}"
	echo "==> Building Go bridge"
	(cd "${ROOT}" && go build -tags goolm -o "${BRIDGE_BIN}" ./cmd/matrix-inline)
	if [[ "${SIDECAR_MODE}" == "fixture" ]]; then
		echo "==> Building fixture sidecar"
		(cd "${ROOT}" && go build -tags goolm -o "${FIXTURE_SIDECAR_BIN}" ./scripts/e2efixture)
	else
		echo "==> Building Rust adapter"
		(cd "${ROOT}" && cargo build -p matrix-inline-adapter)
	fi
}

function patch_bridge_config {
	(cd "${ROOT}" && go run ./scripts/e2econfig patch-bridge \
		--config "${BRIDGE_CONFIG}" \
		--homeserver-address "${HOMESERVER_ADDRESS}" \
		--homeserver-domain "${SERVER_NAME}" \
		--appservice-address "${APPSERVICE_ADDRESS}" \
		--appservice-hostname "${APPSERVICE_HOSTNAME}" \
		--appservice-port "${BRIDGE_PORT}" \
		--sidecar-url "${SIDECAR_URL}" \
		--database-uri "file:${BRIDGE_DATA}/matrix-inline.db?_txlock=immediate" \
		--admin-localpart "${TEST_USER}")
}

function assert_bridge_config {
	local configured_sidecar
	configured_sidecar=$(bridge_config_value network.sidecar_url)
	if [[ "${configured_sidecar}" != "${SIDECAR_URL}" ]]; then
		echo "Generated bridge config sidecar_url is ${configured_sidecar}, expected ${SIDECAR_URL}" >&2
		return 1
	fi
}

function generate_bridge_config {
	mkdir -p "${BRIDGE_DATA}"
	if [[ ! -f "${BRIDGE_CONFIG}" ]]; then
		"${BRIDGE_BIN}" -c "${BRIDGE_CONFIG}" -e
	fi

	patch_bridge_config

	if [[ ! -f "${BRIDGE_REGISTRATION}" ]]; then
		"${BRIDGE_BIN}" -g -c "${BRIDGE_CONFIG}" -r "${BRIDGE_REGISTRATION}"
	fi
	patch_bridge_config
	assert_bridge_config
	cp "${BRIDGE_REGISTRATION}" "${SYNAPSE_REGISTRATION}"
}

function generate_synapse_config {
	mkdir -p "${SYNAPSE_DATA}"
	if [[ ! -f "${SYNAPSE_CONFIG}" ]]; then
		echo "==> Generating Synapse config with ${SYNAPSE_IMAGE}"
		docker run --rm \
			-v "${SYNAPSE_DATA}:/data" \
			-e "SYNAPSE_SERVER_NAME=${SERVER_NAME}" \
			-e "SYNAPSE_REPORT_STATS=no" \
			-e "UID=$(id -u)" \
			-e "GID=$(id -g)" \
			"${SYNAPSE_IMAGE}" generate
	fi

	(cd "${ROOT}" && go run ./scripts/e2econfig patch-synapse \
		--config "${SYNAPSE_CONFIG}" \
		--registration-path "/data/$(basename "${SYNAPSE_REGISTRATION}")" \
		--public-base-url "${HOMESERVER_ADDRESS}/" \
		--registration-shared-secret "$(registration_secret)")
}

function prepare {
	require_base_commands
	require_docker_commands
	mkdir -p "${RUN_DIR}" "${LOG_DIR}" "${BRIDGE_DATA}" "${SYNAPSE_DATA}"
	write_compose
	build_binaries
	generate_bridge_config
	generate_synapse_config
	echo "Prepared local E2E environment under ${E2E_ROOT}"
}

function wait_for_http {
	local name=$1 url=$2
	echo "==> Waiting for ${name}: ${url}"
	for _ in $(seq 1 90); do
		if curl -fsS "${url}" >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for ${name}: ${url}" >&2
	return 1
}

function wait_for_tcp {
	local name=$1 host=$2 port=$3
	echo "==> Waiting for ${name}: ${host}:${port}"
	for _ in $(seq 1 60); do
		if bash -c ":</dev/tcp/${host}/${port}" >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for ${name}: ${host}:${port}" >&2
	return 1
}

function ensure_test_user {
	local output
	echo "==> Ensuring Matrix test user @${TEST_USER}:${SERVER_NAME}"
	set +e
	output=$(compose exec -T synapse register_new_matrix_user \
		-u "${TEST_USER}" \
		-p "${TEST_PASSWORD}" \
		-a \
		-c /data/homeserver.yaml \
		http://localhost:8008 2>&1)
	local code=$?
	set -e
	if [[ "${code}" == "0" ]]; then
		return 0
	fi
	if grep -qi "already" <<<"${output}"; then
		return 0
	fi
	echo "${output}" >&2
	return "${code}"
}

function read_pid {
	local file=$1
	if [[ -f "${file}" ]]; then
		cat "${file}"
	fi
}

function process_running {
	local pid=$1
	[[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null
}

function start_background {
	local log_file=$1
	shift

	if command -v setsid >/dev/null 2>&1; then
		nohup setsid "$@" >"${log_file}" 2>&1 </dev/null &
	elif command -v perl >/dev/null 2>&1; then
		nohup perl -MPOSIX=setsid -e 'setsid() or die "setsid: $!"; exec @ARGV; die "exec: $!"' "$@" >"${log_file}" 2>&1 </dev/null &
	else
		nohup "$@" >"${log_file}" 2>&1 </dev/null &
	fi
	echo $!
}

function start_adapter {
	local pid_file="${RUN_DIR}/adapter.pid"
	local pid
	pid=$(read_pid "${pid_file}")
	if process_running "${pid}"; then
		echo "==> Adapter already running (${pid})"
		return 0
	fi

	if [[ "${SIDECAR_MODE}" == "fixture" ]]; then
		echo "==> Starting fixture sidecar"
		mkdir -p "${BRIDGE_DATA}/inline-client" "${LOG_DIR}" "${RUN_DIR}"
		start_background "${LOG_DIR}/adapter.log" \
			"${FIXTURE_SIDECAR_BIN}" \
			--bind "${SIDECAR_BIND}" \
			--state "${BRIDGE_DATA}/fixture-sidecar.json" >"${pid_file}"
		wait_for_http "fixture sidecar health" "${SIDECAR_URL}/health"
		return 0
	fi

	echo "==> Starting Rust adapter"
	mkdir -p "${BRIDGE_DATA}/inline-client" "${LOG_DIR}" "${RUN_DIR}"
	start_background "${LOG_DIR}/adapter.log" \
		env RUST_LOG="${RUST_LOG:-info}" \
		"${ADAPTER_BIN}" \
		--bind "${SIDECAR_BIND}" \
		--store "${BRIDGE_DATA}/inline-client/inline-client.sqlite3" \
		--api-base-url "${INLINE_API_BASE_URL}" \
		--realtime-url "${INLINE_REALTIME_URL}" >"${pid_file}"
	wait_for_http "adapter health" "${SIDECAR_URL}/health"
}

function start_bridge {
	local pid_file="${RUN_DIR}/bridge.pid"
	local pid
	pid=$(read_pid "${pid_file}")
	if process_running "${pid}"; then
		echo "==> Bridge already running (${pid})"
		return 0
	fi

	echo "==> Starting Go bridge"
	start_background "${LOG_DIR}/bridge.log" \
		env BRIDGEV2=1 INLINE_SIDECAR_URL="${SIDECAR_URL}" \
		"${BRIDGE_BIN}" -c "${BRIDGE_CONFIG}" -r "${BRIDGE_REGISTRATION}" >"${pid_file}"
	wait_for_tcp "bridge appservice" "127.0.0.1" "${BRIDGE_PORT}"
}

function start {
	prepare
	echo "==> Starting Synapse"
	compose up -d synapse
	wait_for_http "Synapse" "${HOMESERVER_ADDRESS}/_matrix/client/versions"
	ensure_test_user
	start_adapter
	start_bridge
	echo "Local E2E environment is running."
}

function stop_pid {
	local name=$1 pid_file=$2
	local pid
	pid=$(read_pid "${pid_file}")
	if process_running "${pid}"; then
		echo "==> Stopping ${name} (${pid})"
		kill -TERM "${pid}" 2>/dev/null || true
		for _ in $(seq 1 20); do
			if ! process_running "${pid}"; then
				break
			fi
			sleep 0.5
		done
		wait "${pid}" 2>/dev/null || true
	fi
}

function stop {
	stop_pid "bridge" "${RUN_DIR}/bridge.pid"
	stop_pid "adapter" "${RUN_DIR}/adapter.pid"
	if [[ -f "${COMPOSE_FILE}" ]]; then
		echo "==> Stopping Synapse"
		compose stop synapse >/dev/null || true
	fi
}

function restart {
	stop
	start
}

function matrix_login_token {
	local body response
	body=$(jq -nc \
		--arg user "${TEST_USER}" \
		--arg password "${TEST_PASSWORD}" \
		--arg device "${TEST_DEVICE_ID}" \
		'{type:"m.login.password", identifier:{type:"m.id.user", user:$user}, password:$password, device_id:$device}')
	response=$(curl -fsS \
		-H "Content-Type: application/json" \
		-d "${body}" \
		"${HOMESERVER_ADDRESS}/_matrix/client/v3/login")
	jq -r '.access_token' <<<"${response}"
}

function matrix_auth_json {
	local token=$1 method=$2 path=$3 body=${4:-}
	local -a args=(-fsS -X "${method}" -H "Authorization: Bearer ${token}")
	if [[ "${method}" == PUT && "${path}" == */send/m.room.message/* ]]; then
		# Synapse rate-limits bursts of commands. Respect Retry-After and
		# retry only a send with the same Matrix transaction ID.
		args+=(--retry 5 --retry-max-time 60)
	fi
	if [[ -n "${body}" ]]; then
		args+=(-H "Content-Type: application/json" -d "${body}")
	fi
	curl "${args[@]}" "${HOMESERVER_ADDRESS}${path}"
}

function test_user_mxid {
	echo "@${TEST_USER}:${SERVER_NAME}"
}

function provisioning_json {
	local token=$1 method=$2 path=$3 body=${4:-}
	local user_param
	user_param=$(uri_encode "$(test_user_mxid)")
	if [[ -n "${body}" ]]; then
		curl -fsS \
			-X "${method}" \
			-H "Authorization: Bearer ${token}" \
			-H "Content-Type: application/json" \
			-d "${body}" \
			"http://127.0.0.1:${BRIDGE_PORT}/_matrix/provision${path}?user_id=${user_param}"
	else
		curl -fsS \
			-X "${method}" \
			-H "Authorization: Bearer ${token}" \
			"http://127.0.0.1:${BRIDGE_PORT}/_matrix/provision${path}?user_id=${user_param}"
	fi
}

function create_management_room {
	local token=$1 bot_mxid=$2 name=$3
	local room_body
	room_body=$(jq -nc \
		--arg bot "${bot_mxid}" \
		--arg name "${name}" \
		'{preset:"private_chat", is_direct:true, invite:[$bot], name:$name}')
	matrix_auth_json "${token}" POST "/_matrix/client/v3/createRoom" "${room_body}" | jq -r '.room_id'
}

function send_matrix_text {
	local token=$1 room_id=$2 body=$3
	send_matrix_content "${token}" "${room_id}" "$(jq -nc --arg body "${body}" '{msgtype:"m.text", body:$body}')"
}

function matrix_join_room {
	local token=$1 room_id=$2
	local encoded_room
	encoded_room=$(uri_encode "${room_id}")
	matrix_auth_json "${token}" POST "/_matrix/client/v3/rooms/${encoded_room}/join" "{}" >/dev/null
}

function wait_for_room_message_body {
	local token=$1 room_id=$2 pattern=$3
	local encoded_room response
	encoded_room=$(uri_encode "${room_id}")
	for _ in $(seq 1 60); do
		response=$(matrix_auth_json "${token}" GET "/_matrix/client/v3/rooms/${encoded_room}/messages?dir=b&limit=50")
		if jq -e --arg pattern "${pattern}" '
			($pattern | ascii_downcase) as $needle
			|
			.chunk[]?
			| (.content.body? // "")
			| ascii_downcase
			| select(contains($needle))
		' >/dev/null <<<"${response}"; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for Matrix room message containing ${pattern}" >&2
	return 1
}

function check_adapter {
	(cd "${ROOT}" && go run -tags goolm ./scripts/adaptercheck \
		--url "${SIDECAR_URL}" --bridge-db "${BRIDGE_DATA}/matrix-inline.db" \
		--mxid "@${TEST_USER}:${SERVER_NAME}" "$@")
}

function uri_encode {
	jq -rn --arg value "$1" '$value|@uri'
}

function registration_value {
	(cd "${ROOT}" && go run ./scripts/e2econfig get --config "${BRIDGE_REGISTRATION}" --path "$1")
}

function bridge_config_value {
	(cd "${ROOT}" && go run ./scripts/e2econfig get --config "${BRIDGE_CONFIG}" --path "$1")
}

function wait_for_bot_message {
	local token=$1 room_id=$2 bot_mxid=$3 pattern=$4
	local encoded_room response
	encoded_room=$(uri_encode "${room_id}")
	for _ in $(seq 1 45); do
		response=$(matrix_auth_json "${token}" GET "/_matrix/client/v3/rooms/${encoded_room}/messages?dir=b&limit=30")
		if jq -e --arg sender "${bot_mxid}" --arg pattern "${pattern}" '
			.chunk[]?
			| select(.sender == $sender)
			| (.content.body? // "")
			| select(test($pattern; "i"))
		' >/dev/null <<<"${response}"; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for bot message matching ${pattern}" >&2
	return 1
}

function bridge_db_scalar {
	local query=$1
	sqlite3 -readonly -cmd ".timeout 5000" "${BRIDGE_DATA}/matrix-inline.db" "${query}"
}

function bridge_portal_rooms_json {
	bridge_db_scalar "SELECT mxid FROM portal WHERE mxid IS NOT NULL AND mxid <> '' ORDER BY mxid;" \
		| jq -Rsc 'split("\n") | map(select(length > 0))'
}

function matrix_visible_portal_count {
	local token=$1 portals_json=$2
	local sync_response
	sync_response=$(matrix_auth_json "${token}" GET "/_matrix/client/v3/sync?timeout=0")
	jq -r --argjson portals "${portals_json}" '
		[(((.rooms.join // {}) + (.rooms.invite // {})) | keys[]) as $room
			| select($portals | index($room))]
		| length
	' <<<"${sync_response}"
}

function wait_for_bridge_delivery {
	local token=$1 dialog_count=$2 sampled_history_count=$3
	local min_portals min_messages wait_seconds db_portals visible_portals bridged_messages rooms_json
	min_portals="${MATRIX_INLINE_E2E_MIN_VISIBLE_PORTALS:-1}"
	min_messages="${MATRIX_INLINE_E2E_MIN_BRIDGED_MESSAGES:-0}"
	wait_seconds="${MATRIX_INLINE_E2E_BRIDGE_WAIT_SECONDS:-120}"

	if [[ "${dialog_count}" == "0" ]]; then
		return 0
	fi
	if (( sampled_history_count > 0 && min_messages == 0 )); then
		min_messages=1
	fi

	echo "==> Waiting for Matrix-visible portal delivery"
	for _ in $(seq 1 "${wait_seconds}"); do
		rooms_json=$(bridge_portal_rooms_json)
		db_portals=$(jq -r 'length' <<<"${rooms_json}")
		visible_portals=$(matrix_visible_portal_count "${token}" "${rooms_json}")
		bridged_messages=$(bridge_db_scalar "SELECT COUNT(*) FROM message;")

		if (( db_portals >= min_portals && visible_portals >= min_portals && bridged_messages >= min_messages )); then
			echo "Bridge portals visible: ${visible_portals}/${db_portals}; bridged messages: ${bridged_messages}"
			return 0
		fi
		sleep 1
	done

	echo "Bridge delivery check failed after ${wait_seconds}s." >&2
	echo "Portal rooms in bridge DB: ${db_portals:-0}" >&2
	echo "Portal rooms visible to Matrix user: ${visible_portals:-0}" >&2
	echo "Bridged message rows: ${bridged_messages:-0}" >&2
	echo "Expected at least ${min_portals} visible portal(s) and ${min_messages} bridged message row(s)." >&2
	echo "If bridge DB portals exist but visible portals are 0, portal rooms may be missing the Matrix user's invite/join membership." >&2
	return 1
}

function wait_for_portal_room {
	local chat_id=$1
	local room_id
	for _ in $(seq 1 120); do
		room_id=$(bridge_db_scalar "SELECT mxid FROM portal WHERE id = '${chat_id}' AND mxid IS NOT NULL AND mxid <> '' LIMIT 1;")
		if [[ -n "${room_id}" ]]; then
			echo "${room_id}"
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for portal room for Inline chat ${chat_id}" >&2
	return 1
}

function fixture_sent_count {
	curl -fsS "${SIDECAR_URL}/fixture/sent" | jq -r '.sent_texts | length'
}

function fixture_event_client_count {
	curl -fsS "${SIDECAR_URL}/fixture/status" | jq -r '.event_clients'
}

function wait_for_fixture_sent_count {
	local min_count=$1
	local count
	for _ in $(seq 1 60); do
		count=$(fixture_sent_count)
		if (( count >= min_count )); then
			echo "Fixture sidecar recorded ${count} outbound send(s)."
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for fixture sidecar to record ${min_count} outbound send(s)." >&2
	return 1
}

function wait_for_fixture_event_clients {
	local min_count=${1:-1}
	local count
	for _ in $(seq 1 60); do
		count=$(fixture_event_client_count)
		if (( count >= min_count )); then
			echo "Fixture sidecar has ${count} realtime event client(s)."
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for fixture sidecar to have ${min_count} realtime event client(s)." >&2
	return 1
}

function fixture_push_message {
	local chat_id=$1 text=$2
	local body
	body=$(jq -nc --argjson chat_id "${chat_id}" --arg text "${text}" '{chat_id:$chat_id, text:$text}')
	curl -fsS \
		-X POST \
		-H "Content-Type: application/json" \
		-d "${body}" \
		"${SIDECAR_URL}/fixture/push-message" >/dev/null
}

function fixture_login {
	local token=$1
	local start_response login_id step_id step_type contact_response code_response
	echo "==> Logging into fixture sidecar through bridge provisioning"
	start_response=$(provisioning_json "${token}" POST "/v3/login/start/chat.inline.matrix.email")
	login_id=$(jq -r '.login_id' <<<"${start_response}")
	step_id=$(jq -r '.step_id' <<<"${start_response}")
	step_type=$(jq -r '.type' <<<"${start_response}")
	if [[ -z "${login_id}" || "${login_id}" == "null" ]]; then
		echo "Provisioning login start did not return a login_id:" >&2
		jq . >&2 <<<"${start_response}"
		return 1
	fi

	contact_response=$(provisioning_json "${token}" POST "/v3/login/step/${login_id}/${step_id}/${step_type}" '{"email":"fixture@example.com"}')
	step_id=$(jq -r '.step_id' <<<"${contact_response}")
	step_type=$(jq -r '.type' <<<"${contact_response}")
	code_response=$(provisioning_json "${token}" POST "/v3/login/step/${login_id}/${step_id}/${step_type}" '{"verification_code":"123456"}')
	if [[ "$(jq -r '.type' <<<"${code_response}")" != "complete" ]]; then
		echo "Provisioning fixture login did not complete:" >&2
		jq . >&2 <<<"${code_response}"
		return 1
	fi
	echo "Fixture login completed as $(jq -r '.complete.user_login_id // "unknown"' <<<"${code_response}")."
}

function fixture_ensure_login {
	local token=$1
	local whoami_count
	whoami_count=$(provisioning_json "${token}" GET "/v3/whoami" | jq -r '.logins | length')
	if (( whoami_count == 0 )); then
		fixture_login "${token}"
		whoami_count=$(provisioning_json "${token}" GET "/v3/whoami" | jq -r '.logins | length')
	else
		echo "Fixture login already exists; reusing it."
	fi
	if (( whoami_count == 0 )); then
		echo "Provisioning whoami returned no logins after fixture login." >&2
		return 1
	fi
}

function fixture_prepare_logged_in_portals {
	local token=$1 bot_mxid=$2
	local dm_room group_room
	check_management_room "${token}" "${bot_mxid}"
	fixture_ensure_login "${token}"

	echo "==> Waiting for fixture portals and backfilled messages"
	wait_for_bridge_delivery "${token}" 2 1
	dm_room=$(wait_for_portal_room 101)
	group_room=$(wait_for_portal_room 202)
	matrix_join_room "${token}" "${dm_room}"
	matrix_join_room "${token}" "${group_room}"
	wait_for_room_message_body "${token}" "${dm_room}" "fixture dm hello"
	wait_for_room_message_body "${token}" "${group_room}" "fixture group hello"
	FIXTURE_DM_ROOM="${dm_room}"
	FIXTURE_GROUP_ROOM="${group_room}"
}

function smoke {
	start
	local token bot_localpart
	token=$(matrix_login_token)
	bot_localpart=$(bridge_config_value appservice.bot.username)
	check_management_room "${token}" "@${bot_localpart}:${SERVER_NAME}"
}

function check_management_room {
	local token=$1 bot_mxid=$2 room_id
	echo "==> Checking adapter and any existing test login"
	local result expected
	result=$(check_adapter)
	echo "${result}" | jq .
	expected="not logged in"
	if jq -e '.login' >/dev/null <<<"${result}"; then
		# Match a login entry, never the greeting from the Inline bridge bot.
		expected='[(]Inline[)] -'
	fi

	echo "==> Creating management room with ${bot_mxid}"
	room_id=$(create_management_room "${token}" "${bot_mxid}" "matrix-inline e2e management")
	wait_for_bot_message "${token}" "${room_id}" "${bot_mxid}" "Inline bridge bot|management room|Use .*help"

	echo "==> Sending command through Matrix appservice transaction"
	send_matrix_text "${token}" "${room_id}" "!inline list-logins"
	wait_for_bot_message "${token}" "${room_id}" "${bot_mxid}" "${expected}"

	echo "Local Matrix/appservice smoke check passed."
}

function live_assert_logged_in_adapter {
	local result dialog_count message_count token=${1:-} bot_localpart bot_mxid room_id
	echo "==> Checking this user's Inline login, profile and adapter requests"
	result=$(check_adapter --live --dialogs "${MATRIX_INLINE_E2E_DIALOG_LIMIT:-20}" --history "${MATRIX_INLINE_E2E_HISTORY_LIMIT:-5}")
	echo "${result}" | jq .
	dialog_count=$(jq -r '.dialogs' <<<"${result}")
	message_count=$(jq -r '.messages' <<<"${result}")
	if [[ "${dialog_count}" == "0" && "${MATRIX_INLINE_E2E_ALLOW_EMPTY_DIALOGS:-0}" != "1" ]]; then
		echo "No Inline dialogs returned. Set MATRIX_INLINE_E2E_ALLOW_EMPTY_DIALOGS=1 only for an intentionally empty account." >&2
		return 1
	fi

	if [[ -z "${token}" ]]; then
		token=$(matrix_login_token)
	fi
	bot_localpart=$(bridge_config_value appservice.bot.username)
	bot_mxid="@${bot_localpart}:${SERVER_NAME}"

	echo "==> Checking bridge-visible Inline status through Matrix"
	room_id=$(create_management_room "${token}" "${bot_mxid}" "matrix-inline e2e live check")
	wait_for_bot_message "${token}" "${room_id}" "${bot_mxid}" "Inline bridge bot|management room|Use .*help"
	send_matrix_text "${token}" "${room_id}" "!inline inline-status"
	wait_for_bot_message "${token}" "${room_id}" "${bot_mxid}" 'Sidecar: `?(Connected|Reconnecting)'

	wait_for_bridge_delivery "${token}" "${dialog_count}" "${message_count}"

	echo "Live Inline adapter check passed."
}

function live_check {
	start
	require_live_commands
	live_assert_logged_in_adapter
}

function live_restart_check {
	start
	require_live_commands
	live_assert_logged_in_adapter

	echo "==> Restarting Rust adapter and Go bridge"
	stop_pid "bridge" "${RUN_DIR}/bridge.pid"
	stop_pid "adapter" "${RUN_DIR}/adapter.pid"
	start_adapter
	start_bridge
	live_assert_logged_in_adapter

	echo "Live Inline adapter restart check passed."
}

# The bridge asks whoami to tell a person refused by one room from one its
# registration doesn't cover. Synapse must refuse the message in both cases, and
# whoami only in the second.
function fixture_check_refusals {
	local token=$1 room=$2 text=$3
	local room_path other as_token ghost uncovered user
	echo "==> Checking how Synapse refuses a banned and an uncovered person"
	room_path="/_matrix/client/v3/rooms/$(uri_encode "${room}")"
	as_token=$(registration_value as_token)
	ghost=$(matrix_auth_json "${token}" GET "${room_path}/messages?dir=b&limit=50" |
		jq -er --arg text "${text}" '[.chunk[] | select(.content.body == $text)][0].sender')
	uncovered="@uncovered:${SERVER_NAME}"
	other=$(curl -fsS -X POST -H "Authorization: Bearer ${as_token}" -H "Content-Type: application/json" \
		-d "$(jq -nc --arg user "${ghost}" '{preset:"private_chat",invite:[$user]}')" \
		"${HOMESERVER_ADDRESS}/_matrix/client/v3/createRoom" | jq -er .room_id)
	room_path="/_matrix/client/v3/rooms/$(uri_encode "${other}")"
	curl -fsS -X POST -H "Authorization: Bearer ${as_token}" -H "Content-Type: application/json" \
		-d "$(jq -nc --arg user "${ghost}" '{user_id:$user}')" "${HOMESERVER_ADDRESS}${room_path}/ban" >/dev/null
	for user in "${ghost}" "${uncovered}"; do
		fixture_as_status "${as_token}" "${user}" PUT "${room_path}/send/m.room.message/refusal$(date +%s)" 403 '{"msgtype":"m.text","body":"refused"}'
	done
	fixture_as_status "${as_token}" "${ghost}" GET "/_matrix/client/v3/account/whoami" 200
	fixture_as_status "${as_token}" "${uncovered}" GET "/_matrix/client/v3/account/whoami" 403
}

function fixture_as_status {
	local as_token=$1 user=$2 method=$3 path=$4 want=$5 body=${6:-}
	local response status
	response=$(curl -sS -w '\n%{http_code}' -X "${method}" -H "Authorization: Bearer ${as_token}" \
		-H "Content-Type: application/json" ${body:+-d "${body}"} \
		"${HOMESERVER_ADDRESS}${path}?user_id=$(uri_encode "${user}")")
	status=${response##*$'\n'}
	if [[ "${status}" != "${want}" ]] || { [[ "${want}" == 403 ]] && ! grep -q '"M_FORBIDDEN"' <<<"${response}"; }; then
		echo "Synapse answered ${method} ${path} as ${user} with ${response}, want ${want}" >&2
		exit 1
	fi
}

function fixture_check {
	SIDECAR_MODE=fixture
	require_live_commands
	start

	local token bot_localpart bot_mxid dm_room initial_sent_count final_sent_count inbound_text
	token=$(matrix_login_token)
	bot_localpart=$(bridge_config_value appservice.bot.username)
	bot_mxid="@${bot_localpart}:${SERVER_NAME}"

	fixture_prepare_logged_in_portals "${token}" "${bot_mxid}"
	dm_room="${FIXTURE_DM_ROOM}"

	# Exercise the same account checks as a live login against the fixture.
	live_assert_logged_in_adapter "${token}"

	echo "==> Sending Matrix outbound message through DM portal"
	initial_sent_count=$(fixture_sent_count)
	send_matrix_text "${token}" "${dm_room}" "fixture outbound from matrix"
	final_sent_count=$((initial_sent_count + 1))
	wait_for_fixture_sent_count "${final_sent_count}"

	echo "==> Pushing fixture realtime inbound message"
	inbound_text="fixture realtime inbound $(date +%s)"
	wait_for_fixture_event_clients 1
	# Exercise delivery through Synapse on both sides of the WebSocket
	# library's 32 KiB default. Check the prefix and Matrix's size notice.
	local large_prefix="large inline $(date +%s) "
	fixture_push_message 101 "${large_prefix}$(printf '%034000d' 0)"
	wait_for_room_message_body "${token}" "${dm_room}" "${large_prefix}"
	wait_for_room_message_body "${token}" "${dm_room}" "message cut off, open Inline to read the rest"

	local upload_limit caption media
	upload_limit=$(matrix_auth_json "${token}" GET "/_matrix/client/v1/media/config" | jq -er '.["m.upload.size"] // 0 | select(type == "number") | floor')
	if (( upload_limit > 0 && upload_limit < 100 * 1024 * 1024 )); then
		echo "==> Checking a file one byte over the Synapse upload limit"
		caption="fixture file caption $(date +%s)"
		media=$(jq -nc --arg text "${caption}" --argjson size "$((upload_limit + 1))" '{chat_id:101,text:$text,declared_file_size:$size}')
		fixture_post "/fixture/push-message" "${media}" >/dev/null
		wait_for_room_message_body "${token}" "${dm_room}" "$(printf '[Inline media unavailable: fixture-upload-limit.txt]\n%s' "${caption}")"
	fi
	fixture_push_message 101 "${inbound_text}"
	wait_for_room_message_body "${token}" "${dm_room}" "${inbound_text}"

	fixture_check_refusals "${token}" "${dm_room}" "${inbound_text}"

	echo "==> Checking command privacy in a separate fixture management room"
	local privacy_room visibility_path
	privacy_room=$(create_management_room "${token}" "${bot_mxid}" "matrix-inline fixture privacy")
	wait_for_bot_message "${token}" "${privacy_room}" "${bot_mxid}" "Inline bridge bot|management room|Use .*help"
	visibility_path="/_matrix/client/v3/rooms/$(uri_encode "${privacy_room}")/state/m.room.history_visibility"
	matrix_auth_json "${token}" PUT "${visibility_path}" '{"history_visibility":"world_readable"}' >/dev/null
	send_matrix_text "${token}" "${privacy_room}" "!inline inline-settings"
	wait_for_bot_message "${token}" "${privacy_room}" "${bot_mxid}" "Send this command in a private room"
	matrix_auth_json "${token}" PUT "${visibility_path}" '{"history_visibility":"joined"}' >/dev/null
	send_matrix_text "${token}" "${privacy_room}" "!inline inline-settings"
	wait_for_bot_message "${token}" "${privacy_room}" "${bot_mxid}" "Inline settings.*|Hidden chats:"

	echo "Fixture Matrix/appservice portal and message flow passed."
}

function fixture_restart_check {
	SIDECAR_MODE=fixture
	require_live_commands
	start

	local token bot_localpart bot_mxid dm_room catchup_text realtime_text
	token=$(matrix_login_token)
	bot_localpart=$(bridge_config_value appservice.bot.username)
	bot_mxid="@${bot_localpart}:${SERVER_NAME}"
	fixture_prepare_logged_in_portals "${token}" "${bot_mxid}"
	dm_room="${FIXTURE_DM_ROOM}"

	echo "==> Stopping Go bridge and queuing fixture message while bridge is down"
	stop_pid "bridge" "${RUN_DIR}/bridge.pid"
	catchup_text="fixture catchup after bridge restart $(date +%s)"
	fixture_push_message 101 "${catchup_text}"

	echo "==> Restarting Go bridge and waiting for missed message catch-up"
	start_bridge
	wait_for_room_message_body "${token}" "${dm_room}" "${catchup_text}"

	echo "==> Restarting bridge and fixture sidecar, then verifying realtime resumes"
	stop_pid "bridge" "${RUN_DIR}/bridge.pid"
	stop_pid "adapter" "${RUN_DIR}/adapter.pid"
	start_adapter
	start_bridge
	fixture_ensure_login "${token}"
	realtime_text="fixture realtime after full restart $(date +%s)"
	wait_for_fixture_event_clients 1
	fixture_push_message 101 "${realtime_text}"
	wait_for_room_message_body "${token}" "${dm_room}" "${realtime_text}"

	echo "Fixture restart recovery and catch-up check passed."
}

function fixture_post {
	local path=$1 body=$2
	curl -fsS -X POST -H "Content-Type: application/json" -d "${body}" "${SIDECAR_URL}${path}"
}

# fixture_push_thread_reply <chat> <message> <text> [extra JSON fields]
function fixture_push_thread_reply {
	local chat_id=$1 message_id=$2 text=$3 extra=${4:-"{}"}
	local body
	body=$(jq -nc --argjson chat_id "${chat_id}" --argjson message_id "${message_id}" --arg text "${text}" --argjson extra "${extra}" \
		'{chat_id:$chat_id, reply_in_thread_to:$message_id, text:$text} + $extra')
	fixture_post "/fixture/push-message" "${body}"
}

function matrix_event_by_body {
	local token=$1 room_id=$2 text=$3
	matrix_auth_json "${token}" GET "/_matrix/client/v3/rooms/$(uri_encode "${room_id}")/messages?dir=b&limit=100" \
		| jq -c --arg text "${text}" '[.chunk[] | select(.type == "m.room.message" and .content.body == $text)]'
}

# wait_for_matrix_event prints the only event with this body.
function wait_for_matrix_event {
	local token=$1 room_id=$2 text=$3
	local events
	for _ in $(seq 1 60); do
		events=$(matrix_event_by_body "${token}" "${room_id}" "${text}")
		if [[ "$(jq 'length' <<<"${events}")" != "0" ]]; then
			break
		fi
		sleep 1
	done
	if [[ "$(jq 'length' <<<"${events}")" != "1" ]]; then
		echo "Expected one Matrix message \"${text}\", found $(jq 'length' <<<"${events}")" >&2
		return 1
	fi
	jq -c '.[0]' <<<"${events}"
}

function assert_in_thread {
	local token=$1 room_id=$2 text=$3 root=$4
	local found
	found=$(wait_for_matrix_event "${token}" "${room_id}" "${text}")
	if ! jq -e --arg root "${root}" '.content["m.relates_to"] | .rel_type == "m.thread" and .event_id == $root' >/dev/null <<<"${found}"; then
		echo "\"${text}\" isn't in the thread of ${root}:" >&2
		jq .content >&2 <<<"${found}"
		return 1
	fi
	echo "In the thread: ${text}"
}

# settle_room waits for a fresh message to come through, so everything Inline
# sent before it has been handled.
function settle_room {
	local token=$1 room_id=$2 chat_id=$3
	local marker="marker ${RANDOM}${RANDOM}"
	fixture_push_message "${chat_id}" "${marker}"
	wait_for_matrix_event "${token}" "${room_id}" "${marker}" >/dev/null
}

function send_matrix_content {
	local token=$1 room_id=$2 content=$3
	matrix_auth_json "${token}" PUT \
		"/_matrix/client/v3/rooms/$(uri_encode "${room_id}")/send/m.room.message/e2e-$(date +%s)-${RANDOM}${RANDOM}" "${content}" >/dev/null
}

# matrix_thread_content <text> <thread root> <replied-to event> <is fallback>
function matrix_thread_content {
	jq -nc --arg body "$1" --arg root "$2" --arg reply "$3" --argjson fallback "$4" \
		'{msgtype:"m.text", body:$body, "m.relates_to":{rel_type:"m.thread", event_id:$root, is_falling_back:$fallback, "m.in_reply_to":{event_id:$reply}}}'
}

# assert_fixture_sent <text> <chat> <quoted message or null>
function assert_fixture_sent {
	local text=$1 chat_id=$2 reply_to=$3
	local found="[]"
	for _ in $(seq 1 60); do
		found=$(curl -fsS "${SIDECAR_URL}/fixture/sent" | jq -c --arg text "${text}" '[.sent_texts[]? | select(.text == $text)]')
		if [[ "${found}" != "[]" ]]; then
			break
		fi
		sleep 1
	done
	if ! jq -e --argjson chat_id "${chat_id}" --argjson reply_to "${reply_to}" \
		'length == 1 and .[0].chat_id == $chat_id and .[0].reply_to_message_id == $reply_to' >/dev/null <<<"${found}"; then
		echo "Expected \"${text}\" once in Inline chat ${chat_id} quoting ${reply_to}, got ${found}" >&2
		return 1
	fi
	echo "In Inline chat ${chat_id}: ${text}"
}

function wait_for_fixture_pin {
	local token=$1 room_id=$2 event_id=$3 expected=$4
	local endpoint="/_matrix/client/v3/rooms/$(uri_encode "${room_id}")/state/m.room.pinned_events"
	local pins=""
	for _ in $(seq 1 75); do
		if pins=$(matrix_auth_json "${token}" GET "${endpoint}" 2>/dev/null) &&
			jq -e --arg event "${event_id}" --argjson expected "${expected}" \
				'(.pinned | type) == "array" and ((.pinned | index($event) != null) == $expected)' >/dev/null <<<"${pins}"; then
			return 0
		fi
		sleep 1
	done
	echo "Expected pin ${event_id} present=${expected}, got ${pins}" >&2
	return 1
}

function fixture_thread_check {
	SIDECAR_MODE=fixture
	require_live_commands
	start

	local token bot_mxid group_room dm_room run rooms_before
	token=$(matrix_login_token)
	bot_mxid="@$(bridge_config_value appservice.bot.username):${SERVER_NAME}"
	fixture_prepare_logged_in_portals "${token}" "${bot_mxid}"
	group_room="${FIXTURE_GROUP_ROOM}"
	dm_room="${FIXTURE_DM_ROOM}"
	wait_for_fixture_event_clients 1
	rooms_before=$(bridge_portal_rooms_json)

	# Fresh messages, so the check can run again in the same environment.
	run="${RANDOM}${RANDOM}"
	local group_message quiet_message dm_message group_root quiet_root dm_root
	group_message=$(fixture_post "/fixture/push-message" "{\"chat_id\":202,\"text\":\"group original ${run}\"}" | jq .message_id)
	quiet_message=$(fixture_post "/fixture/push-message" "{\"chat_id\":202,\"text\":\"quiet original ${run}\"}" | jq .message_id)
	dm_message=$(fixture_post "/fixture/push-message" "{\"chat_id\":101,\"text\":\"dm original ${run}\"}" | jq .message_id)
	group_root=$(wait_for_matrix_event "${token}" "${group_room}" "group original ${run}" | jq -r .event_id)
	quiet_root=$(wait_for_matrix_event "${token}" "${group_room}" "quiet original ${run}" | jq -r .event_id)
	dm_root=$(wait_for_matrix_event "${token}" "${dm_room}" "dm original ${run}" | jq -r .event_id)

	echo "==> Inline reply in a thread the account never opened"
	local group_thread first_reply first_reply_id
	group_thread=$(fixture_push_thread_reply 202 "${group_message}" "first reply ${run}" | jq .chat_id)
	assert_in_thread "${token}" "${group_room}" "first reply ${run}" "${group_root}"
	first_reply=$(wait_for_matrix_event "${token}" "${group_room}" "first reply ${run}" | jq -r .event_id)
	first_reply_id=$(curl -fsS -X POST -H "Content-Type: application/json" -d "{\"chat_id\":${group_thread}}" "${SIDECAR_URL}/rpc/history" | jq '.outcome.data.data.messages[0].message_id')

	echo "==> Matrix replies reach the thread's own Inline chat"
	send_matrix_content "${token}" "${group_room}" "$(matrix_thread_content "from matrix ${run}" "${group_root}" "${first_reply}" true)"
	assert_fixture_sent "from matrix ${run}" "${group_thread}" null
	send_matrix_content "${token}" "${group_room}" "$(matrix_thread_content "quote in thread ${run}" "${group_root}" "${first_reply}" false)"
	assert_fixture_sent "quote in thread ${run}" "${group_thread}" "${first_reply_id}"
	send_matrix_content "${token}" "${dm_room}" "$(matrix_thread_content "new thread ${run}" "${dm_root}" "${dm_root}" true)"
	assert_fixture_sent "new thread ${run}" "$((1000000 + dm_message))" null
	send_matrix_content "${token}" "${group_room}" "$(jq -nc --arg body "quote in chat ${run}" --arg reply "${group_root}" \
		'{msgtype:"m.text", body:$body, "m.relates_to":{"m.in_reply_to":{event_id:$reply}}}')"
	assert_fixture_sent "quote in chat ${run}" 202 "${group_message}"
	settle_room "${token}" "${group_room}" 202
	settle_room "${token}" "${dm_room}" 101
	# Fails if a reply came back from Inline as a second message.
	wait_for_matrix_event "${token}" "${group_room}" "from matrix ${run}" >/dev/null
	wait_for_matrix_event "${token}" "${dm_room}" "new thread ${run}" >/dev/null

	echo "==> Reading a thread in Matrix reads only that thread in Inline"
	local last_reply read_before reads
	fixture_push_thread_reply 202 "${group_message}" "read me ${run}" >/dev/null
	last_reply=$(wait_for_matrix_event "${token}" "${group_room}" "read me ${run}" | jq -r .event_id)
	read_before=$(curl -fsS "${SIDECAR_URL}/fixture/sent" | jq '.reads | length')
	matrix_auth_json "${token}" POST "/_matrix/client/v3/rooms/$(uri_encode "${group_room}")/receipt/m.read/$(uri_encode "${last_reply}")" \
		"$(jq -nc --arg root "${group_root}" '{thread_id:$root}')" >/dev/null
	for _ in $(seq 1 30); do
		reads=$(curl -fsS "${SIDECAR_URL}/fixture/sent" | jq -c --argjson skip "${read_before}" '(.reads // [])[$skip:] | map(.chat_id) | unique')
		if [[ "${reads}" != "[]" ]]; then
			break
		fi
		sleep 1
	done
	if [[ "${reads}" != "[${group_thread}]" ]]; then
		echo "Expected a read in Inline chat ${group_thread} only, got ${reads}" >&2
		return 1
	fi

	echo "==> A reply deleted in Inline goes away in Matrix"
	fixture_post "/fixture/delete-message" "{\"chat_id\":${group_thread},\"message_id\":${first_reply_id}}" >/dev/null
	local redacted=""
	for _ in $(seq 1 60); do
		redacted=$(matrix_auth_json "${token}" GET "/_matrix/client/v3/rooms/$(uri_encode "${group_room}")/event/$(uri_encode "${first_reply}")" | jq -r '.unsigned.redacted_because.type // empty')
		if [[ -n "${redacted}" ]]; then
			break
		fi
		sleep 1
	done
	if [[ -z "${redacted}" ]]; then
		echo "The deleted reply is still in Matrix" >&2
		return 1
	fi

	echo "==> Replies missed while the bridge is down arrive once, in the thread"
	stop_pid "bridge" "${RUN_DIR}/bridge.pid"
	fixture_push_thread_reply 202 "${quiet_message}" "quiet reply ${run}" "$(jq -nc --argjson timestamp "$(($(date +%s) - 86400))" '{quiet:true, timestamp:$timestamp}')" >/dev/null
	fixture_push_thread_reply 202 "${group_message}" "missed one ${run}" '{"missed":true}' >/dev/null
	fixture_push_thread_reply 202 "${group_message}" "missed two ${run}" '{"missed":true}' >/dev/null
	start_bridge
	assert_in_thread "${token}" "${group_room}" "missed one ${run}" "${group_root}"
	assert_in_thread "${token}" "${group_room}" "missed two ${run}" "${group_root}"
	send_matrix_content "${token}" "${group_room}" "$(matrix_thread_content "after restart ${run}" "${group_root}" "${group_root}" true)"
	assert_fixture_sent "after restart ${run}" "${group_thread}" null
	settle_room "${token}" "${group_room}" 202
	wait_for_matrix_event "${token}" "${group_room}" "missed two ${run}" >/dev/null
	wait_for_matrix_event "${token}" "${group_room}" "after restart ${run}" >/dev/null

	echo "==> A quiet thread is discovered without any live update"
	assert_in_thread "${token}" "${group_room}" "quiet reply ${run}" "${quiet_root}"

	echo "==> Synapse lists the threads, and no thread got a room"
	local threads
	threads=$(matrix_auth_json "${token}" GET "/_matrix/client/v1/rooms/$(uri_encode "${group_room}")/threads" | jq -c '[.chunk[].event_id]')
	if ! jq -e --arg one "${group_root}" --arg two "${quiet_root}" 'index($one) != null and index($two) != null' >/dev/null <<<"${threads}"; then
		echo "Synapse doesn't list both threads: ${threads}" >&2
		return 1
	fi
	if [[ "$(bridge_portal_rooms_json)" != "${rooms_before}" ]]; then
		echo "A reply thread got a room of its own" >&2
		return 1
	fi

	echo "==> Commands require explicit targets and do not clear a parent from a thread"
	local prefix
	prefix=$(bridge_config_value bridge.command_prefix)
	send_matrix_content "${token}" "${group_room}" "$(matrix_thread_content "${prefix} inline-open-replies" "${group_root}" "${group_root}" true)"
	wait_for_bot_message "${token}" "${group_room}" "${bot_mxid}" "For privacy, send this command"
	send_matrix_content "${token}" "${group_room}" "$(jq -nc --arg body "${prefix} inline-open-replies" --arg reply "${group_root}" \
		'{msgtype:"m.text", body:$body, "m.relates_to":{"m.in_reply_to":{event_id:$reply}}}')"
	wait_for_bot_message "${token}" "${group_room}" "${bot_mxid}" "Replies to that message belong in its thread"
	send_matrix_content "${token}" "${group_room}" "$(matrix_thread_content "${prefix} inline-clear-history all" "${group_root}" "${group_root}" true)"
	wait_for_bot_message "${token}" "${group_room}" "${bot_mxid}" "History can only be cleared from the room"
	send_matrix_text "${token}" "${group_room}" "${prefix} inline-clear-history 30 --threads"
	wait_for_bot_message "${token}" "${group_room}" "${bot_mxid}" "recent and nested replies.*--confirm"

	echo "==> Pin commands round-trip via Inline and update actual Matrix state"
	local verb
	for verb in pin unpin; do
		send_matrix_content "${token}" "${group_room}" "$(jq -nc --arg body "${prefix} inline-${verb}" --arg reply "${group_root}" \
			'{msgtype:"m.text", body:$body, "m.relates_to":{"m.in_reply_to":{event_id:$reply}}}')"
		if [[ "${verb}" == "pin" ]]; then
			wait_for_fixture_pin "${token}" "${group_room}" "${group_root}" true
		else
			wait_for_fixture_pin "${token}" "${group_room}" "${group_root}" false
		fi
	done
	echo "Fixture reply thread check passed."
}

function status {
	echo "E2E root: ${E2E_ROOT}"
	if [[ -f "${COMPOSE_FILE}" ]]; then
		compose ps
	fi
	if curl -fsS "${HOMESERVER_ADDRESS}/_matrix/client/versions" >/dev/null 2>&1; then
		echo "Synapse: reachable at ${HOMESERVER_ADDRESS}"
	else
		echo "Synapse: not reachable at ${HOMESERVER_ADDRESS}"
	fi
	if curl -fsS "${SIDECAR_URL}/health" >/dev/null 2>&1; then
		echo "Adapter: reachable at ${SIDECAR_URL}"
	else
		echo "Adapter: not reachable at ${SIDECAR_URL}"
	fi
	local bridge_pid adapter_pid
	bridge_pid=$(read_pid "${RUN_DIR}/bridge.pid")
	adapter_pid=$(read_pid "${RUN_DIR}/adapter.pid")
	if process_running "${bridge_pid}"; then
		echo "Bridge PID: ${bridge_pid}"
	else
		echo "Bridge PID: ${bridge_pid:-none} (not running)"
	fi
	if process_running "${adapter_pid}"; then
		echo "Adapter PID: ${adapter_pid}"
	else
		echo "Adapter PID: ${adapter_pid:-none} (not running)"
	fi
}

function logs {
	if [[ -f "${LOG_DIR}/bridge.log" ]]; then
		echo "==> Bridge log"
		tail -80 "${LOG_DIR}/bridge.log"
	fi
	if [[ -f "${LOG_DIR}/adapter.log" ]]; then
		echo "==> Adapter log"
		tail -80 "${LOG_DIR}/adapter.log"
	fi
	if [[ -f "${COMPOSE_FILE}" ]]; then
		echo "==> Synapse log"
		compose logs --tail=80 synapse
	fi
}

cmd="${1:-}"
case "${cmd}" in
prepare) prepare ;;
start) start ;;
smoke) smoke ;;
live-check) live_check ;;
live-restart-check) live_restart_check ;;
fixture-check) fixture_check ;;
fixture-restart-check) fixture_restart_check ;;
fixture-thread-check) fixture_thread_check ;;
fixture-status) status ;;
fixture-logs) logs ;;
fixture-stop) stop ;;
status) status ;;
logs) logs ;;
stop) stop ;;
restart) restart ;;
"" | -h | --help | help) usage ;;
*)
	echo "Unknown command: ${cmd}" >&2
	usage >&2
	exit 1
	;;
esac
