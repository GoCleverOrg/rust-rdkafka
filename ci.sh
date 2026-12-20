#!/usr/bin/env bash
# The local CI, replacing .github/workflows/ci.yml: run it on the commit to be pushed;
# it exits non-zero on any failure. Needs rustup (toolchain RUST_VERSION and nightly), cmake and a running Docker.
# The check rows of the old matrix (macOS ssl, Windows cmake/static, three Ubuntu feature sets) are all built on this host;
# Windows itself is not covered. RDKAFKA_CI_KEEP_BROKER=1 leaves the example broker running.
set -euo pipefail

# The Kafka containers of the tests carry the label rdkafka.test-run=$RDKAFKA_TEST_RUN (tests/utils/containers.rs).
# Removes those of this run, with their anonymous volumes, and no others.
remove_test_containers() {
  local ids
  if [ -z "${RDKAFKA_TEST_RUN:-}" ]; then echo "ci.sh: RDKAFKA_TEST_RUN is empty, no test container removed" >&2; return 1; fi
  ids="$(docker ps -aq --filter "label=rdkafka.test-run=$RDKAFKA_TEST_RUN")" || return 1
  [ -z "$ids" ] || xargs docker rm -f -v <<< "$ids" >/dev/null
}

# `ci.sh --run-test <binary> [args]` is cargo's runner in the test step: each test binary starts a Kafka of its own and
# leaves it running, so it is removed when the binary ends. Exits with the binary's code.
if [ "${1:-}" = --run-test ]; then
  shift
  rc=0
  "$@" || rc=$?
  if ! remove_test_containers; then
    echo "ci.sh: removing the test containers failed" >&2
    [ "$rc" != 0 ] || rc=1
  fi
  exit "$rc"
fi

cd "$(dirname "$0")"
RUST_VERSION="${RUST_VERSION:-1.89}"
cargo_v() { cargo "+$RUST_VERSION" "$@"; }
step() { printf '\n== %s\n' "$*"; }
# testcontainers talks to DOCKER_HOST (default /var/run/docker.sock), not the docker CLI context: point it at the
# current context's socket unless it is set.
DOCKER_HOST="${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}"
export DOCKER_HOST

RDKAFKA_TEST_RUN="$(date -u +%Y%m%dT%H%M%SZ)-$$-$RANDOM"
export RDKAFKA_TEST_RUN
lock_backup=""
broker=""
restore_lock() { cp "$lock_backup" Cargo.lock && rm -f "$lock_backup" && lock_backup=""; }
broker_down() { [ "${RDKAFKA_CI_KEEP_BROKER:-}" = 1 ] || docker rm -f -v "$broker" >/dev/null 2>&1 || true; }
# Runs on every exit, also after a failure or Ctrl-C. A failed cleanup fails the run, but never replaces its exit code.
cleanup() {
  local rc=$? failed=""
  trap - EXIT
  [ -z "$lock_backup" ] || restore_lock || failed="Cargo.lock"
  [ -z "$broker" ] || broker_down
  remove_test_containers || failed="$failed test containers"
  if [ -n "$failed" ]; then
    echo "ci.sh: cleanup failed: $failed" >&2
    [ "$rc" != 0 ] || rc=1
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
step "test containers: label rdkafka.test-run=$RDKAFKA_TEST_RUN"

rustup toolchain install --profile minimal -c rustfmt,clippy "$RUST_VERSION" >/dev/null
rustup toolchain install --profile minimal nightly >/dev/null

step "check --tests --locked"
cargo_v check --tests --locked

step lint
cargo_v fmt -- --check
cargo_v clippy -- -Dwarnings
cargo_v clippy --tests -- -Dwarnings
cargo_v test --doc

step check
while IFS='|' read -r features sys_features; do
  step "check features=$features rdkafka-sys=$sys_features"
  cargo_v build --all-targets --features "$features"
  (cd rdkafka-sys && cargo_v test --features "$sys_features")
done <<'ROWS'
ssl|ssl
cmake-build,libz-static,curl-static|cmake-build,libz-static,curl-static
tracing|
ssl,libz-static,zstd|ssl,libz-static,zstd
cmake-build,ssl-vendored,gssapi-vendored,libz-static,curl-static,zstd|cmake-build,ssl-vendored,gssapi-vendored,libz-static,curl-static,zstd
ROWS

step check-minimal-versions
new_backup="$(mktemp)"
cp Cargo.lock "$new_backup"
lock_backup="$new_backup"
cargo +nightly -Z minimal-versions generate-lockfile
cargo_v check --features libz,tokio,tracing
restore_lock

runner="target.'cfg(all())'.runner=['$PWD/ci.sh', '--run-test']"
for kafka in 4.4 4.3 4.2 3.9; do
  step "test KAFKA_VERSION=$kafka"
  KAFKA_VERSION="$kafka" RUST_LOG=off RUST_BACKTRACE=1 cargo_v test --config "$runner" --features zstd
done

step runtime-examples
broker=rdkafka-ci-kafka
docker rm -f -v "$broker" >/dev/null 2>&1 || true
docker run -d --name "$broker" -p 127.0.0.1:19192:19192 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:19192,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:19192 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:4.4.0 >/dev/null
for _ in $(seq 60); do
  docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19192 --list >/dev/null 2>&1 && break
  sleep 2
done
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19192 --list >/dev/null
cargo_v run --example runtime_smol --no-default-features --features cmake-build -- --brokers 127.0.0.1:19192 --topic smol
cargo_v run --example runtime_async_std --no-default-features --features cmake-build -- --brokers 127.0.0.1:19192 --topic async-std

step "ci.sh: all checks passed"
