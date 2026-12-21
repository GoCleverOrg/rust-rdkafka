#!/usr/bin/env bash
# The local CI, replacing .github/workflows/ci.yml: run it on the commit to be pushed;
# it exits non-zero on any failure. Needs rustup (toolchain RUST_VERSION and nightly), cmake and a running Docker.
# The check rows of the old matrix (macOS ssl, Windows cmake/static, three Ubuntu feature sets) are all built on this host;
# Windows itself is not covered. RDKAFKA_CI_KEEP_BROKER=1 leaves the example broker running.
set -euo pipefail

# start_broker <name> <port> <apache/kafka tag>: a single-node Kafka, published on 127.0.0.1 only and advertised as
# 127.0.0.1:<port>. Returns once the broker answers.
start_broker() {
  local name="$1" port="$2" tag="$3"
  docker run -d --name "$name" -p "127.0.0.1:$port:$port" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS="PLAINTEXT://:$port,CONTROLLER://:9093" \
    -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$port" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    "apache/kafka:$tag" >/dev/null || return 1
  for _ in $(seq 60); do
    docker exec "$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$port" --list >/dev/null 2>&1 && return 0
    sleep 2
  done
  docker exec "$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$port" --list >/dev/null
}
# remove_broker <name>: removes the container and its anonymous volumes, if it exists. Succeeds if it is gone
# afterwards, also when someone else removed it first.
remove_broker() {
  local ids
  docker rm -f -v "$1" >/dev/null 2>&1 || true
  ids="$(docker ps -aq --filter "name=^$1\$")" || return 1
  [ -z "$ids" ]
}

# run_test_cleanup: the EXIT trap of `ci.sh --run-test`: stops the test binary if it still runs and removes the test broker.
run_test_cleanup() {
  local rc=$?
  trap - EXIT
  [ -z "$test_pid" ] || kill "$test_pid" 2>/dev/null || true
  if ! remove_broker "$test_broker"; then
    echo "ci.sh: removing the test broker failed" >&2
    [ "$rc" != 0 ] || rc=1
  fi
  exit "$rc"
}

# `ci.sh --run-test <binary> [args]` is cargo's runner in the test step: each test binary gets a broker of its own,
# apache/kafka:$KAFKA_VERSION on 127.0.0.1:19193, named to the tests by RDKAFKA_TEST_BOOTSTRAP
# (tests/utils/containers.rs) and removed when the binary ends, also when it fails or the runner gets HUP, INT or TERM.
# Exits with the binary's code.
if [ "${1:-}" = --run-test ]; then
  shift
  if [ -z "${RDKAFKA_TEST_RUN:-}" ] || [ -z "${KAFKA_VERSION:-}" ]; then
    echo "ci.sh --run-test: RDKAFKA_TEST_RUN and KAFKA_VERSION must be set" >&2; exit 2
  fi
  test_broker="rdkafka-ci-test-$RDKAFKA_TEST_RUN"
  test_pid=""
  trap run_test_cleanup EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  if ! start_broker "$test_broker" 19193 "$KAFKA_VERSION"; then
    echo "ci.sh: the test broker apache/kafka:$KAFKA_VERSION did not start" >&2; exit 1
  fi
  # In the background, so that a signal to the runner ends the wait at once.
  RDKAFKA_TEST_BOOTSTRAP=127.0.0.1:19193 "$@" < /dev/null &
  test_pid=$!
  rc=0
  wait "$test_pid" || rc=$?
  test_pid=""
  exit "$rc"
fi

cd "$(dirname "$0")"
RUST_VERSION="${RUST_VERSION:-1.89}"
cargo_v() { cargo "+$RUST_VERSION" "$@"; }
step() { printf '\n== %s\n' "$*"; }
RDKAFKA_TEST_RUN="$(date -u +%Y%m%dT%H%M%SZ)-$$-$RANDOM"
export RDKAFKA_TEST_RUN
lock_backup=""
broker=""
restore_lock() { cp "$lock_backup" Cargo.lock && rm -f "$lock_backup" && lock_backup=""; }
broker_down() { [ "${RDKAFKA_CI_KEEP_BROKER:-}" = 1 ] || remove_broker "$broker"; }
# Runs on every exit, also after a failure or Ctrl-C. A failed cleanup fails the run, but never replaces its exit code.
cleanup() {
  local rc=$? failed=""
  trap - EXIT
  [ -z "$lock_backup" ] || restore_lock || failed="Cargo.lock"
  [ -z "$broker" ] || broker_down || failed="$failed example broker"
  remove_broker "rdkafka-ci-test-$RDKAFKA_TEST_RUN" || failed="$failed test broker"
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
step "test broker: rdkafka-ci-test-$RDKAFKA_TEST_RUN on 127.0.0.1:19193"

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
# Full apache/kafka tags: ci.sh starts these images itself. --lib --tests leaves out the doctests: they need no broker,
# run in parallel, and the lint step runs them, without the runner.
for kafka in 4.4.0 4.3.2 4.2.2 3.9.2; do
  step "test KAFKA_VERSION=$kafka"
  KAFKA_VERSION="$kafka" RUST_LOG=off RUST_BACKTRACE=1 cargo_v test --config "$runner" --features zstd --lib --tests
done

step runtime-examples
broker=rdkafka-ci-kafka
remove_broker "$broker"
start_broker "$broker" 19192 4.4.0
cargo_v run --example runtime_smol --no-default-features --features cmake-build -- --brokers 127.0.0.1:19192 --topic smol
cargo_v run --example runtime_async_std --no-default-features --features cmake-build -- --brokers 127.0.0.1:19192 --topic async-std

step "ci.sh: all checks passed"
