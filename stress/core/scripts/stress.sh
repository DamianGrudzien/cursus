#!/usr/bin/env bash
# Drives a 3-replica stress cluster through a set of scenarios and prints the verifier's verdict
# after each one. Requires docker, curl and jq. STORAGE picks the stress app (stress/<STORAGE>,
# artifact cursus-stress-<STORAGE>), and with it the storage and broker under test and its
# docker-compose.yml: jdbc (PostgreSQL, the default), mysql, mariadb, mongodb, or rabbitmq
# (PostgreSQL publishing to RabbitMQ). Use the same STORAGE for every command of a run.
#
#   ./scripts/stress.sh up                 build the app and start the cluster
#   ./scripts/stress.sh all                steady, flaky-broker, broker-outage, instance-crash,
#                                          poison, slow-broker, hot-aggregates, long-outage and
#                                          cold-start-outage, one after another
#   ./scripts/stress.sh <scenario>         one of those, or (not part of all) hot-aggregates-heavy
#                                          | hot-aggregates-chaos | saturation
#   ./scripts/stress.sh load <rate/s per replica> <seconds> [extra JSON fields]
#   ./scripts/stress.sh chaos <failureRate> <ackLossRate> <extraLatencyMs>
#   ./scripts/stress.sh report | status | reset | down
#
# Tunables (env): RATE (default 300 tx/s per replica), DURATION (default 60 s),
#                 DRAIN_TIMEOUT (default 600 s), HOT_RATE (default 100 tx/s per replica, the
#                 hot-aggregates-heavy/-chaos load), OUTAGE_SECONDS (default 180, long-outage).
#                 Library knobs for `up`: DRAIN (drain-max-duration,
#                 default PT5S), MAX_EVENTS_PER_AGGREGATE (default 20) and LINGER_MS (default 5) -
#                 see docker-compose.yml.
#                 Production-like runs (`up`): KAFKA_TOPOLOGY=kafka-cluster (three brokers,
#                 replication factor 3, min.insync.replicas=2) and NET_DELAY (e.g. 1ms: added to
#                 every packet the storage and the broker(s) send, with tc netem).
#                 saturation: SAT_RATES (tx/s per replica per step, default "300 1000 2000 4000"),
#                 SAT_STEP (seconds per step, default 30), SAT_THREADS (default 32),
#                 PAYLOAD_BYTES (extra random payload per event, default 0), LABEL (output name).
set -euo pipefail

CORE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
STRESS_DIR="$(cd "$CORE_DIR/.." && pwd)"
REPO_DIR="$(cd "$STRESS_DIR/.." && pwd)"
STORAGE="${STORAGE:-jdbc}"
MODULE="cursus-stress-$STORAGE"
MODULE_DIR="$STRESS_DIR/$STORAGE"
[ -f "$MODULE_DIR/docker-compose.yml" ] || { echo "Unknown STORAGE '$STORAGE' (no stress/$STORAGE/docker-compose.yml)" >&2; exit 2; }
COMPOSE=(docker compose -f "$MODULE_DIR/docker-compose.yml")
export KAFKA_TOPOLOGY="${KAFKA_TOPOLOGY:-kafka}"
if [ "$KAFKA_TOPOLOGY" = kafka-cluster ]; then
  export KAFKA_BOOTSTRAP="kafka:9092,kafka-2:9092,kafka-3:9092" TOPIC_REPLICATION_FACTOR=3
fi
# The broker services of this cluster (kafka, kafka-2, kafka-3 or rabbitmq), paused together by
# the outage scenarios. Empty if docker compose can't read the cluster's files.
mapfile -t BROKERS < <("${COMPOSE[@]}" config --services 2>/dev/null | grep -E -x 'kafka(-[0-9]+)?|rabbitmq')
APPS=(app-1 app-2 app-3)
declare -A PORTS=([app-1]=8081 [app-2]=8082 [app-3]=8083)
RATE="${RATE:-300}"
DURATION="${DURATION:-60}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-600}"
HOT_RATE="${HOT_RATE:-100}"
OUTAGE_SECONDS="${OUTAGE_SECONDS:-180}"
REPORT_URL="http://localhost:8081/stress/report"
# Per replica, taken by reset: process start time and counter values, for the counters' change
# during a scenario (see report).
declare -A BASE=()

log() { printf '\n\033[1;34m[%s] %s\033[0m\n' "$(date +%H:%M:%S)" "$*"; }

up() {
  if [ "$KAFKA_TOPOLOGY" = kafka-cluster ] && [[ " ${BROKERS[*]} " != *" kafka-2 "* ]]; then
    echo "KAFKA_TOPOLOGY=kafka-cluster: STORAGE=$STORAGE does not publish to Kafka" >&2
    return 2
  fi
  log "Building $MODULE"
  # -DskipTests, not -Dmaven.test.skip: the app's test classpath needs cursus-stress-core's test-jar.
  (cd "$REPO_DIR" && mvn -B -q -Pstress -pl ":$MODULE" -am package -DskipTests)
  stop_apps
  log "Starting $STORAGE storage, verifier database, ${BROKERS[*]}, 3 app replicas, prometheus"
  "${COMPOSE[@]}" up -d --build --wait
  netem
}

# NET_DELAY: every packet the storage and the broker(s) send is delayed, like a network hop
# between availability zones. Set inside each container's network namespace by a throwaway
# netshoot container (the images themselves have no tc); it stays until the container goes.
netem() {
  [ -n "${NET_DELAY:-}" ] || return 0
  local svc id
  for svc in postgres mysql mariadb mongodb kafka kafka-2 kafka-3 rabbitmq; do
    id="$("${COMPOSE[@]}" ps -q "$svc" 2>/dev/null || true)"
    [ -n "$id" ] || continue
    docker run --rm --net "container:$id" --cap-add NET_ADMIN nicolaka/netshoot:v0.13 \
      tc qdisc replace dev eth0 root netem delay "$NET_DELAY" limit 100000 > /dev/null
    log "Network delay $NET_DELAY on $svc"
  done
}

# Stops the app replicas from the inside (graceful shutdown endpoint), so recreating them
# does not depend on docker being able to signal containers (snap-packaged docker with
# AppArmor cannot: "cannot stop container: permission denied").
stop_apps() {
  local app
  for app in $(running_apps); do
    curl -fsS -X POST "http://localhost:${PORTS[$app]}/stress/shutdown" > /dev/null 2>&1 || true
  done
  wait_for_exit 120 "${APPS[@]}"
}

# Fails if a replica still runs TIMEOUT seconds after it was asked to shut down.
wait_for_exit() { # wait_for_exit TIMEOUT APP...
  local deadline=$((SECONDS + $1)) timeout="$1" app left
  shift
  while true; do
    left=()
    for app in "$@"; do
      [ -z "$("${COMPOSE[@]}" ps -q --status running "$app" 2>/dev/null)" ] || left+=("$app")
    done
    [ ${#left[@]} -gt 0 ] || return 0
    if [ $SECONDS -ge $deadline ]; then
      echo "  ! ${left[*]} still running ${timeout} s after the shutdown request" >&2
      return 1
    fi
    sleep 1
  done
}

down() { stop_apps; "${COMPOSE[@]}" down -v --remove-orphans; }

running_apps() {
  local app
  for app in "${APPS[@]}"; do
    if [ -n "$("${COMPOSE[@]}" ps -q --status running "$app" 2>/dev/null)" ]; then echo "$app"; fi
  done
}

each_app() { # each_app METHOD PATH [BODY] - fails if any replica refused
  local app failed=0
  for app in $(running_apps); do
    curl -fsS -X "$1" -H 'Content-Type: application/json' ${3:+-d "$3"} \
      "http://localhost:${PORTS[$app]}$2" > /dev/null || { echo "  ! $app did not accept $1 $2"; failed=1; }
  done
  return $failed
}

# Pauses or unpauses every broker node together: pausing one node of a Kafka cluster would only
# move its partitions' leadership to the others.
brokers() { # brokers pause|unpause
  if [ ${#BROKERS[@]} -eq 0 ]; then
    echo "  ! no broker service found in $MODULE_DIR/docker-compose.yml" >&2
    return 1
  fi
  "${COMPOSE[@]}" "$1" "${BROKERS[@]}"
}

load() { # load RATE SECONDS [EXTRA_JSON_FIELDS]
  local extra="${3:-}"
  log "Load: $1 tx/s per replica for $2 s ${extra:+($extra)}"
  each_app POST /stress/load "{\"ratePerSecond\": $1, \"durationSeconds\": $2${extra:+, $extra}}"
}

chaos() { # chaos FAILURE_RATE ACK_LOSS_RATE EXTRA_LATENCY_MS
  log "Chaos: failureRate=$1 ackLossRate=$2 extraLatencyMs=$3"
  each_app PUT /stress/chaos "{\"failureRate\": $1, \"ackLossRate\": $2, \"extraLatencyMs\": $3}"
}

no_chaos() { chaos 0 0 0; }

# A Prometheus metric of one replica, summed over its tags (0 if it has none).
metric_of() { # metric_of APP NAME
  curl -fsS "http://localhost:${PORTS[$1]}/q/metrics" | awk -v m="$2" '
    index($1, m) == 1 && (length($1) == length(m) || substr($1, length(m) + 1, 1) == "{") { s += $2 }
    END { printf "%d", s }'
}

# Sum of a Prometheus counter over the running replicas.
metric_sum() { # metric_sum NAME
  local app total=0 value
  for app in $(running_apps); do
    value="$(metric_of "$app" "$1")"
    total=$((total + value))
  done
  echo "$total"
}

# A counter's change since reset, over the running replicas. A replica restarted since then counts
# from its restart: what a crashed replica counted before is gone with it.
metric_delta() { # metric_delta NAME
  local app total=0 value base
  for app in $(running_apps); do
    value="$(metric_of "$app" "$1")"
    base="${BASE[$app:$1]:-0}"
    [ "$(metric_of "$app" process_start_time_seconds)" = "${BASE[$app:start]:-}" ] || base=0
    total=$((total + value - base))
  done
  echo "$total"
}

reset() {
  log "Resetting data"
  each_app DELETE /stress/load
  wait_for_load
  curl -fsS -X POST http://localhost:8081/stress/reset
  local app name
  BASE=()
  for app in $(running_apps); do
    BASE[$app:start]="$(metric_of "$app" process_start_time_seconds)"
    for name in cursus_events_failed_total cursus_events_recovered_total; do
      BASE[$app:$name]="$(metric_of "$app" "$name")"
    done
  done
}

status() {
  local app
  for app in $(running_apps); do
    echo "$app: $(curl -fsS "http://localhost:${PORTS[$app]}/stress/load" | jq -c '{running, committed, intentionalRollbacks, errors, lastError}')"
  done
}

wait_for_load() {
  local app busy
  while true; do
    busy=0
    for app in $(running_apps); do
      if curl -fsS "http://localhost:${PORTS[$app]}/stress/load" | jq -e '.running' > /dev/null; then busy=1; fi
    done
    [ "$busy" = 0 ] && return
    sleep 5
  done
}

# Drained outbox + nothing left for the verifier to catch up on; fails after DRAIN_TIMEOUT.
wait_for_drain() {
  log "Waiting for the outbox to drain (timeout ${DRAIN_TIMEOUT}s)"
  local deadline=$((SECONDS + DRAIN_TIMEOUT)) r
  while [ $SECONDS -lt $deadline ]; do
    r="$(curl -fsS "$REPORT_URL")"
    echo "  backlog $(echo "$r" | jq -c '.outbox.rowsByStatus') notYetDelivered=$(echo "$r" | jq '.delivery.publishedButNotDelivered')"
    if echo "$r" | jq -e '.drained and .delivery.publishedButNotDelivered == 0' > /dev/null; then return; fi
    sleep 5
  done
  echo "  ! outbox did not drain within ${DRAIN_TIMEOUT} s"
  return 1
}

report() {
  # The library's own counters, summed over the replicas: they tell why an event was delivered
  # twice (a failed attempt whose send did arrive, a recovered lease). Since the scenario's reset,
  # or since the replicas started when run on its own.
  local failed recovered key=countersSinceReplicaStart
  if [ ${#BASE[@]} -gt 0 ]; then
    key=countersSinceReset
    failed="$(metric_delta cursus_events_failed_total)"
    recovered="$(metric_delta cursus_events_recovered_total)"
  else
    failed="$(metric_sum cursus_events_failed_total)"
    recovered="$(metric_sum cursus_events_recovered_total)"
  fi
  curl -fsS "$REPORT_URL" | jq --arg key "$key" --argjson failed "$failed" --argjson recovered "$recovered" \
    '{verdict, failures, warnings, drained, outbox, atomicity, delivery, latency}
      + {($key): {failedAttempts: $failed, recoveredLeases: $recovered}}'
}

# With quarkus.cursus.ordering.dead-blocks-aggregate=true (the default) later events of an aggregate
# with a DEAD event stay PENDING until an operator requeues it. Play that operator: cure the
# DEAD events on every replica, requeue them once, and let them drain too - the verifier then
# checks each requeued event still arrives before the events it was blocking.
requeue_dead() { # requeue_dead SCENARIO_NAME
  local before _
  # The OutboxDeadEvent observer is asynchronous: give it a few seconds for the last DEAD events.
  for _ in 1 2 3 4 5; do
    before="$(curl -fsS "$REPORT_URL" | jq -c '{dead: .outbox.deadRows, blockedBehindDead: .outbox.blockedBehindDead,
      deadWithoutNotification: .outbox.deadWithoutNotification}')"
    echo "$before" | jq -e '.deadWithoutNotification == 0' > /dev/null && break
    sleep 2
  done
  echo "$before" > "$MODULE_DIR/target/stress-dead-$1.json"
  if echo "$before" | jq -e '.dead == 0' > /dev/null; then return; fi
  log "Before requeue: $before - curing and requeuing DEAD events"
  each_app POST '/stress/dead/requeue?requeue=false' || return 1
  curl -fsS -X POST http://localhost:8081/stress/dead/requeue || return 1
  echo
  wait_for_drain
}

# Prints and saves the report; fails on a FAIL verdict or an outbox that didn't drain.
finish() { # finish SCENARIO_NAME
  local ok=0
  wait_for_load
  no_chaos
  wait_for_drain || ok=1
  requeue_dead "$1" || ok=1
  log "Report after scenario: $1"
  report | tee "$MODULE_DIR/target/stress-report-$1.json"
  jq -e '.verdict == "PASS"' "$MODULE_DIR/target/stress-report-$1.json" > /dev/null \
    || { echo "  ! verdict FAIL"; ok=1; }
  return $ok
}

# --- scenarios ---------------------------------------------------------------------------

steady() {
  reset; no_chaos
  load "$RATE" "$DURATION" '"rollbackRate": 0.05'
  finish steady
}

flaky_broker() {
  reset
  chaos 0.2 0.05 0
  load "$RATE" "$DURATION" '"rollbackRate": 0.05'
  finish flaky-broker
}

broker_outage() {
  reset; no_chaos
  load "$RATE" "$DURATION"
  sleep $((DURATION / 3))
  log "Pausing ${BROKERS[*]} for 30 s"
  brokers pause
  sleep 30
  log "Resuming ${BROKERS[*]}"
  brokers unpause
  finish broker-outage
}

instance_crash() {
  reset; no_chaos
  load "$RATE" "$DURATION"
  sleep $((DURATION / 3))
  log "Hard-crashing app-2 (no graceful lease release - leases must expire and be recovered)"
  curl -fsS -X POST http://localhost:8082/stress/crash > /dev/null
  sleep 20
  log "Gracefully stopping app-3 (leases released immediately)"
  curl -fsS -X POST http://localhost:8083/stress/shutdown > /dev/null
  sleep 20
  log "Restarting app-2 and app-3"
  "${COMPOSE[@]}" up -d --wait app-2 app-3
  finish instance-crash
}

poison() {
  reset; no_chaos
  load "$RATE" "$DURATION" '"poisonRate": 0.01'
  finish poison
  jq -e '.dead > 0 and .blockedBehindDead > 0' "$MODULE_DIR/target/stress-dead-poison.json" > /dev/null \
    || { echo "  ! expected DEAD events blocking later events of their orders"; return 1; }
  jq -e '.deadWithoutNotification == 0' "$MODULE_DIR/target/stress-dead-poison.json" > /dev/null \
    || { echo "  ! DEAD events without a recorded OutboxDeadEvent"; return 1; }
  jq -e '.outbox.deadRows == 0' "$MODULE_DIR/target/stress-report-poison.json" > /dev/null \
    || { echo "  ! DEAD events left after requeue"; return 1; }
}

slow_broker() {
  reset
  # Publish outcome reported after 12 s > quarkus.cursus.publish.timeout (10 s) for every event:
  # sent, then timed out, then retried - duplicates are expected, loss/reordering are not.
  chaos 0 0 12000
  load 50 20
  finish slow-broker
}

hot_aggregates() {
  reset; no_chaos
  # Almost everything goes to 5 SKUs. A claim takes at most MAX_EVENTS_PER_AGGREGATE consecutive
  # events of an aggregate (the price of its ordering guarantee), so each SKU drains one chain per
  # claim. With chains of one and quarkus.cursus.polling.drain-max-duration=PT0S that is one event
  # per polling interval - expect PASS, but with minutes of latency. Keep the rate low.
  load 20 30 '"inventoryShare": 0.9, "hotSkus": 5'
  DRAIN_TIMEOUT=$((DRAIN_TIMEOUT > 900 ? DRAIN_TIMEOUT : 900)) finish hot-aggregates
}

# Hot aggregates at a rate well above one event per aggregate per claim cycle (~54 events/s
# per SKU at the default HOT_RATE): with chains of one, the per-SKU backlog grows for the whole
# load (MAX_EVENTS_PER_AGGREGATE=1); with chains (the default) a cycle takes a run of each SKU's
# events at once.
hot_aggregates_heavy() {
  reset; no_chaos
  load "$HOT_RATE" "$DURATION" '"inventoryShare": 0.9, "hotSkus": 5'
  DRAIN_TIMEOUT=$((DRAIN_TIMEOUT > 900 ? DRAIN_TIMEOUT : 900)) finish hot-aggregates-heavy
}

# Same load with publish failures and lost acks, so chains are regularly cut short mid-way:
# failed events go FAILED, their never-sent tails back to PENDING - ordering must still hold.
hot_aggregates_chaos() {
  reset
  chaos 0.1 0.03 0
  load "$HOT_RATE" "$DURATION" '"inventoryShare": 0.9, "hotSkus": 5, "rollbackRate": 0.05'
  DRAIN_TIMEOUT=$((DRAIN_TIMEOUT > 900 ? DRAIN_TIMEOUT : 900)) finish hot-aggregates-chaos
}

# Fails unless an outage scenario left no DEAD event behind (stress-dead-<name>.json, saved by
# requeue_dead before any requeue) and no lease was recovered while the broker was down.
check_outage() { # check_outage SCENARIO_NAME RECOVERED
  local dead="$MODULE_DIR/target/stress-dead-$1.json" ok=0
  jq -e '.dead == 0' "$dead" > /dev/null || { echo "  ! events went DEAD during the outage: $(cat "$dead")"; ok=1; }
  [ "$2" -eq 0 ] || { echo "  ! $2 lease(s) expired during the outage and were recovered by another replica"; ok=1; }
  return $ok
}

# The broker unreachable for minutes while the replicas are busy. A short burst of load first, so the
# backlog is claimed early and its FAILED events really get retried (under sustained load, fresh
# PENDING events fill every batch and FAILED ones wait). Paused mid-traffic, every send waits up to
# quarkus.cursus.publish.timeout (on Kafka the producers lose the cluster metadata, and send()
# blocks for max.block.ms). Expected: no lease is recovered - a cycle stops handing events off at
# its deadline instead of blocking on one send after another far past its lease - and nothing goes
# DEAD.
long_outage() {
  reset; no_chaos
  load 100 20
  sleep 5
  local before after
  before="$(metric_sum cursus_events_recovered_total)"
  log "Pausing ${BROKERS[*]} for ${OUTAGE_SECONDS} s"
  brokers pause
  sleep "$OUTAGE_SECONDS"
  after="$(metric_sum cursus_events_recovered_total)"
  log "Resuming ${BROKERS[*]} (leases recovered during the outage: $((after - before)))"
  brokers unpause
  finish long-outage
  check_outage long-outage "$((after - before))"
}

# The broker down before the traffic starts (idle connections: sends fail fast, attempt after
# attempt), then app-2 and app-3 restarted while it still is - fresh publishers that can't connect
# (on Kafka, producers without cluster metadata, whose sends block). Expected: the retry schedule
# (backoff capped at quarkus.cursus.retry.max-delay, enough max-attempts) outlasts the outage, so
# nothing goes DEAD - an outage must not turn the backlog into DEAD events an operator has to
# requeue one by one - and no lease is recovered.
cold_start_outage() {
  reset; no_chaos
  log "Pausing ${BROKERS[*]}"
  brokers pause
  load "$RATE" 20
  wait_for_load
  log "Restarting app-2 and app-3 while ${BROKERS[*]} is down (graceful; may wait for the producer flush)"
  curl -fsS -X POST http://localhost:8082/stress/shutdown > /dev/null
  curl -fsS -X POST http://localhost:8083/stress/shutdown > /dev/null
  wait_for_exit 120 app-2 app-3
  # --no-deps: starting the dependencies would try to start the paused broker
  "${COMPOSE[@]}" up -d --no-deps --wait app-2 app-3
  local before after
  before="$(metric_sum cursus_events_recovered_total)"
  sleep 60
  after="$(metric_sum cursus_events_recovered_total)"
  log "Resuming ${BROKERS[*]} (leases recovered in the 60 s after the restart: $((after - before)))"
  brokers unpause
  finish cold-start-outage
  check_outage cold-start-outage "$((after - before))"
}

committed_sum() { # what the current load run committed, over all replicas
  local app total=0 value
  for app in $(running_apps); do
    value="$(curl -fsS "http://localhost:${PORTS[$app]}/stress/load" | jq '.committed')"
    total=$((total + value))
  done
  echo "$total"
}

# Throughput ceiling. Steps of rising load (SAT_RATES per replica, SAT_STEP seconds each), each
# measured over exactly its own window: what the replicas committed (one event per transaction,
# no rollbacks) against what the outbox published (cursus.events.published). Once committed/s
# outgrows published/s the outbox is saturated and a backlog builds. The backlog left after the
# last step is then drained with no load at all - the outbox's own throughput, CPU to itself.
saturation() {
  local out="$MODULE_DIR/target/saturation${LABEL:+-$LABEL}.txt" rate step="${SAT_STEP:-30}"
  local total=0 c p0 p1 pub backlog t0 t1 base
  reset; no_chaos
  # The counters live as long as the replicas, across runs: everything relative to this.
  base="$(metric_sum cursus_events_published_total)"
  {
    echo "saturation: STORAGE=$STORAGE brokers=${BROKERS[*]} NET_DELAY=${NET_DELAY:-0} PAYLOAD_BYTES=${PAYLOAD_BYTES:-0} threads=${SAT_THREADS:-32}"
    printf '%-14s %13s %13s %10s\n' "rate/replica" "committed/s" "published/s" "backlog"
  } | tee "$out"
  for rate in ${SAT_RATES:-300 1000 2000 4000}; do
    p0="$(metric_sum cursus_events_published_total)"
    load "$rate" "$step" "\"threads\": ${SAT_THREADS:-32}, \"rollbackRate\": 0, \"payloadBytes\": ${PAYLOAD_BYTES:-0}"
    sleep "$step"
    p1="$(metric_sum cursus_events_published_total)"
    wait_for_load
    c="$(committed_sum)"
    total=$((total + c))
    pub=$((p1 - p0))
    backlog=$((total - $(metric_sum cursus_events_published_total) + base))
    printf '%-14s %13s %13s %10s\n' "$rate" "$((c / step))" "$((pub / step))" "$backlog" | tee -a "$out"
  done
  backlog=$((total - $(metric_sum cursus_events_published_total) + base))
  if [ "$backlog" -gt 1000 ]; then
    p0="$(metric_sum cursus_events_published_total)"; t0=$(date +%s)
    while [ $(( $(metric_sum cursus_events_published_total) - base )) -lt "$total" ] && [ $(( $(date +%s) - t0 )) -lt "$DRAIN_TIMEOUT" ]; do
      sleep 1
    done
    t1=$(date +%s)
    p1="$(metric_sum cursus_events_published_total)"
    echo "drain (no load): $(( (p1 - p0) / (t1 - t0 > 0 ? t1 - t0 : 1) )) events/s over $((t1 - t0)) s for a backlog of $backlog" | tee -a "$out"
  else
    echo "drain: backlog of $backlog after the last step - the outbox kept up with every step" | tee -a "$out"
  fi
  finish "saturation${LABEL:+-$LABEL}"
}

# Each scenario in its own process: bash ignores set -e inside a function called as a condition,
# so a scenario's failing steps would not stop or fail it.
all() {
  local failed=() s
  for s in steady flaky-broker broker-outage instance-crash poison slow-broker hot-aggregates long-outage cold-start-outage; do
    "$0" "$s" || failed+=("$s")
  done
  log "Scenarios failed: ${failed[*]:-none}"
  [ ${#failed[@]} -eq 0 ]
}

mkdir -p "$MODULE_DIR/target"
cmd="${1:-help}"; shift || true
case "$cmd" in
  up|down|report|status|reset|all|load|chaos|steady|poison|saturation|netem) "$cmd" "$@" ;;
  flaky-broker) flaky_broker ;;
  broker-outage|kafka-outage) broker_outage ;;
  instance-crash) instance_crash ;;
  slow-broker) slow_broker ;;
  hot-aggregates) hot_aggregates ;;
  hot-aggregates-heavy) hot_aggregates_heavy ;;
  hot-aggregates-chaos) hot_aggregates_chaos ;;
  long-outage) long_outage ;;
  cold-start-outage) cold_start_outage ;;
  *) sed -n '2,/^set -euo pipefail$/{/^#/p;}' "$0" ;;
esac
