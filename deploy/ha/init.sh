#!/bin/bash
# Makes the topics and the permissions of PatternStudio on a cluster of three brokers. The service "init" of
# docker-compose.ha.yml runs it once; it can be repeated. A topic that exists is left as it is, and differences are
# reported. Nothing is ever deleted. It returns when every broker knows the topics. With REPLICAS=1 it does the same
# for the one broker of docker-compose.runtime.yml (service "kafka-init"), at every start of that stack.
#
# With arguments it only runs that tool of Kafka as the user "broker": init.sh kafka-topics.sh --describe, or
# init.sh kafka-console-consumer.sh --topic patternstudio.alerts --from-beginning
#
# Needs BOOTSTRAP, BROKER_PASSWORD (of the user "broker") and /certs/ca.pem.
set -euo pipefail

# Docker Engine below 28 lets the other computers of the network segment reach the ports that it publishes on
# 127.0.0.1 (R22 of 3.0). Compose passes its version in PATTERNSTUDIO_DOCKER_ENGINE when the shell that starts it
# has it: export PATTERNSTUDIO_DOCKER_ENGINE=$(docker version --format '{{.Server.Version}}'). The same function
# is in init.sh and check-node.sh (tests/unit/test_docker_version.py)
docker_engine_ok() {
  case ${1%%.*} in
    '' | *[!0-9]*) ;;
    *) [ "${1%%.*}" -ge 28 ] && return 0 ;;
  esac
  echo "PatternStudio needs Docker Engine 28 or later, and this one is '$1': older ones let other computers reach the ports published on 127.0.0.1" >&2
  return 1
}
[ -z "${PATTERNSTUDIO_DOCKER_ENGINE:-}" ] || docker_engine_ok "$PATTERNSTUDIO_DOCKER_ENGINE" || exit 1

TOOLS=/opt/kafka/bin
REPLICAS=${REPLICAS:-3}
case $REPLICAS in 1|3) ;; *) echo "REPLICAS is 1 or 3, not $REPLICAS" >&2; exit 1;; esac
# what is confirmed is on two brokers at least, when there are three
isr=min.insync.replicas=2
[ "$REPLICAS" -gt 1 ] || isr=
EVENT_PARTITIONS=${EVENT_PARTITIONS:-6}
[[ $EVENT_PARTITIONS =~ ^[1-9][0-9]*$ ]] || { echo "EVENT_PARTITIONS is not a number: $EVENT_PARTITIONS" >&2; exit 1; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(
  umask 077
  cat > "$work/client" <<PROPERTIES
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="broker" password="$BROKER_PASSWORD";
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.pem
default.api.timeout.ms=30000
PROPERTIES
)
kafka() {
  local tool=$1 config=--command-config
  shift
  case $tool in
    kafka-console-consumer.sh) config=--consumer.config;;
    kafka-console-producer.sh) config=--producer.config;;
  esac
  "$TOOLS/$tool" --bootstrap-server "$BOOTSTRAP" "$config" "$work/client" "$@"
}
if [ $# -gt 0 ]; then
  kafka "$@"
  exit
fi

# ------------------------------------------------------------ the brokers
brokers=0
for _ in $(seq 60); do
  # one line for each broker: HOST:PORT (id: 1 rack: null) -> (
  brokers=$(kafka kafka-broker-api-versions.sh 2> "$work/error" | grep -c '(id: ' || true)
  [ "$brokers" -lt "$REPLICAS" ] || break
  echo "waiting: $brokers of $REPLICAS brokers answer"
  sleep 2
done
if [ "$brokers" -lt "$REPLICAS" ]; then
  echo "ERROR: only $brokers of $REPLICAS brokers answer. The last error:" >&2
  grep -v '^\s*at ' "$work/error" | tail -n 5 >&2 || true
  exit 1
fi

# ------------------------------------------------------------ topics
# name, partitions, settings. The state topic must keep its number of partitions, and so must webhooks.
topics() {
  # the time of an event is the one at which Kafka stored it: docs/runtime.md, "The time setting of the events topic"
  echo "patternstudio.events $EVENT_PARTITIONS cleanup.policy=delete message.timestamp.type=LogAppendTime"
  echo "patternstudio.rules 1 cleanup.policy=compact"
  echo "patternstudio.alerts 3 cleanup.policy=delete"
  echo "patternstudio.dead-letter 1 cleanup.policy=delete"
  echo "patternstudio.state 6 cleanup.policy=compact segment.ms=600000 segment.bytes=67108864 min.cleanable.dirty.ratio=0.1"
  echo "patternstudio.config 1 cleanup.policy=compact"
  echo "patternstudio.webhooks 12 cleanup.policy=compact"
}

# Lines "TOPIC NAME VALUE" of the topics that exist: partitions, replicas, and the settings that are not
# the default of Kafka. A value can have commas: cleanup.policy=compact,delete
kafka kafka-topics.sh --describe | tr '\t' '\n' | awk '
  /^Topic: /             { topic = $2 }
  /^PartitionCount: /    { print topic, "partitions", $2 }
  /^ReplicationFactor: / { print topic, "replicas", $2 }
  /^Configs: / {
    sub(/^Configs: */, ""); n = split($0, part, ",")
    for (i = 1; i <= n; i++) {
      if (part[i] ~ /^[a-z.]+=/) { if (line) print topic, line; line = part[i]; sub(/=/, " ", line) }
      else if (part[i]) line = line "," part[i]
    }
    if (line) print topic, line; line = ""
  }' > "$work/found"

differences=0
compare() {  # topic, name, expected
  local value
  value=$(awk -v t="$1" -v n="$2" '$1 == t && $2 == n { print $3; exit }' "$work/found")
  case $2:$value in cleanup.policy:) value=delete;; *:) value="the default";; esac
  [ "$value" = "$3" ] || { echo "$1: $2: $value, expected $3"; differences=$((differences + 1)); }
}

while read -r topic partitions settings; do
  if grep -q "^$topic partitions " "$work/found"; then
    before=$differences
    compare "$topic" partitions "$partitions"
    compare "$topic" replicas "$REPLICAS"
    for setting in $isr $settings; do compare "$topic" "${setting%%=*}" "${setting#*=}"; done
    [ "$before" != "$differences" ] || echo "$topic: exists"
  else
    options=()
    for setting in $isr $settings; do options+=(--config "$setting"); done
    kafka kafka-topics.sh --create --topic "$topic" --partitions "$partitions" \
      --replication-factor "$REPLICAS" "${options[@]}" < /dev/null > /dev/null
    echo "$topic: created"
  fi
done < <(topics)

# ------------------------------------------------------------ permissions
# docs/runtime.md, "Permissions". Describe comes with Read and Write, for topics and groups. The user "broker" needs none.
allow() {  # users and operations with commas, then resources as kafka-acls.sh takes them
  local users=$1 user operation operations=() principals=() pattern=LITERAL kind
  for user in ${users//,/ }; do principals+=(--allow-principal "User:$user"); done
  for operation in ${2//,/ }; do operations+=(--operation "$operation"); done
  shift 2
  kafka kafka-acls.sh --add --force "${principals[@]}" "${operations[@]}" "$@" > /dev/null
  case "$*" in *" --resource-pattern-type prefixed") pattern=PREFIXED;; esac
  while [ $# -gt 0 ] && [ "$1" != --resource-pattern-type ]; do
    kind=${1#--}
    for user in ${users//,/ }; do
      for operation in "${operations[@]}"; do
        [ "$operation" = --operation ] || echo "User:$user ALLOW $operation ${kind//-/_} $pattern $2" >> "$work/given"
      done
    done
    shift 2
  done
}
permissions() {  # one line for each: USER ALLOW OPERATION KIND PATTERN NAME, and the host if it is not *
  kafka kafka-acls.sh --list | awk '
    function value(name) { match($0, name "=[^,)]*"); return substr($0, RSTART + length(name) + 1, RLENGTH - length(name) - 1) }
    /ResourcePattern/ { on = value("resourceType") " " value("patternType") " " value("name") }
    /principal=/ {
      host = value("host")
      print value("principal"), value("permissionType"), value("operation"), on (host == "*" ? "" : " from " host)
    }' | sort
}
topic=patternstudio
: > "$work/given"
permissions > "$work/before"
# Describe on the groups of readers that never join them: else each asks again for ever, and every broker logs it.
# worker-extra is the user of the workers of machines without a broker (profile "worker" of docker-compose.ha.yml)
allow worker,worker-extra Read,Write,DescribeConfigs --topic $topic.events --topic $topic.state
allow worker,worker-extra Read,DescribeConfigs --topic $topic.rules
allow worker,worker-extra Write,DescribeConfigs --topic $topic.alerts --topic $topic.dead-letter
allow worker,worker-extra Read --group patternstudio-worker
allow worker,worker-extra Describe --group patternstudio-rules- --resource-pattern-type prefixed
allow worker,worker-extra Describe --group patternstudio-worker-state-reader- --resource-pattern-type prefixed
allow worker,worker-extra Write --transactional-id patternstudio-worker-state- --resource-pattern-type prefixed
# --routed-events: the routes and ["meta"] of the config topic, and the routed topics, which only the routers write (R28)
allow worker,worker-extra Read,DescribeConfigs --topic $topic.config
allow worker,worker-extra Describe --group patternstudio-config- --resource-pattern-type prefixed
allow worker,worker-extra Read --topic $topic.routed. --resource-pattern-type prefixed
allow api Read,Write,DescribeConfigs --topic $topic.rules --topic $topic.config --topic $topic.webhooks
allow api Write,DescribeConfigs --topic $topic.events
allow api Read,DescribeConfigs --topic $topic.alerts
allow api Read --topic $topic.dead-letter  # the overflows of the rules (R26)
allow api Read --group patternstudio-api- --resource-pattern-type prefixed  # the one of the webhooks too
allow api Describe --group patternstudio-config- --resource-pattern-type prefixed
allow api Describe --group patternstudio-rules- --resource-pattern-type prefixed
allow api Describe --group patternstudio-worker  # no worker of 2.1 is left when a config topic moves to format 2 (R36)
allow api Write --transactional-id $topic.config-writer
allow api Create,Describe --topic $topic.routed. --resource-pattern-type prefixed  # the routed topics (R28)
allow producer Write --topic $topic.events
# the routers: they read the routes and the events topic, and write only the routed topics, in transactions, and
# the dead letters. A source topic other than the events topic needs Read for "router" too (docs/runtime.md)
allow router Read,DescribeConfigs --topic $topic.config
allow router Describe --group patternstudio-config- --resource-pattern-type prefixed
allow router Read --topic $topic.events
allow router Read --group patternstudio-router
allow router Write --topic $topic.routed. --resource-pattern-type prefixed
allow router Write --transactional-id patternstudio-router. --resource-pattern-type prefixed
allow router Write --topic $topic.dead-letter
permissions > "$work/after"
if cmp -s "$work/before" "$work/after"; then echo "permissions: exist"; else echo "permissions: added"; fi
# what these users may do besides, from an older version or by hand. DescribeConfigs is DESCRIBE_CONFIGS in the list
sed -E 's/ DescribeConfigs / DESCRIBE_CONFIGS /' "$work/given" | awk '{ $3 = toupper($3); $4 = toupper($4); print }' | sort > "$work/wanted"
while read -r line; do
  echo "permission that this script does not give: $line"
  differences=$((differences + 1))
done < <(comm -13 "$work/wanted" "$work/after" | { grep -E '^User:(worker|worker-extra|api|producer|router|\*) ' || true; })

# ------------------------------------------------------------ until every broker knows the topics
# They hear of a new topic one after the other, and a worker that joins its group in between can stay without
# partitions. Each broker is asked for the partitions that it has on its disk: with three replicas, all of them.
wanted=$(topics | awk '{ print $1 }' | paste -sd, -)
total=$(kafka kafka-topics.sh --describe | awk -v names=",$wanted," '
  /^Topic: / && /PartitionCount/ && index(names, "," $2 ",") {
    match($0, /PartitionCount: [0-9]+/); p = substr($0, RSTART + 16, RLENGTH - 16)
    match($0, /ReplicationFactor: [0-9]+/); sum += p * substr($0, RSTART + 19, RLENGTH - 19)
  } END { print sum }')
for _ in $(seq 30); do
  known=$(kafka kafka-log-dirs.sh --describe --topic-list "$wanted" 2> /dev/null \
    | { grep -o '"partition":"[^"]*"' || true; } | wc -l)
  [ "$known" -lt "$total" ] || break
  sleep 1
done
if [ "$known" -lt "$total" ]; then
  echo "ERROR: the brokers have only $known of the $total replicas of the topics. Repeat this before you start the workers" >&2
  exit 1
fi
[ "$differences" = 0 ] || echo "$differences differences: nothing was changed. See docs/high-availability.md, \"Topics and permissions that differ\""
echo "done: the topics are on every broker"
