#!/usr/bin/env bash
# The secrets of a new cluster (docker-compose.ha.yml):
#
#   new-cluster.sh                      prints a cluster id, the passwords of the six users, and a token of the API
#   new-cluster.sh DIR HOST1,HOST2,HOST3   writes them, with the addresses of the three machines, to
#                                       DIR/node1.env, node2.env and node3.env, and to DIR/worker.env for
#                                       machines with workers only (profile "worker" of docker-compose.ha.yml), and
#                                       the token of the metrics of the workers to DIR/metrics.token, the key that
#                                       encrypts the secrets of the webhooks to DIR/api-secret.key, and the key pair
#                                       that signs the rules to DIR/rules-signing.key (of the APIs) and
#                                       DIR/rules-signing.pub (of the workers). It prints no secret.
#   new-cluster.sh one-node DIR         the same for the one machine of docker-compose.runtime.yml, in the
#                                       directories of its services: the passwords of the users broker, worker,
#                                       api and producer to DIR/kafka/users.env, the login of each client to
#                                       DIR/worker/worker.properties, DIR/api/api.properties and
#                                       DIR/producer.properties, the token of the metrics to DIR/worker/metrics.token,
#                                       and the key pair of the rules to DIR/api/rules-signing.key and
#                                       DIR/worker/rules-signing.pub. Nothing if DIR/kafka/users.env exists.
#
# The files get mode 600, but for the public key (644), and are never overwritten. Run it once: the three
# machines need the same values.
set -euo pipefail
umask 077

fail() { echo "error: $*" >&2; exit 1; }
password() { openssl rand -hex 24; }

# 16 bytes in base64 for URLs. Kafka's tools take a "-" at the start for an option
cluster_id() {
  local id=-
  while [[ $id == -* ]]; do id=$(openssl rand -base64 16 | tr '+/' '-_' | tr -d '=\r\n'); done
  echo "$id"
}

secrets() {
  local id broker worker extra api producer router token
  id=$(cluster_id); broker=$(password); worker=$(password); extra=$(password); api=$(password); producer=$(password)
  router=$(password); token=$(password)
  cat <<VALUES
PATTERNSTUDIO_CLUSTER_ID=$id
PATTERNSTUDIO_BROKER_PASSWORD=$broker
PATTERNSTUDIO_WORKER_PASSWORD=$worker
PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=$extra
PATTERNSTUDIO_API_PASSWORD=$api
PATTERNSTUDIO_PRODUCER_PASSWORD=$producer
PATTERNSTUDIO_ROUTER_PASSWORD=$router
PATTERNSTUDIO_API_TOKENS=$token
VALUES
}

# Ed25519: the APIs sign every rule with the private key, the workers check it with the public one
# (docs/high-availability.md, "Signed rules"). openssl reports progress on stderr: shown only if it fails
key_pair() {  # PRIVATE PUBLIC
  local said
  said=$(openssl genpkey -algorithm ed25519 -out "$1" 2>&1) || fail "no key pair: $said"
  chmod 600 "$1"
  openssl pkey -in "$1" -pubout -out "$2" 2> /dev/null || fail "no public key"
  chmod 644 "$2"  # no secret
}

# the login of one user, in the file format of PATTERNSTUDIO_KAFKA_CONFIG_FILE (docs/runtime.md)
login() {  # USER PASSWORD
  printf '%s\n' "# the user $1 of the broker of docker-compose.runtime.yml" security.protocol=SASL_SSL \
    sasl.mechanism=PLAIN "sasl.username=$1" "sasl.password=$2"
}

one_node() {
  local dir=$1 broker worker api producer
  if [ -e "$dir/kafka/users.env" ]; then
    echo "$dir has its passwords already"
    return
  fi
  mkdir -p "$dir/kafka" "$dir/worker" "$dir/api"
  broker=$(password); worker=$(password); api=$(password); producer=$(password)
  login worker "$worker" > "$dir/worker/worker.properties"
  login api "$api" > "$dir/api/api.properties"
  {
    login producer "$producer"
    echo "# the CA of the broker, from the directory of docker-compose.runtime.yml; it connects to 127.0.0.1:29092"
    echo "ssl.ca.location=secrets/ca/ca.pem"
  } > "$dir/producer.properties"
  password > "$dir/worker/metrics.token"
  key_pair "$dir/api/rules-signing.key" "$dir/worker/rules-signing.pub"
  chmod 600 "$dir/worker/worker.properties" "$dir/api/api.properties" "$dir/producer.properties" "$dir/worker/metrics.token"
  # the last one: its presence says that the others are there
  cat > "$dir/kafka/users.env.new" <<ENV
PATTERNSTUDIO_BROKER_PASSWORD=$broker
PATTERNSTUDIO_WORKER_PASSWORD=$worker
PATTERNSTUDIO_API_PASSWORD=$api
PATTERNSTUDIO_PRODUCER_PASSWORD=$producer
ENV
  chmod 600 "$dir/kafka/users.env.new"
  mv "$dir/kafka/users.env.new" "$dir/kafka/users.env"
  echo "wrote the passwords of the users broker, worker, api and producer to $dir"
}

if [ $# -eq 0 ]; then
  secrets
  exit
fi
if [ "$1" = one-node ]; then
  [ $# -eq 2 ] || { sed -n '12s/^# *//p' "$0" >&2; exit 2; }
  one_node "$2"
  exit
fi
[ $# -eq 2 ] || { sed -n '4,5s/^# *//p' "$0" >&2; exit 2; }
dir=$1
IFS=, read -r -a hosts <<< "$2"
[ "${#hosts[@]}" -eq 3 ] || fail "three addresses are needed, with commas between them: $2"
[ "$(printf '%s\n' "${hosts[@]}" | sort -u | wc -l)" -eq 3 ] || fail "the addresses must differ: $2"
for host in "${hosts[@]}"; do
  [[ $host =~ ^[A-Za-z0-9][A-Za-z0-9.-]*$ ]] || fail "not an IPv4 address or a host name: $host"
done
mkdir -p "$dir"
for file in node1.env node2.env node3.env worker.env metrics.token api-secret.key rules-signing.key rules-signing.pub; do
  [ ! -e "$dir/$file" ] || fail "$dir/$file exists already"
done

values=$(secrets)
for node in 1 2 3; do
  host=${hosts[node - 1]}
  bind=$host
  [[ $host =~ ^[0-9.]+$ ]] || bind=  # a name: Compose asks for the address
  cat > "$dir/node$node.env" <<ENV
# machine $node of 3; see deploy/ha/node.env.example
PATTERNSTUDIO_NODE=$node
PATTERNSTUDIO_HOST=$host
PATTERNSTUDIO_BIND_ADDRESS=$bind
PATTERNSTUDIO_HOST_1=${hosts[0]}
PATTERNSTUDIO_HOST_2=${hosts[1]}
PATTERNSTUDIO_HOST_3=${hosts[2]}
$values
ENV
  chmod 600 "$dir/node$node.env"
done
cat > "$dir/worker.env" <<ENV
# a machine with workers only, as the user worker-extra:
#   docker compose --env-file worker.env -f docker-compose.ha.yml --profile worker up -d --build worker-extra
# with ca.pem, metrics.token and rules-signing.pub in /etc/patternstudio/certs (PATTERNSTUDIO_CERTS)
PATTERNSTUDIO_HOST_1=${hosts[0]}
PATTERNSTUDIO_HOST_2=${hosts[1]}
PATTERNSTUDIO_HOST_3=${hosts[2]}
PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=$(sed -n 's/^PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=//p' <<< "$values")
# Compose asks for every variable of the file, also of the services that this machine does not run. These
# are none of the secrets of the cluster: with them Kafka and the API refuse to start here
PATTERNSTUDIO_NODE=0
PATTERNSTUDIO_HOST=none
PATTERNSTUDIO_BIND_ADDRESS=127.0.0.1
PATTERNSTUDIO_CLUSTER_ID=none
PATTERNSTUDIO_BROKER_PASSWORD=none
PATTERNSTUDIO_WORKER_PASSWORD=none
PATTERNSTUDIO_API_PASSWORD=none
PATTERNSTUDIO_PRODUCER_PASSWORD=none
PATTERNSTUDIO_ROUTER_PASSWORD=none
PATTERNSTUDIO_API_TOKENS=none:none:none
ENV
chmod 600 "$dir/worker.env"
# what Prometheus sends to the workers of every machine (docs/high-availability.md, "Everyday commands")
password > "$dir/metrics.token"
chmod 600 "$dir/metrics.token"
# 32 random bytes: the APIs keep the secrets of the webhooks encrypted with it (docs/high-availability.md, "Secret key")
openssl rand 32 > "$dir/api-secret.key"
chmod 600 "$dir/api-secret.key"
key_pair "$dir/rules-signing.key" "$dir/rules-signing.pub"
echo "wrote $dir/node1.env, node2.env, node3.env, worker.env, metrics.token, api-secret.key and rules-signing.key; they hold secrets, rules-signing.pub does not"
