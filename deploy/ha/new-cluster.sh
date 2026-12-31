#!/usr/bin/env bash
# The secrets of a new cluster (docker-compose.ha.yml):
#
#   new-cluster.sh                      prints a cluster id, the passwords of the four users, and a token of the API
#   new-cluster.sh DIR HOST1,HOST2,HOST3   writes them, with the addresses of the three machines, to
#                                       DIR/node1.env, node2.env and node3.env, and to DIR/worker.env for
#                                       machines with workers only (docker-compose.worker.yml), and the token of
#                                       the metrics of the workers to DIR/metrics.token, the key that encrypts
#                                       the secrets of the webhooks to DIR/api-secret.key, and the key pair that
#                                       signs the rules to DIR/rules-signing.key (of the APIs) and
#                                       DIR/rules-signing.pub (of the workers). It prints no secret.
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
  local id broker worker api producer token
  id=$(cluster_id); broker=$(password); worker=$(password); api=$(password); producer=$(password); token=$(password)
  cat <<VALUES
PATTERNSTUDIO_CLUSTER_ID=$id
PATTERNSTUDIO_BROKER_PASSWORD=$broker
PATTERNSTUDIO_WORKER_PASSWORD=$worker
PATTERNSTUDIO_API_PASSWORD=$api
PATTERNSTUDIO_PRODUCER_PASSWORD=$producer
PATTERNSTUDIO_API_TOKENS=$token
VALUES
}

if [ $# -eq 0 ]; then
  secrets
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
# a machine with workers only: docker compose --env-file worker.env -f docker-compose.worker.yml up -d --build
PATTERNSTUDIO_BOOTSTRAP=${hosts[0]}:9094,${hosts[1]}:9094,${hosts[2]}:9094
PATTERNSTUDIO_CLUSTER_USER=worker
PATTERNSTUDIO_CLUSTER_PASSWORD=$(sed -n 's/^PATTERNSTUDIO_WORKER_PASSWORD=//p' <<< "$values")
PATTERNSTUDIO_CA_FILE=/etc/patternstudio/certs/ca.pem
PATTERNSTUDIO_METRICS_TOKEN_FILE=/etc/patternstudio/certs/metrics.token
PATTERNSTUDIO_RULES_PUBLIC_KEY_FILE=/etc/patternstudio/certs/rules-signing.pub
ENV
chmod 600 "$dir/worker.env"
# what Prometheus sends to the workers of every machine (docs/high-availability.md, "Everyday commands")
password > "$dir/metrics.token"
chmod 600 "$dir/metrics.token"
# 32 random bytes: the APIs keep the secrets of the webhooks encrypted with it (docs/high-availability.md, "Secret key")
openssl rand 32 > "$dir/api-secret.key"
chmod 600 "$dir/api-secret.key"
# Ed25519: the APIs sign every rule with the private key, the workers check it with the public one
# (docs/high-availability.md, "Signed rules"). openssl reports progress on stderr: shown only if it fails
said=$(openssl genpkey -algorithm ed25519 -out "$dir/rules-signing.key" 2>&1) || fail "no key pair: $said"
chmod 600 "$dir/rules-signing.key"
openssl pkey -in "$dir/rules-signing.key" -pubout -out "$dir/rules-signing.pub" 2> /dev/null || fail "no public key"
chmod 644 "$dir/rules-signing.pub"  # no secret
echo "wrote $dir/node1.env, node2.env, node3.env, worker.env, metrics.token, api-secret.key and rules-signing.key; they hold secrets, rules-signing.pub does not"
