#!/bin/sh
# Runs before Kafka in its container, at every start (docker-compose.ha.yml), and then starts the command that it
# is given. It ends with code 1 if Kafka could not work, and says why:
#   * the env file is not the one of this machine;
#   * a certificate file is missing, or this user cannot read it;
#   * the data directory cannot be written;
#   * node.crt has expired (a certificate that ends within 30 days, or an expired one in ca.pem, gives a warning).
# While the clock is not synchronised it waits, because the brokers' clocks decide when an event happened. With
# PATTERNSTUDIO_CLOCK_CHECK=warn it only warns. A data directory on an SD card gives a warning too.
set -u
trap 'exit 143' TERM INT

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

CERTS=${CERTS:-/certs}
DATA=${KAFKA_LOG_DIRS:-/var/lib/kafka/data}
SYS=${SYS:-/sys}
MOUNTINFO=${MOUNTINFO:-/proc/self/mountinfo}
KEYSTORE=${KAFKA_SSL_KEYSTORE_LOCATION:-/tmp/node.pem}

say() { echo "check-node: $*" >&2; }
fail() { say "ERROR: $*"; exit 1; }

node=${PATTERNSTUDIO_NODE:-}
case $node in 1|2|3) ;; *) fail "PATTERNSTUDIO_NODE must be 1, 2 or 3, not '$node'";; esac
# shellcheck disable=SC2086 # three words
expected=$(set -- ${PATTERNSTUDIO_HOSTS:-}; shift $((node - 1)) && echo "${1:-}")
[ "$expected" = "${PATTERNSTUDIO_HOST:-}" ] || fail \
  "PATTERNSTUDIO_HOST is '${PATTERNSTUDIO_HOST:-}', but PATTERNSTUDIO_HOST_$node is '$expected': is this the env file of another machine?"

for file in node.key node.crt ca.pem; do
  path=$CERTS/$file
  [ -e "$path" ] || fail "$path does not exist (or its directory cannot be read by user $(id -u))"
  [ -r "$path" ] || fail \
    "$path cannot be read by user $(id -u); it belongs to user $(stat -c '%u, mode %a' "$path"). On the machine: sudo chown $(id -u) node.key"
  [ -s "$path" ] || fail "$path is empty"
done
[ -w "$DATA" ] || fail "$DATA cannot be written by user $(id -u). For a directory of the machine: sudo chown $(id -u) DIRECTORY"

# ------------------------------------------------------------ the disk
# MAJOR:MINOR of the mount that holds the data, and its device: mmcblk0p2 is a partition of mmcblk0. An eMMC
# chip has the same name, but not the type SD
device=$(awk -v data="$DATA" '
  { at = $5; if (at == "/" || data == at || index(data "/", at "/") == 1)
      if (length(at) >= best) { best = length(at); found = $3 } }
  END { print found }' "$MOUNTINFO")
disk=$(readlink -f "$SYS/dev/block/$device" 2>/dev/null)
for where in "$disk" "${disk%/*}"; do
  if [ "$(cat "$where/device/type" 2>/dev/null)" = SD ]; then
    say "WARNING: the data of Kafka is on an SD card (${where##*/}). It is slow and wears out: use an SSD, see PATTERNSTUDIO_KAFKA_DATA"
  fi
done

# ------------------------------------------------------------ the clock
clock() {  # synchronised, not, or unknown; 5 is TIME_ERROR of the kernel
  case $(adjtimex 2>/dev/null) in
    *"return value: 5"*) echo not;;
    *"return value: "*) echo synchronised;;
    *) echo unknown;;
  esac
}
waited=0
while state=$(clock); [ "$state" != synchronised ]; do
  if [ "$state" = unknown ]; then
    say "WARNING: whether the clock is synchronised cannot be read"
    break
  fi
  if [ "${PATTERNSTUDIO_CLOCK_CHECK:-wait}" = warn ]; then
    say "WARNING: the clock of this machine is not synchronised ($(date -u +%FT%TZ)). Windows and absences can be wrong"
    break
  fi
  [ $((waited % 60)) -ne 0 ] || say \
    "waiting: the clock of this machine is not synchronised ($(date -u +%FT%TZ)). Kafka starts once NTP has set it (timedatectl); PATTERNSTUDIO_CLOCK_CHECK=warn starts it anyway"
  sleep 5 &
  wait $!
  waited=$((waited + 5))
done

# ------------------------------------------------------------ the end dates of the certificates
# after the clock, which they are compared with
# "YEAR-MM-DD HH:MM:SS" of each certificate in the file, from keytool of the image
ends() {
  keytool -J-Duser.language=en -J-Duser.timezone=UTC -printcert -file "$1" 2>/dev/null | awk '
    / until: / { split("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec", names, " ")
      for (i in names) number[names[i]] = i
      n = split($0, w, " "); printf "%s-%02d-%02d %s\n", w[n], number[w[n - 4]], w[n - 3], w[n - 2] }'
}
RENEW='renew it: docs/high-availability.md, "Renewing the certificates"'
EXPIRED='put a new one in place on all machines first: docs/high-availability.md, "Renewing the certificates", "Already expired"'
if command -v keytool >/dev/null 2>&1; then
  now=$(date -u +%s)
  for file in node.crt ca.pem; do
    path=$CERTS/$file
    found=$(ends "$path")
    [ -n "$found" ] || fail "$path holds no certificate that keytool can read"
    echo "$found" | while read -r end; do
      end_s=$(date -u -d "$end" +%s 2>/dev/null) || fail "the end date of a certificate in $path cannot be read: '$end'"
      left=$(( (end_s - now) / 86400 ))
      if [ "$end_s" -le "$now" ]; then
        # the others refuse a broker whose own certificate has expired; an old CA beside a new one does no harm
        [ "$file" = ca.pem ] || fail "a certificate in $path expired on $end UTC (the clock here says $(date -u '+%F %T')): the others refuse this broker; $EXPIRED"
        say "WARNING: a certificate in $path expired on $end UTC: take it out of the file"
      elif [ "$left" -lt 30 ]; then
        say "WARNING: a certificate in $path ends in $left days, on $end UTC: $RENEW"
      fi
    done || exit 1
  done
else
  say "WARNING: keytool is missing: the end dates of the certificates are not checked"
fi

# Kafka takes the key and the certificate from one file
(umask 077 && cat "$CERTS/node.key" "$CERTS/node.crt" > "$KEYSTORE") || fail "$KEYSTORE cannot be written"
say "ok"
[ $# -eq 0 ] || exec "$@"
