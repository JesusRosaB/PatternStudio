#!/usr/bin/env bash
# Makes the certificates of docker-compose.ha.yml with openssl:
#
#   make-certs.sh ca DIR                        a private CA of the brokers: DIR/ca.key and DIR/ca.pem
#   make-certs.sh node DIR NAME ADDRESS[,...]   a certificate that it signs: DIR/NAME/{node.key,node.crt,ca.pem}
#   make-certs.sh api-ca DIR                    a private CA of the HTTP endpoints: DIR/api-ca.key and DIR/api-ca.pem
#   make-certs.sh api DIR NAME [ADDRESS...]     a certificate that it signs: DIR/NAME/{api.key,api.crt,api-ca.pem}
#   make-certs.sh one-node DIR                  all of them for docker-compose.runtime.yml, one machine: the CAs in
#                                               DIR/ca, and DIR/kafka/{node.key,node.crt,ca.pem} for the broker and
#                                               DIR/api/{api.key,api.crt,ca.pem} for the API, both named 127.0.0.1
#                                               and localhost, and DIR/worker/ca.pem. Nothing if they exist already
#
# ADDRESS is each IP address or host name by which others reach that machine: clients refuse any other. Without
# one, an API certificate names NAME. A node certificate serves Kafka, between brokers and to clients; an API
# certificate only serves HTTPS, of the API or of the metrics of a worker, so a stolen one cannot pass for a broker.
# Whoever has ca.key or api-ca.key can pretend to be any machine: keep DIR off the three machines, and copy only
# DIR/NAME there. Nothing is overwritten. Certificates are valid for 825 days, the CAs for ten years; none is made
# that would end after its CA.
set -euo pipefail
umask 077

DAYS=825
CA_DAYS=3650

usage() { sed -n '4,11s/^# *//p' "$0" >&2; exit 2; }
fail() { echo "error: $*" >&2; exit 1; }
# openssl reports progress on stderr: show it only if it fails
quietly() { local said; said=$("$@" 2>&1) || { echo "$said" >&2; return 1; }; }
new_key() { quietly openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1"; }

unfinished=()  # removed if something fails, so that the next try can start again
clean() {
  local code=$?
  [ "$code" -eq 0 ] || [ "${#unfinished[@]}" -eq 0 ] || rm -rf -- "${unfinished[@]}"
  exit "$code"
}
trap clean EXIT

# make_ca DIR FILE WHAT TITLE [NOTE]: DIR/FILE.key and DIR/FILE.pem, named "PatternStudio TITLE DATE"; NOTE is said of the key
make_ca() {
  local dir=$1 ca=$1/$2 what=$3 title=$4 note=${5:-"secret: keep it off the three machines"}
  mkdir -p "$dir"
  [ ! -e "$ca.key" ] && [ ! -e "$ca.pem" ] || fail "$dir has $what already"
  unfinished=("$ca.key" "$ca.pem" "$ca.cnf")
  cat > "$ca.cnf" <<CONFIG
[req]
distinguished_name = name
x509_extensions = ca
prompt = no
[name]
CN = PatternStudio $title $(date -u +%Y-%m-%d)
[ca]
basicConstraints = critical, CA:true, pathlen:0
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
CONFIG
  new_key "$ca.key"
  quietly openssl req -x509 -new -sha256 -config "$ca.cnf" -key "$ca.key" -days "$CA_DAYS" -out "$ca.pem"
  rm "$ca.cnf"
  chmod 644 "$ca.pem"  # no secret
  echo "made $ca.key ($note) and $ca.pem"
}

# make_leaf DIR CA KIND NAME USAGES ADDRESS...: DIR/NAME/{KIND.key,KIND.crt,CA.pem}, signed by DIR/CA.key
make_leaf() {
  local dir=$1 ca=$2 kind=$3 name=$4 usages=$5 out=$1/$4 names="" address kind_of make=$2
  shift 5
  [ "$ca" = api-ca ] || make=ca
  [ -r "$dir/$ca.key" ] || fail "$dir/$ca.key does not exist or cannot be read: make-certs.sh $make $dir"
  [[ $name =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || fail "a name has letters, digits, '.', '_' and '-': $name"
  for address in "$@"; do
    if [[ $address =~ ^[0-9.]+$ || $address == *:* ]]; then kind_of=IP; else kind_of=DNS; fi
    [[ $address =~ ^[A-Za-z0-9.:-]+$ ]] || fail "not an address: $address"
    names+=${names:+,}$kind_of:$address
  done
  [ -n "$names" ] || usage
  [ ! -e "$out" ] || fail "$out exists already"
  # a certificate that ends after its CA fails on the day the CA ends
  openssl x509 -in "$dir/$ca.pem" -noout -checkend $((DAYS * 86400)) >/dev/null 2>&1 || fail \
    "$dir/$ca.pem ends on $(openssl x509 -in "$dir/$ca.pem" -noout -enddate | cut -d= -f2), before the certificate would ($DAYS days): make a new CA with make-certs.sh $make, see docs/high-availability.md, \"Renewing the certificates\""
  mkdir "$out"
  unfinished=("$out")
  cat > "$out/$kind.cnf" <<CONFIG
[req]
distinguished_name = name
prompt = no
[name]
CN = $name
[node]
basicConstraints = critical, CA:false
keyUsage = critical, digitalSignature
extendedKeyUsage = $usages
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
subjectAltName = $names
CONFIG
  new_key "$out/$kind.key"
  quietly openssl req -new -sha256 -config "$out/$kind.cnf" -key "$out/$kind.key" -out "$out/$kind.csr"
  quietly openssl x509 -req -sha256 -in "$out/$kind.csr" -CA "$dir/$ca.pem" -CAkey "$dir/$ca.key" \
    -set_serial "0x$(openssl rand -hex 15)" -days "$DAYS" \
    -extfile "$out/$kind.cnf" -extensions node -out "$out/$kind.crt"
  rm "$out/$kind.cnf" "$out/$kind.csr"
  cp "$dir/$ca.pem" "$out/$ca.pem"
  chmod 644 "$out/$kind.crt" "$out/$ca.pem"
  echo "made $out for $names, valid until $(openssl x509 -in "$out/$kind.crt" -noout -enddate | cut -d= -f2)"
}

case ${1:-} in
  ca) [ $# -eq 2 ] || usage; make_ca "$2" ca "a CA" CA;;
  node) [ $# -eq 4 ] || usage; make_leaf "$2" ca node "$3" "serverAuth, clientAuth" ${4//,/ };;
  api-ca) [ $# -eq 2 ] || usage; make_ca "$2" api-ca "an API CA" "API CA";;
  api)
    [ $# -ge 3 ] || usage
    dir=$2 name=$3
    shift 3
    [ $# -gt 0 ] || set -- "$name"  # without an address, the name is the address
    make_leaf "$dir" api-ca api "$name" serverAuth ${*//,/ };;
  one-node)
    [ $# -eq 2 ] || usage
    dir=$2
    if [ -e "$dir/kafka/node.crt" ] && [ -e "$dir/api/api.crt" ]; then
      echo "$dir has its certificates already"
      exit 0
    fi
    # made apart, and moved into the directories of the services at the end: a failure leaves nothing half made
    new=$dir/.certs-new
    rm -rf -- "$new"
    mkdir -p "$new" "$dir/kafka" "$dir/api" "$dir/worker"
    make_ca "$new" ca "a CA" CA secret
    make_ca "$new" api-ca "an API CA" "API CA" secret
    make_leaf "$new" ca node kafka "serverAuth, clientAuth" kafka localhost 127.0.0.1
    make_leaf "$new" api-ca api api serverAuth localhost 127.0.0.1
    unfinished=("$new")
    mv "$new/kafka/node.key" "$new/kafka/node.crt" "$dir/kafka/"
    mv "$new/api/api.key" "$new/api/api.crt" "$dir/api/"
    for service in kafka api worker; do cp "$new/ca.pem" "$dir/$service/ca.pem" && chmod 644 "$dir/$service/ca.pem"; done
    rm -rf -- "$new/kafka" "$new/api" "$dir/ca"
    mv "$new" "$dir/ca"
    chmod 755 "$dir/ca"  # the two CAs can be read, their keys not
    unfinished=()
    echo "made the certificates of $dir; the keys of the CAs are in $dir/ca";;
  *) usage;;
esac
