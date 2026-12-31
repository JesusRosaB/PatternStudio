#!/usr/bin/env bash
# Makes the certificates of docker-compose.ha.yml with openssl:
#
#   make-certs.sh ca DIR                        a private CA: DIR/ca.key and DIR/ca.pem
#   make-certs.sh node DIR NAME ADDRESS[,...]   a certificate that it signs: DIR/NAME/{node.key,node.crt,ca.pem}
#
# ADDRESS is each IP address or host name by which others reach that machine: clients refuse any other. Whoever
# has ca.key can pretend to be any machine: keep DIR off the three machines, and copy only DIR/NAME there.
# Nothing is overwritten. Certificates are valid for 825 days, the CA for ten years; none is made that would end after its CA.
set -euo pipefail
umask 077

DAYS=825
CA_DAYS=3650

usage() { sed -n '4,5s/^# *//p' "$0" >&2; exit 2; }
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

make_ca() {
  local dir=$1
  mkdir -p "$dir"
  [ ! -e "$dir/ca.key" ] && [ ! -e "$dir/ca.pem" ] || fail "$dir has a CA already"
  unfinished=("$dir/ca.key" "$dir/ca.pem" "$dir/ca.cnf")
  cat > "$dir/ca.cnf" <<CONFIG
[req]
distinguished_name = name
x509_extensions = ca
prompt = no
[name]
CN = PatternStudio CA $(date -u +%Y-%m-%d)
[ca]
basicConstraints = critical, CA:true, pathlen:0
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
CONFIG
  new_key "$dir/ca.key"
  quietly openssl req -x509 -new -sha256 -config "$dir/ca.cnf" -key "$dir/ca.key" -days "$CA_DAYS" -out "$dir/ca.pem"
  rm "$dir/ca.cnf"
  chmod 644 "$dir/ca.pem"  # no secret
  echo "made $dir/ca.key (secret: keep it off the three machines) and $dir/ca.pem"
}

make_node() {
  local dir=$1 name=$2 addresses=$3 out=$1/$2 names="" address kind
  [ -r "$dir/ca.key" ] || fail "$dir/ca.key does not exist or cannot be read: make-certs.sh ca $dir"
  [[ $name =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || fail "a name has letters, digits, '.', '_' and '-': $name"
  for address in ${addresses//,/ }; do
    if [[ $address =~ ^[0-9.]+$ || $address == *:* ]]; then kind=IP; else kind=DNS; fi
    [[ $address =~ ^[A-Za-z0-9.:-]+$ ]] || fail "not an address: $address"
    names+=${names:+,}$kind:$address
  done
  [ -n "$names" ] || usage
  [ ! -e "$out" ] || fail "$out exists already"
  # a certificate that ends after its CA fails on the day the CA ends
  openssl x509 -in "$dir/ca.pem" -noout -checkend $((DAYS * 86400)) >/dev/null 2>&1 || fail \
    "$dir/ca.pem ends on $(openssl x509 -in "$dir/ca.pem" -noout -enddate | cut -d= -f2), before the certificate would ($DAYS days): make a new CA with make-certs.sh ca, see docs/high-availability.md, \"Renewing the certificates\""
  mkdir "$out"
  unfinished=("$out")
  cat > "$out/node.cnf" <<CONFIG
[req]
distinguished_name = name
prompt = no
[name]
CN = $name
[node]
basicConstraints = critical, CA:false
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth, clientAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
subjectAltName = $names
CONFIG
  new_key "$out/node.key"
  quietly openssl req -new -sha256 -config "$out/node.cnf" -key "$out/node.key" -out "$out/node.csr"
  quietly openssl x509 -req -sha256 -in "$out/node.csr" -CA "$dir/ca.pem" -CAkey "$dir/ca.key" \
    -set_serial "0x$(openssl rand -hex 15)" -days "$DAYS" \
    -extfile "$out/node.cnf" -extensions node -out "$out/node.crt"
  rm "$out/node.cnf" "$out/node.csr"
  cp "$dir/ca.pem" "$out/ca.pem"
  chmod 644 "$out/node.crt" "$out/ca.pem"
  echo "made $out for $names, valid until $(openssl x509 -in "$out/node.crt" -noout -enddate | cut -d= -f2)"
}

case ${1:-} in
  ca) [ $# -eq 2 ] || usage; make_ca "$2";;
  node) [ $# -eq 4 ] || usage; make_node "$2" "$3" "$4";;
  *) usage;;
esac
