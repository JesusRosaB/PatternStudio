# Three machines: PatternStudio without a single point of failure

With `docker-compose.ha.yml` each of three machines runs a Kafka broker that is also a controller, one or more workers,
one router and one API. Any one of them can fail: the others go on, and nothing that was confirmed is lost. When a second one fails, everything
stops until one of the two is back.

For one machine, use `docker-compose.runtime.yml` ([Docker compose](runtime.md#docker-compose)). A cluster of one broker cannot be turned into
one of three: [From one broker to three](#from-one-broker-to-three) moves to a new one.

- [What you need](#what-you-need)
- [The firewall](#the-firewall)
- [The address after a power cut](#the-address-after-a-power-cut)
- [Clocks](#clocks)
- [Certificates and passwords](#certificates-and-passwords)
- [First start](#first-start)
- [Rules from a database of 2.0](#rules-from-a-database-of-20)
- [Upgrade from 2.0](#upgrade-from-20)
- [Upgrade from 2.1](#upgrade-from-21)
- [From one broker to three](#from-one-broker-to-three)
- [Everyday commands](#everyday-commands)
- [Secret key](#secret-key)
- [Signed rules](#signed-rules)
- [Adding workers](#adding-workers)
- [Routers](#routers)
- [Producers that write to Kafka](#producers-that-write-to-kafka)
- [Kafka that you have already](#kafka-that-you-have-already)
- [Topics and permissions that differ](#topics-and-permissions-that-differ)
- [Load balancers](#load-balancers)
- [When a machine is lost](#when-a-machine-is-lost)
- [Replacing a machine](#replacing-a-machine)
- [Renewing the certificates](#renewing-the-certificates)
- [All machines lose power](#all-machines-lose-power)
- [When something does not start](#when-something-does-not-start)

**What was tested.** `tests/integration/test_ha_stack.py` starts three nodes of this file on one computer (amd64), with TLS, the
passwords and the permissions. It checks the start in the order below, alerts from one node to another, the permissions, what the log
says about a wrong password, a wrong address and a key that cannot be read, that a rule written into the rules topic with the
password of the APIs but without a signature runs on no worker, a node that is killed, and one that comes back empty.
`tests/integration/test_certificate_renewal.py` follows [Renewing the certificates](#renewing-the-certificates) on the same three nodes while 20 events a second
arrive, and compares the events topic and the alerts with what was sent. It then checks that a broker with its old certificate does not
start, or, with the old CA still in its `ca.pem`, that a client refuses the handshake, and it follows [Already expired](#already-expired)
with certificates that expire while events arrive.
`tests/integration/test_load_balancers.py` runs the two [load balancers](#load-balancers) of `deploy/ha` in Docker, in front of APIs with
TLS on one computer and one broker. `tests/integration/test_ha_faults.py` kills brokers, cuts them off, restarts them in turn, stops two
of three and fills a disk, on the same three nodes and under load, and compares the alerts with a replay of the events topic.
Not tested yet: three real machines, arm64, a power cut, and the load that small machines can take. The memory limits are therefore
estimates. [What is not verified](runtime.md#what-is-not-verified) has the full list. Those tests do not use the published ports. The rules for the firewall and for the address below were tried by hand, with three
nodes in containers that run Docker.

## What you need

- **Three machines** in one private network, each with a fixed IPv4 address or a name that the others can resolve, at least 4 GB of memory, and a
  64-bit Linux with Docker Engine 28 or later and the Compose plugin 2.24 or newer: older engines let the computers of the same
  network segment reach ports published on `127.0.0.1`. Kafka and `init` refuse an older engine when Compose passes its version:
  `export PATTERNSTUDIO_DOCKER_ENGINE=$(docker version --format '{{.Server.Version}}')` before `docker compose`, or the same
  variable in the env file (a container cannot ask Docker itself). The four services have memory limits of 2.2 GB in all
  (the router 192 MB), and limits of processes, threads included (`pids_limit`: Kafka 1024, a worker 1024, the router 512, the API
  2048). These are estimates of a few times the peak (about 500 threads for the API during a change of leader), not yet measured on
  real machines.
- **An SSD, NVMe or eMMC for Kafka**, not an SD card: those are slow, and Kafka writes all the time, which wears them out. Kafka logs a warning
  if its data is on one.
- **A clock that NTP keeps right** on every machine ([Clocks](#clocks)).
- **A fourth place for the keys of the two CAs**, such as your own computer ([Certificates](#certificates-and-passwords)).
- The same version of PatternStudio on the three: a copy of this repository on each.

These ports must be open between the machines, and only for them and for your clients:

| Port | For | Who must reach it |
|---|---|---|
| 9094 | Kafka: brokers, workers, APIs, producers | the three machines, machines with more workers, producers |
| 9093 | the controllers of Kafka | the three machines |
| 8000 | the API, HTTPS only | your clients, or your [load balancers](#load-balancers) |

They must also be free on each machine: Compose stops with `address already in use` when another program listens on one of
them, also on `0.0.0.0` (look with `ss -ltn`). The Compose file has no setting for the ports. If, for example, a Kafka of
your own holds 9093, let the controllers use another port on **all three** machines with a file of your own,
`/etc/patternstudio/ports.yml`, and add `-f /etc/patternstudio/ports.yml` at the end of the alias `ha` (and of `ha21` in
[Upgrade from 2.1](#upgrade-from-21)); open that port instead of 9093 in [the firewall](#the-firewall):

```yaml
services:
  kafka:
    environment:
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@${PATTERNSTUDIO_HOST_1:?}:19093,2@${PATTERNSTUDIO_HOST_2:?}:19093,3@${PATTERNSTUDIO_HOST_3:?}:19093
      KAFKA_LISTENERS: CLIENTS://:9094,CONTROLLER://:19093
    ports: !override
      - "${PATTERNSTUDIO_BIND_ADDRESS:?}:9094:9094"
      - "${PATTERNSTUDIO_BIND_ADDRESS:?}:19093:19093"
```

This was done on the boards of the lab, where 9093 was taken, for the install of 2.1 and the upgrade to 3.0.

**The API serves HTTPS** with a certificate of its own (`api.crt`, `api.key`), TLS 1.2 at least, on
`PATTERNSTUDIO_BIND_ADDRESS`, or on `PATTERNSTUDIO_API_BIND_ADDRESS` if you set that (`127.0.0.1` keeps it to this machine). Clients
trust the CA of that certificate and use an address that it names. Inside its container the API listens on `0.0.0.0`, where `serve`
refuses plain HTTP: every command that starts it, such as the import below, gives `--tls-cert` and `--tls-key`
([HTTPS](api.md#https)).

**The API never holds the key of a broker.** Its certificate comes from a CA of its own, the API CA, which no Kafka client trusts; the
brokers' `node.key` and the CA key of the brokers are mounted into Kafka only. So whoever gets code to run in the API, the part that
faces your clients, cannot pretend to be a broker. The same CA can sign the certificates of the [metrics of the
workers](runtime.md#metrics). A certificate of a public CA or of ACME (Let's Encrypt, for instance) works as well: put it, with its
chain, in `api.crt` and its key in `api.key`.

## The firewall

Two different rules are needed on each machine, because a connection takes another way inside Linux depending on where it comes from.

**1. Connections from other machines** go past the rules of `ufw` and of the `INPUT` chain, as with every port that Docker publishes. So `ufw` does
not protect these ports. Use the `DOCKER-USER` chain, with your network card, your network and your three machines:

```bash
sudo iptables -I DOCKER-USER -i eth0 -p tcp --dport 9094 ! -s 192.168.1.0/24 -j DROP
sudo iptables -I DOCKER-USER -i eth0 -p tcp --dport 9093 -j DROP
for machine in 192.168.1.11 192.168.1.12 192.168.1.13; do   # each -I goes before the rules above it
  sudo iptables -I DOCKER-USER -i eth0 -p tcp --dport 9093 -s $machine -j RETURN
done
sudo iptables -I DOCKER-USER -i eth0 -p tcp --dport 8000 ! -s 192.168.1.0/24 -j DROP   # the API: your clients' network
```

**2. Connections from the containers to their own machine** do go through `INPUT`. Kafka, the workers and the API call the broker of their own machine by
its address, like the other two. If `ufw` is on, or the `INPUT` chain drops what it does not know, allow it. The Docker network of `docker-compose.ha.yml` has the name
`patternstudio` for this:

```bash
sudo ufw allow in on patternstudio to any port 9093,9094 proto tcp
# without ufw:
sudo iptables -I INPUT -i patternstudio -p tcp -m multiport --dports 9093,9094 -j ACCEPT
```

**Keep the rules.** `ufw` keeps its own rules, but everything made with `iptables` above is gone after a restart of the machine.

- **With `ufw`,** put the rules of number 1 in its file instead. Then they are there before Docker starts:

  ```bash
  sudo tee -a /etc/ufw/after.rules <<'RULES'
  *filter
  :DOCKER-USER - [0:0]
  -A DOCKER-USER -i eth0 -p tcp --dport 9094 ! -s 192.168.1.0/24 -j DROP
  -A DOCKER-USER -i eth0 -p tcp --dport 9093 -s 192.168.1.11 -j RETURN
  -A DOCKER-USER -i eth0 -p tcp --dport 9093 -s 192.168.1.12 -j RETURN
  -A DOCKER-USER -i eth0 -p tcp --dport 9093 -s 192.168.1.13 -j RETURN
  -A DOCKER-USER -i eth0 -p tcp --dport 9093 -j DROP
  COMMIT
  RULES
  sudo ufw reload
  ```

  Each start or reload of `ufw` replaces the whole `DOCKER-USER` chain with these lines, so add other rules for that chain here too. Do **not** install
  `iptables-persistent`: on Debian 12 and Ubuntu 24.04 that removes `ufw`.
- **Without `ufw`,** install `iptables-persistent` and run `sudo netfilter-persistent save` after you have made the rules.

## The address after a power cut

Docker publishes the ports of Kafka on the address of the machine. If the machine does not have that address yet when Docker starts, for example because the
router or the switch starts more slowly, the container fails with `cannot assign requested address`, and Docker does not try again. Allow
an address that comes later, on **every** machine:

```bash
echo net.ipv4.ip_nonlocal_bind=1 | sudo tee /etc/sysctl.d/60-patternstudio.conf
sudo sysctl --system
```

## Clocks

The time of an event is the moment at which a broker stored it ([The time setting](runtime.md#the-time-setting-of-the-events-topic)). A broker with a wrong clock gives wrong
windows and false absences. So Kafka does not start here while the kernel says that the clock is not synchronised; it logs why, and starts by itself as soon as it is.

Check each machine: `timedatectl` must say `System clock synchronized: yes`.

**Machines that forget the time without power**, such as a Raspberry Pi 5 without its battery, start with an old time and correct it
seconds or minutes later. Let Docker wait for that too, so that no container sees the jump:

```bash
sudo mkdir -p /etc/systemd/system/docker.service.d
sudo cp deploy/ha/wait-for-time.conf /etc/systemd/system/docker.service.d/
sudo systemctl daemon-reload
sudo systemctl enable systemd-time-wait-sync.service   # with systemd-timesyncd; with chrony: chrony-wait.service
```

**If the network has no internet**, or could lose it together with the power, run an NTP server inside it, for example on your router, and point the three
machines to it. Without any time source Kafka waits for ever, and with `wait-for-time.conf` and `systemd-time-wait-sync` Docker does too. To start anyway, do both, but only
after you have compared the clocks yourself:

```bash
sudo systemctl disable --now systemd-time-wait-sync.service   # only with wait-for-time.conf: now Docker starts
echo PATTERNSTUDIO_CLOCK_CHECK=warn >> /etc/patternstudio/node.env
ha up -d                                                      # `ha` is the alias of "First start"
```

Undo both when there is a time source again. `chrony-wait` gives up by itself after some minutes, so with chrony only the second part is needed.

The clock is checked only when Kafka starts. If it goes wrong later, nothing here notices: watch it with the monitoring of your machines.

## Certificates and passwords

All connections to Kafka use TLS and a password, those between the brokers too. There are five users:

| User | Who uses it | What it may do |
|---|---|---|
| `broker` | the brokers, and you for administration | everything |
| `worker` | the workers of the three machines | what the [permissions](#kafka-that-you-have-already) below say |
| `worker-extra` | the workers of [other machines](#adding-workers) | the same as `worker` |
| `api` | the APIs | the same |
| `producer` | your programs that write events to Kafka | write events, nothing else |

Do this **on your own computer**, not on the three machines. It needs bash and openssl. Take the addresses by which the machines
reach each other, in the same order everywhere:

```bash
deploy/ha/make-certs.sh ca pki
deploy/ha/make-certs.sh node pki node1 192.168.1.11
deploy/ha/make-certs.sh node pki node2 192.168.1.12
deploy/ha/make-certs.sh node pki node3 192.168.1.13
deploy/ha/make-certs.sh api-ca api-pki
deploy/ha/make-certs.sh api api-pki node1 192.168.1.11
deploy/ha/make-certs.sh api api-pki node2 192.168.1.12
deploy/ha/make-certs.sh api api-pki node3 192.168.1.13
deploy/ha/new-cluster.sh env 192.168.1.11,192.168.1.12,192.168.1.13
```

`pki` is the CA of the brokers: its certificates (`node.crt`) serve Kafka, between the brokers and to every client. `api-pki` is the CA of
the HTTP endpoints: its certificates (`api.crt`) can serve only HTTPS (extended key usage `serverAuth`), for the API and the metrics of the
workers. Your clients of the API trust `api-pki/api-ca.pem`; Kafka clients trust `pki/ca.pem`. With a certificate of a public CA or of
ACME for the API, skip the `api` lines and use that one as `api.crt` and `api.key` below.

- **Names for a load balancer.** nginx checks the name in the certificate of each API, and it does not accept an IP address for that;
  the examples in [Load balancers](#load-balancers) use a name for HAProxy too. If you will use one, give each API a name that resolves
  to its machine as well: `deploy/ha/make-certs.sh api api-pki node1 192.168.1.11 node1.example.org`.
- A certificate is valid only for the addresses that it names, for 825 days; the CA for ten years. [Renewing the certificates](#renewing-the-certificates) says
  how to replace them without stopping. If clients reach a machine by several, give all of them, with commas:
  `192.168.1.11,node1.example.org`.
- **`pki/ca.key` and `api-pki/api-ca.key` stay here**, or better on a medium that you lock away, with a copy. Whoever has `ca.key` can
  pretend to be any broker, and whoever has `api-ca.key` any API. You need them again to renew a certificate or to replace a machine.
- `env/` holds the passwords, the token of the API, the cluster id, `metrics.token`, the token that the metrics of the workers ask
  for, `api-secret.key`, the key that encrypts the secrets of the webhooks ([Secret key](#secret-key)), and the key pair of the
  rules: `rules-signing.key`, with which the APIs sign every rule, and `rules-signing.pub`, with which the workers check them
  ([Signed rules](#signed-rules)). Keep a copy of it in a safe place too. The scripts never overwrite a file.
- `new-cluster.sh` without arguments prints new values instead, if you prefer to write the env files yourself.
  [`deploy/ha/node.env.example`](../deploy/ha/node.env.example) explains every variable.

Look at the env files now. These values must be the same on the three machines, and **cannot be changed after the first start**:

- `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` (default `sensor_id`): the fields that make the key of an event. Every rule needs them in its `partition_by`.
- `PATTERNSTUDIO_EVENT_PARTITIONS` (default 6): at most so many workers have something to do, on all machines together.

Then copy to **each machine its own files**, here for the first one:

```bash
mkdir -p copy1/api && cp -r pki/node1 copy1/node && cp api-pki/node1/* copy1/api/ && cp env/node1.env env/metrics.token env/api-secret.key copy1/
cp env/rules-signing.key env/rules-signing.pub copy1/
scp -r copy1 USER@192.168.1.11: && rm -r copy1
```

and on that machine:

```bash
sudo install -d -m 755 /etc/patternstudio
sudo install -d -m 755 /etc/patternstudio/certs
sudo install -m 644 copy1/node/node.crt copy1/node/ca.pem copy1/api/api.crt copy1/rules-signing.pub /etc/patternstudio/certs/
sudo install -m 600 -o 10001 copy1/node/node.key copy1/api/api.key copy1/metrics.token copy1/api-secret.key /etc/patternstudio/certs/
sudo install -m 600 -o 10001 copy1/rules-signing.key /etc/patternstudio/certs/
sudo install -m 600 -o "$USER" copy1/node1.env /etc/patternstudio/node.env
sudo install -m 644 copy1/api/api-ca.pem /etc/patternstudio/       # for curl on this machine; no container uses it
rm -r copy1
```

The containers run as user 10001, so that user must own `node.key`, `api.key`, `metrics.token`, `api-secret.key` and `rules-signing.key`.
A key that it cannot read is the most common mistake: Kafka or the API then ends with a message that names the file and the user.
Each service mounts only its own files, one by one: Kafka `node.key`, `node.crt` and `ca.pem`, so it never sees the keys of the
API; the API `ca.pem`, `api.crt`, `api.key`, `api-secret.key` and `rules-signing.key`, and the workers `ca.pem`, `node.crt` (for its days left),
`metrics.token` and `rules-signing.pub`. No worker holds the private key of the rules.

To put the data of Kafka on a disk of your choice, make a directory there and name it in `/etc/patternstudio/node.env`. Without that, it is in a volume of Docker.

```bash
sudo install -d -m 750 -o 10001 /srv/patternstudio/kafka
echo PATTERNSTUDIO_KAFKA_DATA=/srv/patternstudio/kafka >> /etc/patternstudio/node.env
```

Whoever may use Docker on a machine can read the passwords (`docker inspect`). Being allowed to use Docker is as good as being root anyway.

### From 2.1: the certificates of the APIs

In 2.1 the API served `node.crt` with the key of the broker. 3.0 needs `api.crt`, `api.key`, `metrics.token`, `api-secret.key` and the
key pair of the rules in `/etc/patternstudio/certs` before its Compose file starts, and the API and the workers do not start without them. Make them in step 1
(prepare) of the upgrade, while 2.1 still runs:

1. On your own computer, with the addresses that the API certificates had (those of the machines): `deploy/ha/make-certs.sh api-ca api-pki`,
   then `deploy/ha/make-certs.sh api api-pki node1 192.168.1.11` and so on, `openssl rand -hex 24 > metrics.token` and
   `openssl rand 32 > api-secret.key` (one key for the three machines), and the key pair of the rules as in [Signed rules](#signed-rules).
   Or take a certificate of a public CA or of ACME for each API.
2. Give every client of the APIs, and your load balancers, a trust file with both CAs, the old `pki/ca.pem` and the new
   `api-pki/api-ca.pem` (`cat` them into one file), and restart those that read it only at their start. A client that trusts only
   `ca.pem` refuses an API of 3.0: `certificate verify failed`.
3. Install the files on each machine as above (`api.crt` and `rules-signing.pub` with mode 644, `api.key`, `metrics.token`,
   `api-secret.key` and `rules-signing.key` of user 10001 with mode 600). 2.1 does not read them.
4. Upgrade the workers, then the APIs, as [Upgrade from 2.1](#upgrade-from-21) says. Once all APIs serve
   `api.crt`, remove `pki/ca.pem` from the trust files of the clients of the API; Kafka clients keep it.

Prometheus then sends the token to the workers ([Metrics](runtime.md#metrics)).

## First start

The order matters. In the directory of the repository, on every machine:

```bash
alias ha='docker compose --env-file /etc/patternstudio/node.env -f docker-compose.ha.yml'
```

**1. Kafka, on the three machines.** One alone does nothing: the cluster needs two.

```bash
ha up -d kafka
ha ps            # after a minute: healthy
```

**2. Topics and permissions, on one machine.**

```bash
ha --profile init run --rm init
```

It waits for the three brokers, and ends with `done: the topics are on every broker`. You can repeat it: it changes nothing that exists.

**3. Workers and API, on the three machines**, after step 2 has ended. A worker that joins its group while the
brokers still hear of a new topic can be left without partitions.

```bash
ha up -d --build
ha ps            # kafka, worker and api healthy
```

**4. Try it.** On the first machine, make a rule and send an event:

```bash
token=$(sed -n 's/^PATTERNSTUDIO_API_TOKENS=//p' /etc/patternstudio/node.env)
api=https://$(sed -n 's/^PATTERNSTUDIO_HOST=//p' /etc/patternstudio/node.env):8000/v2
alias curl='curl --cacert /etc/patternstudio/api-ca.pem'
curl -X POST $api/rules -H "Authorization: Bearer $token" -H "Content-Type: application/json" \
  -d '{"ir_version": 3, "id": "first-test", "name": "First test", "partition_by": ["sensor_id"], "pattern": {"kind": "event", "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'
sleep 5
curl -X POST $api/events -H "Authorization: Bearer $token" -H "Content-Type: application/json" \
  -d '{"events": [{"sensor_id": "a", "temp": 95}]}'
```

On **another** machine, with the first three lines again:

```bash
curl "$api/alerts?rule_id=first-test" -H "Authorization: Bearer $token"
curl -X DELETE $api/rules/first-test -H "Authorization: Bearer $token"
```

The list must hold one alert. Before you rely on the cluster, switch off one machine and try again.

The token that `new-cluster.sh` writes has no name and no scopes, so it may do everything (`admin`) and the
API logs a warning at start. For daily use give each client a token with only what it needs, the same on the
three machines, and restart the APIs one at a time:

```bash
PATTERNSTUDIO_API_TOKENS=console:read+write:<secret>,sensors:ingest:<secret>,prometheus:metrics:<secret>
```

The header then carries only the part after the second `:`, so the `sed` line above no longer gives a
token. [Authentication](api.md#authentication) lists the scopes.

After a restart of a machine Docker starts the containers by itself, in any order. The order above matters only while the topics are new.

## Rules from a database of 2.0

The API of 2.0 kept rules, their versions and streams in a SQLite file (`--db`). The three APIs keep them in the topic
`patternstudio.config`. To bring them over, after step 2 of the [first start](#first-start) and before step 3, or with the APIs
stopped (`ha stop api` on the three machines):

1. Stop the API of 2.0, so that the file does not change any more, and keep a copy of it. Its workers may go on.
2. Put the file into a directory of its own on one machine, for instance `/srv/patternstudio/import/rules.db`, which user 10001
   can read. The file is only read.
3. On that machine, start one API that imports it:

   ```bash
   ha run --rm --no-deps -v /srv/patternstudio/import:/import:ro api serve --host=0.0.0.0 --port=8000 \
     --tls-cert=/certs/api.crt --tls-key=/certs/api.key \
     --bootstrap=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094 \
     --config-topic=patternstudio.config --shared-events-topic=patternstudio.events=default \
     --rules-topic=patternstudio.rules --alerts-topic=patternstudio.alerts --import-db=/import/rules.db
   ```

   with the options of the `api` service in `docker-compose.ha.yml`, and the three addresses of your env file. When the log
   says `rules.db was imported into config topic 'patternstudio.config' (content sha256:...): ...`, end it with Ctrl+C.
4. Start the APIs as usual: `ha up -d api` on the three machines. Start no other API before step 3 is complete: an API that
   finds an import that has begun waits for its end, but one that is the first to write into the config topic leaves no room
   for the import.

What comes over: every rule with all versions that the file kept, their numbers, times and notes; rules that are switched off;
streams; and deleted rules that the workers may still hold, which get a tombstone in the rules topic. A rule that did not change
is written to the workers with the same content, so they keep its open sequences and windows. Webhooks were only in the memory
of 2.0: register them again.

- **A rule that this release refuses** (it was stored by an older one with fewer checks) is imported as it is. The log names it,
  and the API lists it as `invalid`, as 2.0 did. A rule with a regular expression that RE2 refuses (a backreference or a
  lookaround, see [Regular expressions](api.md#regular-expressions)) is one of them: `regex_unsupported`.
- **Rules that the workers run, and the file does not have.** Before anything is written, the file is compared with the rules
  topic. If it holds rules that are live there, and that the file neither holds nor has deleted, the import is refused, and the
  log names up to 10 of them: the import would take them away from the workers. The same goes for a file without any rule. Is
  it the right file, or an old copy? With the right file, start again. If those rules are to go, add
  `--import-allow-removals`: they get a tombstone in the rules topic, and the log names them.
- **A rule too large for one record** of the topics (`max.message.bytes`, 1 MB by default) stops the import before anything is
  written; the log names the rule.
- **Once only.** When the import is complete, `patternstudio.config` holds a mark with the content hash of the file
  (`sha256:` and 16 hex digits, the same for every copy of the file) and an id of the import. An API that is started with
  `--import-db` again imports nothing and logs `was already imported (content sha256:...)`, also when the file is not there
  any more. Leave the option out afterwards.
- **Cut short.** A large file is imported in several transactions. If the API stops in between, start it again with the same
  command and the same file: it imports everything again from the beginning and gives the same result. Until then the other
  APIs answer `GET /v2/ready` with 503, compare and repair nothing, and change nothing, also when they were started during the
  import.
- **Another file after an import that was cut short** is refused, and the log names the content hashes of both: the rules of
  the two would be mixed. Import the first file again, or start over with a new config topic: a new name for
  `--config-topic` on every API, and the import into it.
- **Only into an empty topic.** If `patternstudio.config` holds rules or streams already, the import is refused.
- **More versions than `PATTERNSTUDIO_API_MAX_RULE_VERSIONS`.** Every version of the file comes over. A rule with more versions
  than the limit keeps them as they are, until its next change trims them.
- **The file must not change during the import.** It is read once, at the start, and a change made after that does not come
  over. If its `-wal` file holds changes, the log asks whether the API of 2.0 still runs: stop it and import again. In a
  directory that SQLite cannot write (a `:ro` volume), such a file is refused.
- **Going back** to 2.0 means starting its API with the file, which the import did not change. Changes made since are not in it;
  for those, export first (below).

**Export.** `export-db` writes the config topic into a new SQLite file, which the API of 2.0 opens with `--db`. It is a backup,
and the way back from three APIs to one. It never writes over a file. Webhooks are not in it:

```bash
ha run --rm --no-deps -v /srv/patternstudio/backup:/backup api export-db \
  --bootstrap=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094 \
  --config-topic=patternstudio.config /backup/rules-$(date +%F).db
```

User 10001 must be able to write `/srv/patternstudio/backup`.

## Upgrade from 2.0

Workers and API of 2.0 change to 2.1 on the Kafka cluster that they use, without a stop and without losing what is open. Topics,
rules and snapshots of 2.0 stay valid. There are six steps, in this order, and each one can wait for days before the next. To go from
the one broker of `docker-compose.runtime.yml` to the three machines of this guide is something else: a move to a new cluster, below.

**What was tested.** `tests/integration/test_upgrade_from_2_0.py` (in CI, job `upgrade`, every night and at each push of the branch of 3.0) starts the stack of 2.0.0, its own
`docker-compose.runtime.yml` with images built from the tags `v2.0.0` and `v2.1.0` by `scripts/upgrade_images.sh` (neither was
published to a registry), makes 20 rules through the API of 2.0, some with several versions, three switched off and one more deleted, two streams
and a webhook, and lets 20 events a second flow into Kafka the whole time. After each step it compares the alerts with a replay of the
events topic: none missing, none false. Sequences, windows and absences that were open before a step end after it with their alert. In
step 2, workers of 2.0 and 2.1 give partitions to each other in both directions for 5 minutes (an hour in the lab, not run yet),
everything goes back to 2.0 once, and forward again. It ran on one computer (amd64) with one broker; arm64 is still to be run. The
commands of steps 1 to 6 below are those of the test, for that stack: the directory of 2.0 with its running stack, and a copy of 2.1
beside it. Not run by the test: the setup lines just below (the test knows its network and volume, and builds its own images), the
other way of step 2 with the Compose file of 2.1, and permissions (the Compose files have none).

```bash
cd patternstudio-2.0                          # the directory from which the stack of 2.0 runs
old() { docker compose -f docker-compose.runtime.yml "$@"; }
net=$(old ps -q kafka | xargs docker inspect -f '{{range $n, $_ := .NetworkSettings.Networks}}{{$n}}{{end}}')
data=${net%_default}_api-data                 # the volume with the SQLite file of the API
kt() { tool=$1; shift; old exec -T kafka /opt/kafka/bin/$tool --bootstrap-server localhost:9092 "$@"; }
(cd ../patternstudio-2.1 && git checkout v2.1.0 && docker build -t patternstudio-runtime:2.1 -f Dockerfile.runtime . \
  && docker build -t patternstudio-api:2.1 -f Dockerfile.api .)
```

With another Kafka, use its address in place of `kafka:9092`, its tools in place of `kt`, and the options of
[Connecting with TLS and SASL](runtime.md#connecting-with-tls-and-sasl); the steps are the same.

**1. A copy of the SQLite file, and the new permissions.**

```bash
old exec -T api python -c "import sqlite3; sqlite3.connect('/data/rules.db').backup(sqlite3.connect('/data/rules-2.0.db'))"
old cp api:/data/rules-2.0.db ./rules-2.0.db
```

The Compose files of 2.0 have no permissions in Kafka. If your Kafka has them, give the users of 2.1 what the table in
[Kafka that you have already](#kafka-that-you-have-already) lists **before the step that needs it**. New for the workers: `Write` on the
events topic, for the time markers. A worker of 2.1 that cannot write one when the topic has append times ends with code 1, so grant it
before step 2. New for the API (step 4): the topics `patternstudio.config` and `patternstudio.webhooks` with Read, Write and
DescribeConfigs, Read on the groups with the prefix `patternstudio-api-` (the webhooks use `patternstudio-api-webhooks`), Describe on
those with the prefix `patternstudio-config-`, and Write on the transactional id `patternstudio.config-writer`.

**2. The workers, one by one.** Every worker of 2.0, also those on other machines (`docker-compose.worker.yml` of 2.0). Stop one and start one
of 2.1 with the options and the container settings of the Compose file of 2.0:

```bash
old stop worker-1
docker run -d --name worker21-1 --network $net --restart unless-stopped --read-only --tmpfs /tmp \
  --cap-drop ALL --security-opt no-new-privileges:true --memory 512m --log-opt max-size=10m --log-opt max-file=3 \
  patternstudio-runtime:2.1 worker --bootstrap=kafka:9092 --events=patternstudio.events=default \
  --state-topic=patternstudio.state --group=patternstudio-worker --dead-letter-topic=patternstudio.dead-letter \
  --state-ttl-ms=86400000 --metrics-port=9100 --metrics-host=0.0.0.0 --consumer-config=session.timeout.ms=10000
kt kafka-consumer-groups.sh --describe --group patternstudio-worker --members    # it has partitions
```

then the same for `worker-2` as `worker21-2`. Workers of 2.0 and 2.1 can run together for as long as you want: the snapshots are
compatible in both directions, so a partition that moves keeps its open sequences and windows. Going back is free until step 3:
`docker rm -f worker21-1 && old start worker-1`. A worker of 2.1 warns that the events topic has `CreateTime`; that is right until
step 3.

**With the Compose file of 2.1 (not run by the test).** In place of the `docker run` commands, Compose can replace the workers. It must
be the project of 2.0, so that the new workers are in its network and take over its ports 9101 and 9102: name it with `-p`, from the
directory of 2.0.

```bash
docker compose -p ${net%_default} -f ../patternstudio-2.1/docker-compose.runtime.yml up -d --build --no-deps worker-1 worker-2
```

Compose stops each worker of 2.0 and starts the one of 2.1 in its place, both at once: 2.0 and 2.1 do not run together, and the open
runs go over in the snapshots. `--build` gives the images of 2.1 the tag `patternstudio-runtime:dev` of the images of 2.0, so going
back then needs the images of 2.0 built again from 2.0. The workers of 2.1 get `--shared-events` at once, which is step 6 for them.
Then **every worker, also on the other machines, must be 2.1 before any API of 2.1 starts**. Nothing detects a wrong order: a worker
without `--shared-events` accepts a rule that joins streams it is not given, and can alert falsely after a partition moves.

**3. Broker time, when every worker is 2.1, runs and has caught up.** Look at the lag first; then the setting:

```bash
kt kafka-consumer-groups.sh --describe --group patternstudio-worker    # LAG close to 0 on every partition
kt kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.events \
  --add-config message.timestamp.type=LogAppendTime
```

Each partition changes over with its next record; the metric `partitions_broker_time` of the workers then equals `partitions_owned`.
From now on the time of an event is the moment at which Kafka stored it ([The time setting of the events topic](runtime.md#the-time-setting-of-the-events-topic)).
**There is no way back to 2.0 from here without losing the open runs:** 2.0 does not read the snapshots that are saved from now on. A
worker of 2.0 that takes such a partition logs `... for partition ...: restarting from the committed offset, open runs are lost`, and
its open sequences and windows of that partition are gone (tested).

Why caught up: at the switch, and only then, a partition with a backlog does not give quite the alerts of a live read
(design 4.1):

- A sequence that was open when the worker stopped or stood still keeps the promise of 2.0 that the downtime does not count. For its
  rule and key the backlog counts at one instant until the log gets there, or until no run is open, and with a cooldown until the log
  gets there. So "no heartbeat for 30 s" does not alert about a gap inside the backlog for the devices that it watched, events further
  apart than the limit can still complete a sequence, and an `any_of` or `all_of`, which is one state with a window in it, can alert
  falsely on the backlog.
- Records with `CreateTime` have no usable time; those that were read late count when they were read, and records with append times
  behind them count no earlier, for the same rule and key.
- What the clock of a worker did while it got no records stays: an absence that it fired, a window that it dropped.

Windows and cooldowns that are open at the switch count by the append times of the backlog. With workers that run and have caught up
none of the above has a backlog to act on.

- **A topic that had `LogAppendTime` already under 2.0.** Nothing to change at this step: each partition goes into broker time with
  the first record that a worker of 2.1 reads, during step 2. Then step 2 is the one without a way back, and the workers must have caught
  up when each one is replaced. Workers of 2.1 also write time markers into such a topic (records without a value, one when each starts
  and when an absence is due): workers of 2.0 in the same group put them into the dead-letter topic, which is harmless. Programs of
  your own that read the topic must ignore them.
- **A compacted events topic with append times** is refused: markers have no key. Workers of 2.1 end with code 1 and say so.

**4. The config and webhooks topics; the API of 2.0 stops; one API of 2.1 imports its file.**

```bash
kt kafka-topics.sh --create --topic patternstudio.config --partitions 1 --replication-factor 1 --config cleanup.policy=compact
kt kafka-topics.sh --create --topic patternstudio.webhooks --partitions 12 --replication-factor 1 --config cleanup.policy=compact
old stop api
docker run -d --name api21-1 --network $net --restart unless-stopped -p 127.0.0.1:8001:8000 -v $data:/import:ro \
  --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true --memory 1g \
  --log-opt max-size=10m --log-opt max-file=3 -e PATTERNSTUDIO_API_TOKENS -e PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id \
  patternstudio-api:2.1 serve \
  --host=0.0.0.0 --port=8000 --bootstrap=kafka:9092 --config-topic=patternstudio.config \
  --events-topic=patternstudio.events=default --rules-topic=patternstudio.rules --alerts-topic=patternstudio.alerts \
  --webhooks-topic=patternstudio.webhooks --import-db=/import/rules.db
docker logs api21-1 2>&1 | grep 'was imported into'
curl -s http://127.0.0.1:8001/v2/ready                                    # {"ready":true}
```

With three brokers give both topics three replicas and `min.insync.replicas=2`. `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` must be the one of
2.0. Ingestion through the API stops from `old stop api` until the new one is ready (4 s in the test); producers that write to Kafka
directly do not notice. [Rules from a database of 2.0](#rules-from-a-database-of-20) says what the import does when it cannot go on.

What the import brings over: every rule with all versions that the file kept, their numbers, times and notes; which ones are switched
off; the streams; and the deleted rules that the workers may still hold, which get a tombstone. Rules that did not change are written
with the same content, so the workers keep their open runs. If the rules topic holds live rules that the file neither has nor deleted,
the import is refused and names them; `--import-allow-removals` takes them away. What it does not bring: **webhooks**, which 2.0 kept
in its memory only (the file has no table for them; the test registers its webhook again), the alert buffer of the API of 2.0 (the
alerts are in the alerts topic), and tokens and settings, which come from the environment as before. Register the webhooks again now.
Leave `--import-db` out of later starts: it would only log that the topic `was already imported`.

**5. The other instances, then the clients.** The same command without `-v` and `--import-db`, with another name and port for each.
Then change the clients, or put the load balancer in front of them ([Load balancers](#load-balancers)). The webhooks that you registered
are on every instance.

- **The alerts topic has at most 48 partitions** (3 in the Compose files): the cursor of an alert holds a position for each partition,
  and with more it can get longer than the 1000 characters that are accepted ([api.md](api.md)).
- **The webhooks topic needs its permissions** (step 1). Without Read on it or on the group `patternstudio-api-webhooks` no webhook is
  delivered; without Write their progress is not stored, and alerts are sent again after each change of instance
  ([Permissions](runtime.md#permissions)).
- **Workers of 2.0 next to the replicated API** work, but are not the order above (workers of a forgotten machine, say). The API writes
  its changes in transactions. While one is open, the end of the rules topic is ahead of what a worker of 2.0 can read; if that lasts
  2 s, its rule reader takes it for missing changes, connects again and logs `rule changes are late ... connecting again`, which costs
  only that line. In the test a worker of 2.0 beside the three APIs, with a change of a rule every second, gave the right alerts and
  did not connect again once, in four runs of 35 to 39 changes. It also takes the time markers for bad events (`value is not JSON`),
  as above.

**6. If wanted: one events topic for several streams.** First the workers, one by one, with `--shared-events=patternstudio.events=default`
in place of `--events=patternstudio.events=default`; then the APIs, one by one, with `--shared-events-topic=patternstudio.events=default`
in place of `--events-topic=...`. The first API logs `events topic 'patternstudio.events' is now a shared one`, and **from then on no
instance starts without the option**: it ends with `config topic ... belongs to instances with other settings`. Send events of other
streams, and make rules that join streams, only when every instance has it: one without it refuses both. A rule such as an `any_of` over
the default stream and another one works with `--events`, but with a shared topic it is refused and marked failed. Add `--stream-field`
to the workers only after that too, when they have read everything that was stored before: events of an instance without the option
have no header, and the field would decide their stream. The same holds for the one API with a database (`docker-compose.runtime.yml`
of 2.1).

**From one broker to three** is a move to a new cluster: [From one broker to three](#from-one-broker-to-three).

## Upgrade from 2.1

Three machines of 2.1 change to 3.0 on the Kafka cluster that they use, with events arriving the whole time. Topics, rules and
their versions, snapshots and webhooks of 2.1 stay; a sequence or window that is open at a step goes on after it. There are seven
steps, 0 to 6, in this order, and each one can wait for days before the next. Unlike the upgrade from 2.0, **no tier runs two
versions at once**: every worker of 2.1 stops before the first worker of 3.0 starts, and every API of 2.1 stops before the first
API of 3.0 starts. A worker of 3.0 refuses a group that still has a member of 2.1, and an API of 3.0 does not move the config
topic while an API or a worker of 2.1 is in its group; both end with code 1 and name the members (2.1 shows the client id
`rdkafka`). For one machine, see [One server](api.md#one-server) and the stack of one broker ([From 2.1](runtime.md#docker-compose)).

**What was tested.** `tests/integration/test_upgrade_from_2_1.py` (in CI, job `upgrade`, every night and at each push of the branch of 3.0) starts three nodes of the
`docker-compose.ha.yml` of 2.1.0 on one computer (amd64), with its scripts, TLS, passwords and permissions and images built from
the tag `v2.1.0` by `scripts/upgrade_images.sh` (2.1.0 was not published to a registry), two workers on node 1 and one on each other
node. Through the API of 2.1 it makes rules of every kind (filters, sequences, a join of two streams of the shared events topic, an
absence, sliding, tumbling and session windows, `any_of` and `all_of`), one with three versions, two switched off, one deleted, two
streams and two webhooks with a secret header, and a producer writes 10 events a second into Kafka from then to the end. After each
step it compares the alerts topic with a replay of the events topic: none missing, none false, none different. Copies of an alert can be
in the topic; `GET /v2/alerts` of the APIs and the receiver of the webhooks get each alert once. Windows of 2.1 give the alerts of 2.1,
before and after the upgrade. Sequences and windows that are open across each step end after it with their alert; after step 3 it
goes back to 2.1 once, where they are lost, as said below, and forward again. The commands below are those of the test, which
names the copy of the config topic `config.tsv`. What differs:
one computer and one network of Docker, so the firewall, published ports and clocks are not under test; no machine without a broker
runs 2.1 (the test starts one of 3.0 in step 6); and the steps follow each other within minutes. arm64 is still to be run.

Keep the directory of 2.1 and put the one of 3.0 beside it, with the same env files and certificates. Both Compose files have the project
name `patternstudio-ha`, so each command below acts on the same containers:

```bash
alias ha21='docker compose --env-file /etc/patternstudio/node.env -f ~/patternstudio-2.1/docker-compose.ha.yml'
alias ha='docker compose --env-file /etc/patternstudio/node.env -f ~/patternstudio-3.0/docker-compose.ha.yml'
```

**0. Check; nothing changes.** First, two new passwords for the new users `worker-extra` and `router`, the same on the three machines:
the Compose file of 3.0 refuses an env file without them (`required variable PATTERNSTUDIO_WORKER_EXTRA_PASSWORD is missing`). 2.1
does not read them. Then a copy of the rules and of the config topic, where the webhooks are, and `upgrade-check` of 3.0 on both:

```bash
echo PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=<openssl rand -hex 24> | sudo tee -a /etc/patternstudio/node.env    # both: the same on the three machines
echo PATTERNSTUDIO_ROUTER_PASSWORD=<openssl rand -hex 24> | sudo tee -a /etc/patternstudio/node.env
set -a; . /etc/patternstudio/node.env; set +a    # the addresses and the token of the lines below
sudo install -d -m 750 -o 10001 /srv/patternstudio/backup
ha21 run --rm --no-deps -v /srv/patternstudio/backup:/backup api export-db \
  --bootstrap=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094 \
  --config-topic=patternstudio.config /backup/rules-2.1.db
sudo install -m 600 -o 10001 /dev/null /srv/patternstudio/backup/config-2.1.tsv    # only the API user may read it
ha --profile init run --rm -T init kafka-console-consumer.sh --topic patternstudio.config --from-beginning \
  --isolation-level read_committed --property print.key=true --property key.separator=$'\t' --timeout-ms 20000 \
  | sudo tee /srv/patternstudio/backup/config-2.1.tsv > /dev/null
ha build api                                     # patternstudio-api:dev is now the image of 3.0
docker run --rm -v /srv/patternstudio/backup:/backup:ro -e PATTERNSTUDIO_API_TOKENS patternstudio-api:dev \
  upgrade-check /backup/rules-2.1.db
docker run --rm -v /srv/patternstudio/backup:/backup:ro -e PATTERNSTUDIO_API_TOKENS patternstudio-api:dev \
  upgrade-check /backup/config-2.1.tsv
```

The copy of the config topic holds the URLs and headers of the webhooks in plain text: only the user of the API (10001)
may read it, and step 6 removes it. `--isolation-level read_committed` matters: without it the console shows the records of transactions that the APIs aborted too,
as if they were valid. `patternstudio-api:dev` is the image of 3.0 (`ha build api`; the containers of 2.1 that run keep their
image). Both Compose files give their images the same tags, `patternstudio-api:dev` and `patternstudio-runtime:dev`, so
from here on `ha21` would start the images of 3.0 under the Compose file of 2.1: do not recreate a container of 2.1 with `ha21 up`
until step 3, and on the way back (below) build the images of 2.1 again first, `ha21 build worker api` on every machine. Forward
again, the `--build` of steps 2 and 3 makes them those of 3.0. And `PATTERNSTUDIO_API_TOKENS` is that of your env file, which `set -a` exports. Only the records of the config topic hold the webhooks; `rules-2.1.db` is
also what you go back with (below). `upgrade-check` lists what 3.0 does otherwise, with the fix of each
([Rules](api.md#rules), "Before the upgrade"), and ends with exit code 1 when it lists anything (0 when nothing, 2 when it
cannot read the file), so a script with `set -e` stops there. The test finds what a cluster of 2.1 usually has:

- `windows_every_event`: tumbling and session windows of 2.1 keep alerting at every event, as in 2.1 (they get
  `emit: "every_event"`); a window made in 3.0 alerts once, at its close.
- `numeric_comparisons`: a rule that compares a field with a number or a boolean, such as `"temp" > 80`. 3.0 never converts
  text: an event with `"temp": "95"` no longer matches. Nothing to do when the producers send numbers as JSON numbers.
- `bare_tokens`: the token of `new-cluster.sh` of 2.1 has no name and no scopes, so it gets `admin`. Replace it after the upgrade.
- `http_webhooks`: webhooks with `http://` to another machine. 3.0 delivers them only with `PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true`
  in the environment of the APIs (a Compose file of your own that extends the service `api`); better, move them to `https://`.

Fix or delete the rules that it lists as `broken` now: 3.0 keeps them, but no worker runs them.

**1. Prepare, while 2.1 runs.** The files of the APIs and of the workers of 3.0, as in [From 2.1: the certificates of the
APIs](#from-21-the-certificates-of-the-apis): `api.crt` and `api.key` of a new CA, `metrics.token`, `api-secret.key` and the key
pair of the rules. Then each broker with the Compose file of 3.0, **one machine after the other**, each only when the one before has
all its replicas back, so that Kafka knows the two new users:

```bash
ha up -d --no-deps --wait kafka
ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions    # prints nothing: next machine
```

And the new permissions of the API, by hand, on one machine. Do **not** run `init` of 3.0 yet: it also gives the routers and the
workers `Read` on the config topic, which still holds the secrets of the webhooks in plain text (step 6).

<!-- upgrade: permissions of step 1 -->
```bash
ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Describe --group patternstudio-worker
ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Read --topic patternstudio.dead-letter
ha --profile init run --rm init kafka-acls.sh --add --force --allow-principal User:api --operation Create --operation Describe --topic patternstudio.routed. --resource-pattern-type prefixed
```

**2. Every worker of 2.1 stops; the workers of 3.0 start without the public key.** On the three machines, and on every machine
without a broker (`docker-compose.worker.yml` of 2.1, `docker compose ... down`):

```bash
ha21 stop worker
```

Then, when none of them runs any more, the workers of 3.0, on each machine with as many workers as before (`--scale worker=N`).
The rules of 2.1 are not signed, and their workers do not read the config topic yet, so they start with
`/etc/patternstudio/upgrade.yml`, which gives the service `worker` the `command` of `docker-compose.ha.yml` without
`--rules-public-key` and `--routed-events` (Compose replaces the whole list):

<!-- upgrade: upgrade.yml -->
```yaml
services:
  worker:
    command:
      - worker
      - --bootstrap=${PATTERNSTUDIO_HOST_1:?}:9094,${PATTERNSTUDIO_HOST_2:?}:9094,${PATTERNSTUDIO_HOST_3:?}:9094
      - --shared-events=patternstudio.events=default
      - --state-topic=patternstudio.state
      - --group=patternstudio-worker
      - --dead-letter-topic=patternstudio.dead-letter
      - --state-ttl-ms=86400000
      - --metrics-port=9100
      - --metrics-host=0.0.0.0
      - --metrics-token-file=/certs/metrics.token
      - --consumer-config=session.timeout.ms=10000
      - --certificate=/certs/node.crt
```

```bash
ha -f /etc/patternstudio/upgrade.yml up -d --build --no-deps --scale worker=2 worker    # N = 2 on this machine
ha logs worker | grep 'rules are not verified'                                          # once for each worker
```

They read the snapshots of 2.1 and keep the open sequences and windows. The events that arrive while no worker runs wait in
Kafka; their alerts come late, not never. The workers of machines without a broker come back in step 6: their user `worker-extra`
gets its permissions there. Until then the three machines take their partitions; count the memory ([Adding workers](#adding-workers)).

**Going back from here costs the open state once.** 2.1 does not read the snapshots of 3.0: a worker of 2.1 that takes a partition
logs `... for partition ...: restarting from the committed offset, open runs are lost`, and the sequences and windows that were open
there are gone, once. To go back before step 3: `ha stop worker` on every machine, then `ha21 build worker` and
`ha21 up -d --no-deps --scale worker=N worker` (without the build, `patternstudio-runtime:dev` is still the image of 3.0).
Never start a worker of 2.1 while one of 3.0 runs: a worker of 3.0 looks at the group only at its start, so a worker of 2.1 that
joins later is not refused, and the partitions that it takes lose their open state in the same way.

**3. Every API of 2.1 stops; the APIs of 3.0 start.** `ha21 stop api` on the three machines. Ingestion through the API stops until
the first API of 3.0 is ready; producers that write to Kafka do not notice. Then, on one machine:

<!-- upgrade: step 3 -->
```bash
PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once ha up -d --build --no-deps api
until ha logs api | grep -E 'start this instance again without|cannot start'; do sleep 5; done
ha up -d --no-deps --force-recreate api
```

The first API of 3.0 moves the config topic to format 2 in one transaction ([Secret key](#secret-key), From 2.1), and writes every
rule again, signed and as `ir_version` 3: `rules topic 'patternstudio.rules' holds records that are not signed with the key ...; they
are written again, signed`. The workers find each rule equal to the one that they run, and keep its state. It does so only because
`PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once` asks for it, and only while no record of the rules topic and no route is signed
([Signed rules](#signed-rules)). The second line waits, for minutes with many rules, until the API says that it is done:
`the rules (N) and routes (M) of config topic 'patternstudio.config' are signed: start this instance again without
PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED`, or that it cannot start. Run the last line only then: it starts the same API again
without the setting, which must never stay. Then `ha up -d --build --no-deps api` on the other two machines, without the setting.
From now on an API of 2.1 does not start: `the config topic has format 2, this release knows up to 1`. The windows of 2.1 are
listed with `"emit": "every_event"`, and the webhooks with `"signed": false`.

If the second line shows `cannot start`, the API stopped before it had signed every rule (a broker that did not answer, for
instance; the line says why). Run the last line all the same, and read the log of the API that it starts: `... they are NOT
signed ...` names the rules that are still not signed. If it names every rule, nothing was signed: run the three lines again.
If it names only some, the setting no longer works (part of the rules topic is signed): write each rule that it names again
through an API, as step 3 of [A new key pair](#signed-rules) says (switch it off and on, or `PUT` it with a changed
`description`), until a start of an API names none.

The setting signs whatever the config topic holds at that moment: also a rule that someone wrote there with the Kafka password of
the APIs before or during this step, which the workers run once they have the public key. So before step 5, compare the rules
that `GET /v2/rules` lists with those of the copy of step 0 (`SELECT id FROM rules` in `rules-2.1.db`), and delete through an
API every rule that you do not know.

**Going back after step 3, once, with the open state lost.** Only with the export of step 0: changes of rules and webhooks made since
are not in it. On every machine stop the workers of 3.0 first, `ha stop worker`; wait until `patternstudio_webhook_queue_depth` of the
APIs is 0, so that the webhooks have what the workers wrote; then `ha stop api`, and `ha21 build worker api` (the images of 2.1
under their tags again: both Compose files use `patternstudio-api:dev` and `patternstudio-runtime:dev`). Then a new, empty config topic and rules topic, on one
machine (after each of the first two lines, wait until `kafka-topics.sh --list` no longer shows the topic):

<!-- upgrade: a new config topic -->
```bash
ha --profile init run --rm init kafka-topics.sh --delete --topic patternstudio.config
ha --profile init run --rm init kafka-topics.sh --delete --topic patternstudio.rules
ha21 --profile init run --rm init
```

then one API of 2.1 imports the export, as in [Rules from a database of 2.0](#rules-from-a-database-of-20) with the TLS files of
2.1, and the others start:

```bash
ha21 run --rm --no-deps -v /srv/patternstudio/backup:/import:ro api serve --host=0.0.0.0 --port=8000 \
  --tls-cert=/certs/node.crt --tls-key=/certs/node.key \
  --bootstrap=$PATTERNSTUDIO_HOST_1:9094,$PATTERNSTUDIO_HOST_2:9094,$PATTERNSTUDIO_HOST_3:9094 \
  --config-topic=patternstudio.config --shared-events-topic=patternstudio.events=default \
  --rules-topic=patternstudio.rules --alerts-topic=patternstudio.alerts --import-db=/import/rules-2.1.db
ha21 up -d --no-deps api                                   # on the three machines, after "was imported into"
ha21 up -d --no-deps --scale worker=N worker               # on the three machines
```

The `run` with `--import-db` is an API that stays in the foreground: end it with `Ctrl+C` once its log says
`was imported into`, then start the others. The import writes the rules of the export into the new rules topic; a rule
created with 3.0 is not in the export, and is gone. The rules topic is new so that step 3 can sign the rules again when you
go forward: it signs nothing while any record of the rules topic is signed, and those of 3.0 would be.

Register the webhooks again (the export has none); they get new ids and secrets. The open sequences and windows are lost once, as at
step 2 (tested: none of those open across the way back alerts). Forward again is steps 2 and 3 once more.

**4. A signing secret for each webhook.** The webhooks of 2.1 are delivered without a signature. For each one:

```bash
curl -X POST "$api/webhooks/$id/secret" -H "Authorization: Bearer $token"    # {"secret": "...", ...}: give it to the receiver
```

From then on every delivery carries `PatternStudio-Signature` ([Alerts](api.md#alerts)). The metric
`patternstudio_webhooks_unsigned` of the APIs counts those that are left; it must be 0.

**5. The workers with the public key**, on each machine after the other: add the line

<!-- upgrade: the line of step 5 -->
```yaml
      - --rules-public-key=/certs/rules-signing.pub
```

at the end of the `command` of `upgrade.yml`, then `ha -f /etc/patternstudio/upgrade.yml up -d --no-deps --scale worker=N worker`.
`ha logs worker` says `rules are verified with the public key ...`. Each worker counts the unsigned records of 2.1 still in the rules
topic once, at its start ([Signed rules](#signed-rules)); `patternstudio_rule_records_invalid_total{reason="signature"}` must not rise
after that.

**6. The secrets of 2.1 leave the config topic; then routers and routed rules.** In this order ([Routers](#routers), "A cluster made
before routers"). The records that 2.1 wrote, with the URLs and headers of the webhooks in plain text, are still in the segments of
the config topic. Force its compaction:

<!-- upgrade: compaction -->
```bash
ha --profile init run --rm init kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.config --add-config segment.ms=60000,min.cleanable.dirty.ratio=0.01,min.compaction.lag.ms=0
```

A new segment begins after a minute and the next record (any change through the API, or the next start of an API). Then wait until
nothing in the topic holds a URL any more, also in aborted transactions, which is why this one reads `read_uncommitted`; it prints `0`:

```bash
ha --profile init run --rm -T init kafka-console-consumer.sh --topic patternstudio.config --from-beginning \
  --isolation-level read_uncommitted --timeout-ms 20000 | grep -c '"url"'
ha --profile init run --rm init kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.config \
  --delete-config segment.ms,min.cleanable.dirty.ratio,min.compaction.lag.ms
```

In the test that took a few minutes. The copy of step 0 holds the same secrets: remove it too. `rules-2.1.db` holds no
webhook; keep it while you may still go back (step 3).

```bash
sudo shred -u /srv/patternstudio/backup/config-2.1.tsv
```

Only then `init` of 3.0, on one machine: it gives `router`, `worker` and `worker-extra` their
permissions (`permissions: added`). Then remove `upgrade.yml`, and on each machine start everything of the Compose file of 3.0: the
routers and the workers with `--routed-events` and the public key.

```bash
ha --profile init run --rm init
sudo rm /etc/patternstudio/upgrade.yml
ha up -d --build --scale worker=N
```

A machine without a broker gets the `worker.env` of [Adding workers](#adding-workers), with the password of `worker-extra` of step
0 and the line `PATTERNSTUDIO_ROUTER_PASSWORD=none` (Compose asks for it; that machine runs no router), then
`docker compose --env-file /etc/patternstudio/worker.env -f docker-compose.ha.yml --profile worker up -d --build worker-extra`.
A rule whose `partition_by` is not the key of the events now answers `"routed": true` and alerts. Prometheus needs the token of
`metrics.token` for the workers and routers ([Metrics](runtime.md#metrics)), and the clients of the APIs the new CA (step 1).

## From one broker to three

The one broker of `docker-compose.runtime.yml` (of 2.0, or of 2.1) cannot become one of three. Do **not** add brokers to its Compose
file: its quorum of controllers was made for one, and when we tried it with containers, three brokers started together with the
old one lost every topic, and Kafka did not refuse to start. Copying the topics into a new cluster does not help either: the copies get
other offsets, and the snapshots of the workers and the versions of the rules refer to offsets. So the three machines of this guide
are a new cluster, and the rules go over as a file. There are two ways:

- **The move:** the producers stop for some minutes. Sequences and windows that are open at that moment are lost once:
  their beginning is in the old cluster, their end in the new one, and neither cluster gives their alert.
- **Side by side:** both clusters run, the producers write every event to both for longer than the longest window of your rules
  (`within_ms`, `size_ms`), and then the old one stops. Nothing is lost, but the alerts of the events that went to both come
  twice, once from each cluster.

**What was tested.** `tests/integration/test_move_to_three_brokers.py` (in CI, job `move`, every night and at each push of the branch of 3.0) runs both ways on one computer
(amd64): the one broker is `docker-compose.runtime.yml` of this version, with its API and the rules in its SQLite file; the three are three
nodes of `docker-compose.ha.yml` with TLS, passwords and permissions, as in `test_ha_stack.py`. It makes a stream, a rule that is
switched off, a sequence, a sliding window and a filter, and sends the events through the APIs. After the move it checks that
every alert of a sequence or window that ended before the move or began after it came, that none is false, and that those that
were open at the move gave no alert. Side by side it checks that the two clusters together gave every alert that one cluster would
have given, and that the alerts that came twice have the same rule, key and events. In each cluster it also compares the alerts with a
replay of its events topic (`scripts/compare_alerts.py`). The commands below are those of the test, except where they say **not
run by the test**: copying the file from one machine to another, producers that write to Kafka directly (the test sends through the
APIs), and the way with `export-db`. Three real machines and arm64 are not tested.

On the machine of the one broker, in the directory from which it runs:

```bash
old() { docker compose -f docker-compose.runtime.yml "$@"; }
```

**1. The new cluster.** Steps 1 and 2 of [First start](#first-start) on the three machines: Kafka, then topics and permissions. Do
not start workers and APIs yet. This can be done days before.

**2. Stop the producers**, all of them: clients of the API and programs that write to Kafka. Then wait until the workers have read
everything:

```bash
old run --rm kafka-init kafka-consumer-groups.sh --describe --group patternstudio-worker
```

(With the file of 2.0 or 2.1, whose broker has no password: `old exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh
--bootstrap-server localhost:9092 --describe --group patternstudio-worker`.) `LAG` must be 0 on every partition of `patternstudio.events`. Alerts are written together with the progress of a worker, so from now on
no alert of an event comes into `patternstudio.alerts` of the old cluster. Absences are different: the workers fire them by the time
markers that they write themselves, so an absence that falls due later still gives an alert there while the workers run. Programs
that read that topic, or the alerts of the old API, should read to its end now, and again before step 4.

**3. The rules, as a file.** A copy of the SQLite file, which SQLite makes while the API runs; then the API stops, and the copy comes
out of its stopped container:

```bash
old exec -T api python -c "import sqlite3; sqlite3.connect('/data/rules.db').backup(sqlite3.connect('/data/rules-move.db'))"
old stop api
old cp api:/data/rules-move.db ./rules.db
```

Copy `rules.db` to the first of the three machines, into a directory of its own that user 10001 can read (**not run by the test**:
there both are on one computer, in a directory with mode 755 and the file with 644):

```bash
scp rules.db USER@192.168.1.11:
sudo install -d -m 755 /srv/patternstudio/import && sudo install -m 644 rules.db /srv/patternstudio/import/
```

and import it there with step 3 of [Rules from a database of 2.0](#rules-from-a-database-of-20): the API that runs with
`--import-db=/import/rules.db` until its log says `rules.db was imported into config topic 'patternstudio.config'`. (The test starts it
with `ha run -d --no-deps --name ...` and removes it after that line.) Everything that section says holds here: rules with all
their versions, those that are switched off, streams; webhooks are not in the file and must be registered again.

**If the one broker already has a config topic** (you did step 4 of [Upgrade from 2.0](#upgrade-from-20) on it), the file comes from
`export-db` instead of the three lines of step 3 (**not run by this test**; `export-db` and the import of what it writes are tested
in `tests/integration/test_replicated_api.py`). Its APIs and workers of 2.1 were started with `docker run`, so `old stop` does not
stop them: stop them by name. `$net` and the image are those of [Upgrade from 2.0](#upgrade-from-20), and user 10001 must be able to
write the directory:

```bash
docker stop api21-1 api21-2 api21-3            # every API of 2.1 that you started
mkdir -m 777 move
docker run --rm --network $net -v $PWD/move:/backup patternstudio-api:2.1 export-db --bootstrap=kafka:9092 \
  --config-topic=patternstudio.config /backup/rules.db
cp move/rules.db ./rules.db                     # the file that the lines above copy to the first machine
```

In step 4, stop its workers by name as well (`docker stop worker21-1 worker21-2`) next to `old stop`.

**4. Start the rest of the new cluster**, and stop the old one:

```bash
old stop                     # on the machine of the one broker
ha up -d --build             # on the three machines
```

(The test starts the workers and APIs with `--no-build`, from images it built before.)

Then point the producers to the new cluster: clients to the new APIs ([Clients of the API](#clients-of-the-api)), programs that write to
Kafka as [Producers that write to Kafka](#producers-that-write-to-kafka) says. Keep the old stack, stopped, until you are content;
`old down -v` deletes its data.

**What is lost.** A sequence or window that had begun in the old cluster and was still open at step 2 gives no alert: the old
cluster never sees its end, and the new one never saw its beginning. In the test, a sequence `open` then `close` and a window of three
`tick`s for each of three sensors, begun before the move and ended after it, gave no alert in either cluster, as expected. Rules with
short windows lose little; for long ones, use the other way.

**Absences were not tested.** One that is waiting at step 2 can still fire in the old cluster while its workers run, also when the
event that would have ended it goes to the new cluster; the new cluster never saw its beginning.

### Side by side

Steps 1 and 3 as above, but the old API keeps running: take the copy of the SQLite file with the `exec` line of step 3 and leave out
`old stop api`. **Change no rule from the copy until the old cluster stops**, or make each change in both clusters. Then:

1. Import as above (step 3, on the first machine), then `ha up -d --build` on the three machines. Not the other way round: an API
   that writes into the config topic before the import leaves no room for it. The old cluster goes on as before.
2. Every producer writes each event to **both** clusters, for longer than the longest `within_ms` or `size_ms` of your rules. The test
   uses 45 s and writes to both for 60 s.
3. The producers stop writing to the old cluster. When `LAG` is 0 there (step 2 above), stop it: `old stop`.

A sequence or window that began before the producers wrote to both ends in the old cluster, because it gets every event until it
stops; one that ends after the old cluster stops began while the new one already got every event. The test checks both, and that a
sequence whose end came more than its `within_ms` after its beginning, with both events in both clusters, gives no alert in either. Together the two
clusters gave the alerts that a replay of every event sent, as one cluster, gives.

**Absences were not tested here either.** After the producers stop writing to the old cluster, its workers go on until `old stop`,
and can fire an absence whose ending event went only to the new cluster: a false alert. Stop the old cluster soon after its `LAG` is
0, and do not trust its absence alerts after step 3.

**Every alert of the events that went to both comes twice**, once from each cluster, through webhooks, the alert stream and the alerts
topic, for as long as both get the same events. The two have the same rule, key and events, but **other `match_id`s**: the
`match_id` and the `event_ids` hold the offsets of the events (`topic:partition:offset`), and those differ between the clusters.
So the usual way to recognise a copy, by `match_id`, does not work here. A receiver that must see each alert once compares
`rule_id`, `partition_key` and the content of `events` (best a field of your own that names each event, as the field `n` of the test),
not `match_id`. In a run of the test 21 alerts came from both clusters, each with two `match_id`s.

## Everyday commands

The service `init` also runs any tool of Kafka, as the user `broker`:

```bash
ha --profile init run --rm init kafka-topics.sh --describe
ha --profile init run --rm init kafka-consumer-groups.sh --describe --group patternstudio-worker --members
ha --profile init run --rm init kafka-metadata-quorum.sh describe --status
ha logs -f worker
```

- **Metrics** of the workers are on `127.0.0.1`, from port 9111, on each machine, and need the token in `metrics.token`:
  `curl -H "Authorization: Bearer $(sudo cat /etc/patternstudio/certs/metrics.token)" http://127.0.0.1:9111/metrics`. Without it `/metrics`
  answers 401, and `/healthz` gives the status but not the reasons ([Metrics](runtime.md#metrics)). The port is of the machine alone; to
  scrape it from elsewhere, publish it on another address and give the workers `--metrics-tls-cert` and `--metrics-tls-key` with a
  certificate of `make-certs.sh api`, so that the token does not cross the network in clear text. The metrics of the API need a token with
  the scope `metrics`.
- **An update**, one machine after the other: `ha up -d --build`. Go on to the next one only when
  `ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions` prints nothing.
- **Stopping one machine** for maintenance: `ha stop`, later `ha up -d`. Never stop two.
- `ha down` keeps the data of Kafka; `ha down -v` deletes it.
- **Disk space:** Kafka keeps events and alerts for 7 days by default. To change it for one topic, with the time in ms:
  `ha --profile init run --rm init kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.events --add-config retention.ms=259200000`.

## Secret key

The APIs keep the URL, the headers and the signing secrets of each webhook encrypted in the config topic (AES-256-GCM), with the key in
`/etc/patternstudio/certs/api-secret.key`: 32 random bytes, or one line of their base64. **The three machines need the same file**,
of user 10001 and mode 600; the API warns at the start about a key file that other users can read. The config topic names the id of
its key (the first 8 bytes of its SHA-256, in hex). An API with another key ends with code 1, its log names both ids, and it writes
nothing: `config topic 'patternstudio.config' holds secrets sealed with the key 1a2b... and this instance holds the key 9f8e...`.

**From 2.1.** The first API of 3.0 that starts moves the config topic to format 2 in one transaction: `["meta"]` with the id of the key,
then each webhook encrypted. APIs of 2.1 stop reading the topic then (they answer reads and refuse changes), so upgrade all of them.
The records that 2.1 wrote, with the secrets in plain text, stay in the segments of the topic until compaction removes them. Force
that once the APIs of 3.0 run, and before `init` gives the routers and the workers `Read` on the config topic and before they
start (step 6 of [Upgrade from 2.1](#upgrade-from-21), which also shows how to see that it is done):

```bash
ha --profile init run --rm init kafka-configs.sh --alter --entity-type topics --entity-name patternstudio.config \
    --add-config segment.ms=60000,min.cleanable.dirty.ratio=0.01,min.compaction.lag.ms=0
```

A new segment begins after a minute and the next record; Kafka's cleaner then copies the older segments without the old values,
usually within minutes (`ls -l` of the data directory of the topic shows new segment files). Then take the settings away again
with `--delete-config segment.ms,min.cleanable.dirty.ratio,min.compaction.lag.ms`. The secrets have also been in backups and in the
copies of the brokers' disks: if those may have been seen, rotate the signing secrets of the webhooks
(`POST /v2/webhooks/{id}/secret`) and change the headers at the receivers.

**Rotating the key**, without stopping:

1. Make a new key, `openssl rand 32 > api-secret.key.new`, and install it on the three machines next to the old one.
2. On each machine, one after the other, start the API with the new key as `PATTERNSTUDIO_API_SECRET_KEY_FILE` and the old one as
   `PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE`. It reads what either key encrypted, and goes on encrypting with the key that
   the config topic names, the old one, so the APIs that still run with the old key alone read everything. With
   `docker-compose.ha.yml` that means a bind mount of the old key, for instance at `/certs/api-secret.key.old`, and the variable,
   in a Compose file of your own that extends the service `api`.
3. Once all three run so, encrypt everything again with the new key, in one transaction. From then on the config topic names
   the new key, and every API encrypts with it:
   `python -m patternstudio.api rotate-secret-key --bootstrap ... --config-topic patternstudio.config --new api-secret.key.new`,
   with the old key in `PATTERNSTUDIO_API_SECRET_KEY_FILE` or `PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE` and the options of the
   connection as for `export-db`. It logs the new key id and the number of webhooks.
4. Replace `api-secret.key` with the new key on the three machines, and start each API without the previous key.

An API that was left out and still holds only the old key cannot read the webhooks any more, and refuses every change of a
webhook with 503 `backend_unavailable`; its log names both key ids. Restart it with the new key.

**Losing the key.** Without the key nothing can decrypt the secrets of the webhooks, and the APIs do not start with the config topic.
The rules, the events, the alerts and the workers are not touched: the workers go
on, and only the APIs are down. Keep a copy of `env/api-secret.key` with the other secrets. If it is lost all the same, the webhooks
must be entered again:

1. Note the webhooks (`GET /v2/webhooks` of an API that still runs, or your own records) and stop the APIs.
2. `export-db` writes the rules, versions and streams of the config topic into a new database; it needs no key and leaves the
   webhooks out.
3. Make a new key, and start the APIs with it on a new, empty config topic, one of them with `--import-db` of that file.
4. Register the webhooks again. They get new ids and signing secrets: give these to the receivers.

In the middle of [Upgrade from 2.1](#upgrade-from-21), after step 3, the same holds; before step 3 nothing has used the key yet:
make another one.

## Signed rules

A worker runs whatever it finds in `patternstudio.rules`, so whoever may write that topic could make the workers run rules of their
own. Therefore the APIs sign every record that they write there (Ed25519), with the private key `rules-signing.key`
(`PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE`), and the workers of `docker-compose.ha.yml`, those of its profile `worker` too, run only
records with a valid signature: `--rules-public-key /certs/rules-signing.pub`. A worker holds only the public key, so not even a
worker can make a rule. The signature covers the name of the topic, the id of the rule and the whole record, and the deletion of
a rule is signed too: a record copied to another rule or topic, a changed or unsigned record, or an unsigned deletion, changes
nothing. A signed record written again for the same rule, an older version for instance, is valid: each record carries its own
signature, and nothing says which one is the newest. This is a known limit. The API counts such records in
`patternstudio_config_foreign_rule_records_total` and replaces them at its next start (below). The permissions of Kafka stay as
they are ([Kafka that you have already](#kafka-that-you-have-already)).

`new-cluster.sh` makes the pair. By hand, with openssl 1.1.1 or newer:

```bash
(umask 077; openssl genpkey -algorithm ed25519 -out rules-signing.key)
openssl pkey -in rules-signing.key -pubout -out rules-signing.pub
```

**The three machines need the same pair**: `rules-signing.key` of user 10001 with mode 600 (the API warns at its start about a key
file that other users can read), `rules-signing.pub` with mode 644, and the public key on every machine with workers. The log of an
API names the id of its key at the start, `the records of the rules topic are signed with the key 1a2b3c4d5e6f7a8b` (the first 8
bytes of the SHA-256 of the public key, in hex), and so does that of a worker: `rules are verified with the public key 1a2b...`.
Neither ever logs a key.

**What a worker does with a record that is not signed.** It skips it, keeps the version of the rule that it had, and counts it in
`patternstudio_rule_records_invalid_total{reason="signature"}`; the log says `rule record invalid: rule=ID offset=N reason=signature`
with the cause: `missing` (no signature), `unknown_key` (another key, whose id it names) or `bad`. The count is not always 0:
at each start, a worker reads the whole topic, and counts once each record still in it that is not signed (records of 2.1, older
versions of a rule) or signed with a key that it no longer has, until compaction removes them. Watch for a count that rises while
the worker runs, and for `unknown_key`: these mean that something other than the APIs writes the rules topic, or that an API runs
with another key. Look at the key ids in the logs. To make compaction remove the old records sooner, give the rules topic the
settings of [the config topic](#secret-key), with `--entity-name patternstudio.rules`, and take them away again afterwards. A
deletion stays for `delete.retention.ms` (one day) after that.
A worker started without `--rules-public-key` runs every record, and says once at its start `rules are not verified`.

**Each start of an API** compares the rules topic with the config topic, and writes again, signed and as `ir_version` 3, every rule
whose record is equal to what the config topic says and signed with a key that it trusts, but not with its own: the key before
(`PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE`, see "A new key pair"). Its log counts them: `rules topic 'patternstudio.rules'
holds records that are not signed with the key ...; they are written again, signed`. It does the same with the routes of the config
topic, which routers and workers check with the same public keys. **The config topic itself is not signed**, so an API never signs a
rule only because the config topic holds it: whoever has the Kafka password of the APIs but not `rules-signing.key` can write a
rule into both topics, and no worker with the public key runs it, before or after the next start of an API, whose log says
`... they are NOT signed, and workers with the public key do not run them` with the ids. Change or delete such rules through an API.
One exception, which only you can ask for: `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once`, for one start of one API in step 3 of
[Upgrade from 2.1](#upgrade-from-21). With it, if no record that the API reads of the rules topic, and no route, carries any
signature, the API signs every rule and route of the config topic, and says so: `no record of rules topic ... is signed: as
PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once asks, this instance signs every rule`. If any record is signed, it signs none of them
that way, and the start ends with code 2: `this instance cannot start: PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once: ... already
holds a signed record ...: remove the setting`. So the setting cannot stay: remove it right after that start. Were it left and
ignored, whoever has the Kafka password of the APIs and can wait until compaction has removed every signed record could have
their own rules signed at a later start. The only other value is empty; `true` or `1` stop the start. The same holds for an API that
ran without a key file and gets one: its rules are not signed, and this setting signs them once. A new cluster needs nothing of
this: each rule is signed when it is created through an API. A deletion or a switched-off rule is signed in any case: it can only
stop a rule. An API without the key file signs nothing, and warns at its start.

**From 2.1.** The rules that 2.1 wrote are not signed, and a worker with the public key would skip all of them. So the workers of
3.0 start without `--rules-public-key` (step 2 of [Upgrade from 2.1](#upgrade-from-21), with `upgrade.yml`), the first API of 3.0
writes every rule again, signed, as `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once` asks (step 3), and the workers find each one equal to the one that they run and keep its state; only
then do they get the public key, one machine after the other (step 5). Each one counts the unsigned records of 2.1 that are still
in the topic once, at its start (above); check that `reason="signature"` does not rise after that. A rule whose record in the
config topic is broken is not written again in step 3. It stays unsigned, and the workers stop running it in step 5: fix or
delete it before (`upgrade-check`, step 0).

**Losing the private key.** The workers go on with the rules that they have, and keep checking them with the public key; an API
without the key file signs nothing and warns at its start, so a rule changed through it runs on no worker. Nothing can sign with
the lost key again, but its public key still checks what it signed. Make a new pair, install the private key on the three
machines and the public one on every machine with workers and routers, keep the old public key next to the new private key for
the APIs, and restart the APIs with both (step 3 of "A new key pair"), then the workers and routers, one machine after the other:
each API writes every rule and route again, signed with the new key, at its start (above), and a worker that has only the new
public key skips the records of the old one, which compaction removes. If the private key may have been seen by others rather than
lost, follow "A new key pair" below at once.

**A new key pair**, without stopping:

1. Make the new pair and install it next to the old one, for instance as `rules-signing.next.key` and `rules-signing.next.pub`.
2. Give every worker and every router both public keys, one after the other: a second `--rules-public-key` and a bind mount of
   the new public key, in a Compose file of your own that extends the services `worker`, `worker-extra` and `router`. The routers
   check the routes with them.
3. Give the APIs the new private key and, as `PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE`, the old public key, one after
   the other (a bind mount of both in a Compose file of your own that extends the service `api`). Each one writes every rule and
   every route again at its start, signed with the new key. Without the old public key it signs none of them, and its log says
   so with an error. While both keys run, the workers and routers take the records of either. If the old private key may have
   been seen by others, do not give the old public key: the APIs would sign again whatever the thief signed with it. Start the
   APIs with the new key only, look at every rule (`GET /v2/rules`) and delete what you do not know, then write each rule that you
   keep once more through an API, so that the new key signs it: switch it off and on (`POST /v2/rules/ID/disable`, then
   `/enable`; its open sequences and windows are lost), or `PUT` it with a changed `description` (a `PUT` of the same body
   writes nothing). The start log names the routes that
   stay unsigned: delete the routed rules of such a route and create them again.
4. Once every API runs with the new key, replace `rules-signing.pub` with the new public key everywhere and restart the workers
   and routers with one key again. The APIs may drop the old public key at their next start.

If the private key may have been seen by others, do this at once: until the workers drop the old public key, a record signed with
it still runs.

## Adding workers

**On the three machines:** `ha up -d --scale worker=2`. Every worker may take 512 MB (`PATTERNSTUDIO_WORKER_MEMORY`); count that before you start more.

**On other machines** use the profile `worker` of the same file, with the `env/worker.env` that `new-cluster.sh` wrote. Its workers
log in as the user `worker-extra`, with a password of their own, so the machines without a broker never hold the password of the
workers of the three machines; `worker-extra` may do what `worker` may do. `worker.env` has the three addresses, so the workers go on
when any one of the machines is lost, and values that Compose asks for the services that such a machine does not run: none of them is
a secret of the cluster, and with them Kafka and the API refuse to start there. Copy it with `pki/ca.pem` and `env/rules-signing.pub`,
which are not secret, and `env/metrics.token`, and a copy of this repository of the same version:

```bash
sudo install -d -m 755 /etc/patternstudio/certs
sudo install -m 644 ca.pem rules-signing.pub /etc/patternstudio/certs/
sudo install -m 600 -o 10001 metrics.token /etc/patternstudio/certs/
sudo install -m 600 -o "$USER" worker.env /etc/patternstudio/worker.env
docker compose --env-file /etc/patternstudio/worker.env -f docker-compose.ha.yml --profile worker up -d --build --scale worker-extra=2 worker-extra
```

Their metrics are on `127.0.0.1`, from port 9121. A cluster made before this profile has no user `worker-extra`: add a line
`PATTERNSTUDIO_WORKER_EXTRA_PASSWORD=` with a new password (`openssl rand -hex 24`) to the env file of each of the three machines,
run `ha up -d kafka` on them one after the other, and `ha --profile init run --rm init` for its permissions; then write `worker.env` as
above, with that password.

More workers than partitions of the events topic leave some idle. [Workers on several machines](runtime.md#workers-on-several-machines) has a table of what the log says
when a worker cannot connect.

## Routers

A rule that joins streams of several topics, or whose `partition_by` does not hold the key fields of the events
(`PATTERNSTUDIO_API_EVENT_KEY_FIELDS`), gets a route ([Routes](api.md#routes-rules-over-several-topics-and-any-key)): the
routers copy its events into a routed topic `patternstudio.routed.<fields>`, keyed by its `partition_by`, which the API makes,
and the workers run it there (`--routed-events=patternstudio.config`). The answer to such a change says `"routed": true`.

- **One router on each machine**, the service `router`, of one group `patternstudio-router`: the three share the partitions of the
  events topic, and copy in Kafka transactions, so each event is in the routed topic once ([The router](runtime.md#the-router)).
  They log in as the user `router`, which may read the events topic and the config topic, and write only the routed topics and
  the dead letters.
- **When a router fails** the two others take its partitions after 10 s, the session timeout of its consumer
  (`--consumer-config=session.timeout.ms=10000`, as for the workers); until then the routed rules wait, they do not miss events.
  A router that is killed, or whose machine starts again, has the same id (`--instance-id=node1` to `node3`), so it settles the
  transaction that it left open at once. One that stands still holds its transaction open until the brokers abort it, after
  10 s (`--transaction-timeout-ms=10000`): the workers read nothing of its routed partitions past it meanwhile. With a machine
  lost, the two other routers copy.
- **Order and time.** Each copy names the event it copies (topic, partition, offset and append time), and the routers write
  progress records into the routed topics, five a second, that say how far each source partition is copied; a source partition
  with nothing left to copy is past the clock of its router less one second (`--progress-margin-ms`: keep the clocks of the
  machines within that, with NTP). The workers run the copies in the order of the events topic's append times once every source
  partition is past them, so a failover, a killed or a paused router changes neither the order nor what an absence says: a
  routed rule gives the alerts that it would give on the events in the order in which Kafka took them. While a router is away,
  its routed rules wait, absences included. A copy that waits longer than 5 minutes (`--routed-max-wait-ms`), or beyond 20,000
  held in one partition (`--routed-max-held`), is run anyway and counted (`patternstudio_routed_forced_total`); a copy that comes
  after one that ran later is counted as `patternstudio_routed_late_total`. Both are logged, and a copy held for a minute gives the
  warning `routed_waiting` in `/healthz`; alert on either counter and on `patternstudio_routed_held`.
- **Its health:** `ha ps` shows `unhealthy` for a router that cannot follow the config topic, whose transactions fail for a
  minute, or that copies nothing for a minute while events wait; Docker does not restart it for that. One whose call to Kafka
  hangs for two minutes ends by itself and is restarted. Its metrics are on `127.0.0.1:9131` with the token of the workers:
  `curl -H "Authorization: Bearer $(sudo cat /etc/patternstudio/certs/metrics.token)" http://127.0.0.1:9131/metrics`; alert on a
  growing `patternstudio_router_lag` ([The router](runtime.md#the-router), Metrics).
- **Known limits.** A route copies only what arrives after it: no event from before the rule change. Once the config topic is
  compacted (after 7 days by default), a router started long after a route may take the time of a newer record of it and skip
  what came between. `["meta"]` of the config topic, which says where a rule runs, is not signed. A routed rule is one hop
  later than a rule on the events topic, and waits for the slowest source partition besides (a fifth of a second and the
  margin of a second when all is well). A source topic other than `patternstudio.events` (with `--events-topic`, a stream of
  its own topic) needs `Read` for `router` by hand.
- **A cluster made before routers** (from 2.1) has no user `router`, and the routers and the workers with `--routed-events`
  read the config topic, where 2.1 wrote the secrets of the webhooks in plain text. So, in the order of
  [Upgrade from 2.1](#upgrade-from-21): the password of `router` in every env file (step 0), and
  `PATTERNSTUDIO_ROUTER_PASSWORD=none` in the `worker.env` of each machine without a broker (Compose asks for it; that machine
  runs no router); the brokers one after the other (step 1); the APIs of 3.0, the first of which writes every webhook again,
  sealed (step 3); then the compaction of the config topic, until it is done, and only then `ha --profile init run --rm init`,
  which gives `router` and the workers `Read` on the config topic, and `ha up -d` on each machine, which starts the routers and
  the workers with `--routed-events` (step 6, [SECURITY.md](../SECURITY.md)).

## Clients of the API

The Python SDK takes the addresses of the three APIs, stays on one and goes on at another when it fails, without a load
balancer: [The SDK with several instances](api.md#the-sdk-with-several-instances).

While Kafka changes a leader, requests that send events wait for it, up to `INGEST_TIMEOUT_S` (30 s). So that many large batches
cannot fill the 640 MiB of an API meanwhile, the bodies of those requests may hold 32 MiB together
(`PATTERNSTUDIO_API_MAX_INGEST_BYTES` in `docker-compose.ha.yml`; each byte takes several in memory). Further requests get
503 `ingest_busy` with `Retry-After: 1` at once, and nothing of them was stored: send them again a moment later (the SDK does not
do that by itself for events). Raise the value with the memory of the API ([Limits](api.md#limits)).

## Producers that write to Kafka

They log in as `producer`, with `ca.pem` and the three addresses, and may only write to `patternstudio.events`:

```
bootstrap.servers=192.168.1.11:9094,192.168.1.12:9094,192.168.1.13:9094
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.username=producer
sasl.password=...
ssl.ca.location=/path/to/ca.pem
acks=all
```

These are the names of librdkafka. Without `acks=all` an event can be lost with one machine. The key and the
partitioner must be those of the API: [Producing without the API](runtime.md#producing-without-the-api).

## Kafka that you have already

Workers and API run on any Kafka cluster with three or more brokers, also a managed one. Tested is version 3.8. Make these topics, with three
replicas and `min.insync.replicas=2`, and turn off the automatic creation of topics and unclean leader election:

| Topic | Partitions | Settings |
|---|---|---|
| `patternstudio.events` | 6, or as many as you want workers | `message.timestamp.type=LogAppendTime`, `cleanup.policy=delete` |
| `patternstudio.rules` | 1 | `cleanup.policy=compact` |
| `patternstudio.alerts` | 3 | `cleanup.policy=delete` |
| `patternstudio.dead-letter` | 1 | `cleanup.policy=delete` |
| `patternstudio.state` | 6 | `cleanup.policy=compact`, `segment.ms=600000`, `segment.bytes=67108864`, `min.cleanable.dirty.ratio=0.1` |
| `patternstudio.config` | 1 | `cleanup.policy=compact` |
| `patternstudio.webhooks` | 12 | `cleanup.policy=compact` |

Never change the number of partitions of the last three, nor of the rules topic.

These permissions are what `deploy/ha/init.sh` gives. [Permissions](runtime.md#permissions) says why each one is needed and what happens without it:

| User | Resource | Operations |
|---|---|---|
| `worker`, `worker-extra` | topics `patternstudio.events`, `patternstudio.state` | Read, Write, DescribeConfigs |
| `worker`, `worker-extra` | topic `patternstudio.rules` | Read, DescribeConfigs |
| `worker`, `worker-extra` | topics `patternstudio.alerts`, `patternstudio.dead-letter` | Write, DescribeConfigs |
| `worker`, `worker-extra` | group `patternstudio-worker` | Read |
| `worker`, `worker-extra` | groups with the prefix `patternstudio-rules-` | Describe |
| `worker`, `worker-extra` | groups with the prefix `patternstudio-worker-state-reader-` | Describe |
| `worker`, `worker-extra` | transactional ids with the prefix `patternstudio-worker-state-` | Write |
| `worker`, `worker-extra` | topic `patternstudio.config` (the routes) | Read, DescribeConfigs |
| `worker`, `worker-extra` | groups with the prefix `patternstudio-config-` | Describe |
| `worker`, `worker-extra` | topics with the prefix `patternstudio.routed.` (the routed rules; only the routers write them) | Read |
| `api` | topics `patternstudio.rules`, `patternstudio.config`, `patternstudio.webhooks` | Read, Write, DescribeConfigs |
| `api` | topic `patternstudio.events` | Write, DescribeConfigs |
| `api` | topic `patternstudio.alerts` | Read, DescribeConfigs |
| `api` | topic `patternstudio.dead-letter` (the overflows of the rules) | Read |
| `api` | groups with the prefix `patternstudio-api-` | Read |
| `api` | groups with the prefix `patternstudio-config-` | Describe |
| `api` | groups with the prefix `patternstudio-rules-` | Describe |
| `api` | group `patternstudio-worker` (to see that no worker of 2.1 is left before the config topic moves to format 2) | Describe |
| `api` | transactional id `patternstudio.config-writer` | Write |
| `api` | topics with the prefix `patternstudio.routed.` (the routed topics, which it makes) | Create, Describe |
| `producer` | topic `patternstudio.events` | Write |
| `router` | topic `patternstudio.config` | Read, DescribeConfigs |
| `router` | groups with the prefix `patternstudio-config-` | Describe |
| `router` | topic `patternstudio.events` | Read |
| `router` | group `patternstudio-router` | Read |
| `router` | topics with the prefix `patternstudio.routed.` | Write |
| `router` | transactional ids with the prefix `patternstudio-router.` | Write |
| `router` | topic `patternstudio.dead-letter` | Write |

Give workers and API the address and the login with the variables of [Connecting with TLS and SASL](runtime.md#connecting-with-tls-and-sasl), and the options that
`docker-compose.ha.yml` has under `command`. Wait some seconds between making the topics and starting the workers.

## Topics and permissions that differ

If a topic exists with other settings, `init` says so and leaves it as it is:

```
patternstudio.events: partitions: 3, expected 6
```

- **Partitions:** leave them. More partitions send keys to other partitions, away from their open sequences and windows. To
  get rid of the message for the events topic, set `PATTERNSTUDIO_EVENT_PARTITIONS` to the number that it has.
- **Settings:** `kafka-configs.sh --alter --entity-type topics --entity-name TOPIC --add-config NAME=VALUE`, run with `init` as above.
- **`message.timestamp.type` of the events topic:** read [The time setting of the events topic](runtime.md#the-time-setting-of-the-events-topic) first.
- **Replicas** below 3: use `kafka-reassign-partitions.sh`, as the documentation of Kafka explains.

`permission that this script does not give: ...` names something that `worker`, `api`, `producer` or `router` may do and that is not in the table above, from an older version or
added by hand. `init` does not remove it. If nobody needs it, do that yourself, for example:

```bash
ha --profile init run --rm init kafka-acls.sh --remove --force --allow-principal User:producer --operation Read --topic patternstudio.alerts
```

## Load balancers

One address for the three APIs. A load balancer checks `/v2/ready` on each, with `GET`, `HEAD` or `OPTIONS` and no token: 200 means
the API may get requests, 503 `not_ready` that it is starting, stopping, cannot confirm its state with Kafka, or waits for an
import. `/v2/health` only says that the process lives; do not use it for this.

Two examples, each a complete file for the official image of Docker, on a machine of its own or on one of the three (it listens on 8443):

- [`deploy/ha/haproxy.cfg`](../deploy/ha/haproxy.cfg), HAProxy 3.0.
- [`deploy/ha/nginx.conf`](../deploy/ha/nginx.conf) with [`deploy/ha/nginx-ready.js`](../deploy/ha/nginx-ready.js), nginx 1.27. Open-source nginx
  looks at an upstream only when a request to it fails, so the script asks `/v2/ready` with the module njs of the official image.

Both ask `/v2/ready` every 2 s, send requests only to the APIs that answered 200, pass the frames of an alert stream at once (no buffering),
and wait 60 s for an answer: a request that sends events can wait 30 s for Kafka, and an alert stream sends something every 15 s. They speak
HTTPS to the APIs, check their certificates against the API CA and their names (see [Names for a load
balancer](#certificates-and-passwords)), and serve clients with a certificate of their own, TLS 1.2 at least. The comment at the top of each
file says which files go where, and names the image by its digest. Change `node1.example.org` and the others to your names.

They also take some of the limits of the API in front of it. These numbers are starting points; change them to your clients:

- at most 64 connections at once from one client address (clients behind one NAT share them);
- 10 s for the head of a request, as the API; the body is not buffered, so the API's own 30 s for it hold;
- 2 s to connect to an API;
- HAProxy: at most 200 connections to one API (it has 256); more wait up to 10 s in HAProxy's queue.

They pass `X-Forwarded-For` and `X-Forwarded-Proto`, and nginx the client's `Host`. The API does not use them yet.

**The certificate of the load balancer.** Make it with the API CA, or use one from a public CA if clients outside your network
reach it. With the API CA, for the addresses or names by which clients reach the load balancer:

```bash
deploy/ha/make-certs.sh api api-pki lb 192.168.1.20 api.example.org
sudo install -d -m 755 /etc/patternstudio/lb
sudo install -m 644 api-pki/lb/api.crt /etc/patternstudio/lb/lb.crt               # nginx
sudo install -m 600 api-pki/lb/api.key /etc/patternstudio/lb/lb.key               # nginx reads it as root
cat api-pki/lb/api.crt api-pki/lb/api.key > lb.pem
sudo install -m 600 -o 99 lb.pem /etc/patternstudio/lb/lb.pem && rm lb.pem         # HAProxy runs as user 99
sudo install -m 644 api-pki/api-ca.pem /etc/patternstudio/lb/ca.pem               # what it trusts in the APIs
```

HAProxy does not start if user 99 cannot read `lb.pem`; its log then names the file. `ca.pem` in `/etc/patternstudio/lb` is the CA of the
certificates of the APIs (with a public CA, that CA), not the CA of the brokers.

**Clients** trust `api-ca.pem`, or the CA of the load balancer's certificate. With the SDK:

```python
from patternstudio.sdk import Client

with Client("https://api.example.org:8443", token, verify="/etc/patternstudio/api-ca.pem", timeout_s=40) as client:
    print(client.health())
```

`timeout_s=40`: the default timeout of the SDK is 15 s, shorter than the API's `INGEST_TIMEOUT_S` (30 s) in
`docker-compose.ha.yml`. A client whose timeout is shorter gives up while the API still waits for Kafka, for instance during
a change of a partition leader, and does not learn which events were stored; sending them again can store them twice. With
your own `http=httpx.Client(...)` keep its timeout above `INGEST_TIMEOUT_S` too, and so do clients in other languages. Without a load balancer, give the SDK the three addresses
instead: [The SDK with several instances](api.md#the-sdk-with-several-instances).

**When an API goes away.** A process that is stopped or killed refuses connections at once:

- HAProxy sends the requests that cannot reach it to another API at once, and takes it out at the next check, within 2 s.
- nginx gives 502 for it until its next check, at most 2 s.

A machine that is off, or cut from the network, refuses nothing: connections to it wait. HAProxy takes it out at the next check (the check
waits 2 s), and a request already sent to it waits the connect timeout, 2 s, before it goes to another API. nginx gives 502 after those 2 s,
until its check has taken the machine out, 2 to 4 s. So with a machine that is off, expect up to about 4 s of slow or failed requests.

The SDK tries a `GET`, `PUT` or `DELETE` again after a connection error, a timeout, a 502 or a 503. A `POST` is tried again only when
the connection was refused, so that nothing was sent, and events only with `ingest(..., retry_events=True)`; otherwise send it again yourself.

**When no API is ready**, the two differ. HAProxy answers its own 503, an HTML page without the API's error format. nginx sends the
requests to all three, so the clients get the APIs' own 503 `not_ready`, or an answer from one that is ready again before the next check.

**What was tested** (`tests/integration/test_load_balancers.py`, with the images above), on Windows with Docker Desktop, and in Linux with
the network of the host: the frames of an alert stream arrive within a second of the alert; an API killed while the SDK sends requests:
calls succeed again within 5 s; an API that answers `/v2/ready` with 503 gets no request. The APIs ran on one computer, with one broker.
Not tested: a machine that is off (only a killed process); the change of an API that was ready and becomes not ready (the API that is not
ready in the test never was); the limits above.

**Connections in the TLS handshake** have the time of a request head (`PATTERNSTUDIO_API_REQUEST_HEAD_TIMEOUT_S`, 10 s) and are not counted
in `PATTERNSTUDIO_API_MAX_CONNECTIONS`, which has no limit for them. A load balancer in front, which keeps its own connections to the APIs,
also keeps those of the clients away from them.

**The load balancer is one machine.** To have no single point of failure there either, either of these is common. They are described here,
**not tested**:

- **keepalived** with one address that moves (VRRP): two load balancers, for instance on two of the three machines, share a virtual IP
  address. The one that is master holds it; when it stops or its check fails (`pidof haproxy`, or a request to its own port 8443), the
  other takes the address within a few seconds. Clients use that address, and its name must be in the certificate of the load balancers.
- **DNS with three addresses**: one name with an A record for each machine, each running its own load balancer or the API directly. Clients
  that try the next address when one does not answer (most HTTP clients do on connection errors, the SDK through its retries) go on when a
  machine is lost; others wait until DNS no longer gives that address, which depends on the time to live of the records. The certificates
  of the three must name it.

## When a machine is lost

Nothing has to be done. The partitions that it led get another leader, and its workers' partitions move with their state to the other workers after about
10 s. Requests that send events wait up to 30 s for that; a client that gets no answer or a 503 sends the events again, and some can then be stored twice.
Clients that used the API of the lost machine must change to another one.

Until Kafka has taken the lost broker out of the replicas in sync, about 10 s, events wait on every partition, also on those whose
leader is still there: a leader confirms an event only when each replica in sync has it. In `tests/integration/test_ha_faults.py`
the slowest answer for such a partition took 13 s, as long as for the partition that lost its leader. An answer covers all events of
its request, so a request with events for a partition without a leader is answered once that partition has a new leader, up to 30 s,
also for its other events. A client that needs the events of the other partitions confirmed at once sends the events of each
partition in a request of its own, as that test does: the key decides the partition (see [api.md](api.md#kafka-mode-which-rules-can-run)). Keep at
most 64 such requests waiting on one API; more are answered without a confirmation and must be sent again.

With a [load balancer](#load-balancers) in front of the three APIs, clients need not change anything.

**A machine that is cut off from the other two, while clients still reach it**, is worse: its broker goes on answering as if it
still led its partitions. The other two choose new leaders after about 15 s. A worker that read a partition from the cut off broker
notices that another broker has more of it, and after 20 s without progress connects again through that broker; in
`tests/integration/test_ha_faults.py` the alerts of that partition came again 46 to 48 s after the cut, where without this they
came only when the cut ended (62 to 94 s). The log of that worker says `events: no progress: ... connecting again through`. The
rules are read the same way: [When a broker is cut off](runtime.md#when-a-broker-is-cut-off).

A load balancer in front of the three APIs checks `/v2/ready` on each, with `GET`, `HEAD` or `OPTIONS` and no token: 200 means
the API may get requests, 503 `not_ready` that it is starting, stopping, cannot confirm its state with Kafka, waits for an
import, or finds that the rules topic was deleted or made again (the log says what to do). `/v2/health` only says that the process lives; do not use it for this.
The load balancer then decides where reads go as well: when Kafka or a shared topic is the cause, all three are not ready at
once, and only clients that reach an API directly still get its (possibly old) answers.

Until the machine is back, the loss of a second one stops everything, so repair it soon. When it returns, Kafka copies what it missed.
`ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions` prints nothing once that is done.

## Replacing a machine

A machine whose disk is lost, or a new one in its place. **The two others must be running and in sync**, since the new one gets everything from them. It keeps the number and the address of the old one.

1. Install it as in [What you need](#what-you-need) and [Clocks](#clocks).
2. Give it the env file, `metrics.token`, `api-secret.key`, `rules-signing.key`, `rules-signing.pub` and the certificates of the old one (`node.*` and `api.*`). If others could have seen the old keys,
   make new certificates with the CA keys: `deploy/ha/make-certs.sh node pki node3-new 192.168.1.13` and
   `deploy/ha/make-certs.sh api api-pki node3-new 192.168.1.13`.
3. Start only Kafka, with an empty data directory: `ha up -d kafka`.
4. Wait until `ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions` prints nothing. With many events this takes a while.
5. Start the rest: `ha up -d --build`.

**With another address**, change `PATTERNSTUDIO_HOST_1`, `_2` or `_3` in the env files of all three machines, make a certificate and an API certificate for the new address, and run
`ha up -d` on the two old machines, one after the other, before step 3. Change `worker.env` and the producers too.

## Renewing the certificates

The certificates of `make-certs.sh` are valid for 825 days, the CA for ten years. **Watch the days that are left**: every worker has the metric
`patternstudio_certificate_days_left` with the label `file`. `/certs/node.crt` is the certificate of the broker on its machine, `/certs/ca.pem`
the CA in the trust file that ends first; the API has `/certs/ca.pem` and `/certs/api.crt`, the certificate that it serves. Alert on `patternstudio_certificate_days_left < 30`. Below 30 days workers
and APIs also log a warning that names the file, at the start and once a day, and Kafka at its start. A file that cannot be read gives
`patternstudio_certificate_unreadable{file="..."} 1` and a warning. Once the certificate of a broker has expired, Kafka does not start any more:
`check-node: ERROR: a certificate in /certs/node.crt expired on ...`. The others would refuse it anyway. The steps below need valid
certificates; for those that have expired already, see [Already expired](#already-expired).

Kafka, the workers and the API read the files only when they start. So every step below ends with a restart of each machine **in turn**, while the
others go on. Wait after each broker until `ha --profile init run --rm init kafka-topics.sh --describe --under-replicated-partitions` prints nothing,
and after each worker and API until `ha ps` says `healthy`:

```bash
ha restart kafka      # then wait as above, and go on with the next machine; once all three are done:
ha restart worker     # then wait for healthy
ha restart api        # then wait for healthy, and go on with the next machine
```

Copy the files with `sudo cp` over the old ones, never with `mv` or `install`: `cp` keeps the owner and the mode, and the running worker, which
mounts `node.crt` and `ca.pem` one by one, sees the new content. A new file in their place it does not see until it restarts (`scp` straight
onto the file, `install`, Ansible's `copy` and most editors make one): **if the metric did not change after a step, run `ha restart worker`.**

**0. On your own computer**, make a new CA in a new directory, and a certificate for each machine that it signs, with the same addresses as before:

```bash
deploy/ha/make-certs.sh ca pki-2029
deploy/ha/make-certs.sh node pki-2029 node1 192.168.1.11
deploy/ha/make-certs.sh node pki-2029 node2 192.168.1.12
deploy/ha/make-certs.sh node pki-2029 node3 192.168.1.13
```

To renew only the certificates of the machines with the CA that you have, make them with `pki` and new names (`node1-2029`, nothing is
overwritten), and do only step 2. That works only while `/certs/ca.pem` has more than 825 days left: a certificate that ends after its CA
fails on the day the CA ends, and `make-certs.sh` refuses to make one. Otherwise do all the steps.

**1. The new CA beside the old one**, in the trust file of every machine, also of [the machines with more workers](#adding-workers), of your
producers, of your [load balancers](#load-balancers) and of the clients that reach the APIs directly. Copy `pki-2029/ca.pem` to each one as `ca-new.pem`, then:

```bash
cat /etc/patternstudio/certs/ca.pem ca-new.pem > ca-both.pem
sudo cp ca-both.pem /etc/patternstudio/certs/ca.pem
```

Restart everything in turn, as above, and the producers and load balancers. Nothing changes yet: every broker still has its old certificate.

**2. New certificates, broker by broker.** On one machine, with `pki-2029/node1` copied there:

```bash
sudo cp node1/node.crt node1/node.key /etc/patternstudio/certs/
ha restart kafka      # then wait as above
```

Its worker shows about 825 days for `/certs/node.crt` at once. Then the next machine. Workers and APIs need no restart in this step.

**3. Clients with a certificate of their own** (`ssl.certificate.location`) get theirs now. Those of this setup log in with a password and have
none.

**4. The old CA out.** Put `ca-new.pem` alone in every trust file, and restart everything in turn once more, as in step 1:

```bash
sudo cp ca-new.pem /etc/patternstudio/certs/ca.pem
```

From now on an old certificate is refused. A broker that still has one does not start, because its `ca.pem` no longer holds the CA that
signed it (see the table below). Were the old CA still in its `ca.pem`, it would start, and the clients would refuse it: `certificate verify
failed`. The metric shows about 3650 days for
`/certs/ca.pem`. Keep `pki-2029/ca.key` as you kept the old one, which you no longer need.

**The order matters.** A broker that shows a new certificate before every client and every other broker trusts the new CA is refused by them:
`certificate verify failed`. Go back to step 1 for those that do not trust it yet. And Kafka does not start if its own `node.crt` is not signed by a
CA in its `ca.pem`: so step 4 only after step 2 on every machine.

`ha restart worker` restarts all workers of the machine at once; with `--scale worker=2` restart them one by one with `docker restart`.

### The certificates of the APIs

They come from the API CA (or from a public CA), which no broker and no Kafka client uses, so they are renewed on their own, in the same
way: with the API CA that you have, `deploy/ha/make-certs.sh api api-pki node1-2029 192.168.1.11` and the others (new names, nothing is
overwritten); then on each machine in turn `sudo cp node1-2029/api.crt node1-2029/api.key /etc/patternstudio/certs/` and `ha restart api`.
The API reads them only when it starts. For a new API CA, first put the new `api-ca.pem` beside the old one in the trust files of your
clients and load balancers, then the new certificates, then the old CA out: steps 1, 2 and 4 above, for the clients of the API only.

### Already expired

Once the certificates of the brokers have expired, a broker that restarts does not start again (`check-node` refuses it), and the others
refuse new connections to brokers with an expired certificate anyway. The steps above, which restart one broker at a time and wait, do not
work then. Instead, **on each machine at once**, with the files of step 0:

```bash
cat /etc/patternstudio/certs/ca.pem ca-new.pem > ca-both.pem
sudo cp ca-both.pem /etc/patternstudio/certs/ca.pem                 # step 1: both CAs
sudo cp node1/node.crt node1/node.key /etc/patternstudio/certs/    # step 2: its new certificate
ha restart kafka
```

**Kafka is not available until two brokers are back**: events sent meanwhile are refused or wait in the producers. When all three are
`healthy` and the command for under-replicated partitions prints nothing, restart the workers and the APIs in turn, as above, and the producers.
Do step 4 later, as usual. If only the certificates of the brokers have expired and the CA has not, the new ones can come from the same CA (see
step 0): then `ca.pem` stays as it is.

## All machines lose power

Kafka confirms an event when two brokers have it in memory; the operating system writes it to the disk some time later. If one machine loses power, the others
still have it. If **all** lose power in the same moment, the last moments before that can be lost, although they were confirmed. A small UPS for
one of the machines avoids it.

When the power is back, everything starts by itself, if you allowed [an address that comes later](#the-address-after-a-power-cut): Docker waits for the clock (with `wait-for-time.conf`), Kafka checks the clock again, and the cluster works as soon as
two machines are up. Workers and APIs that start earlier end with code 1 after about a minute and are started again; that is normal. Look at
`ha ps` on each machine afterwards.

If a machine does not come back, see [Replacing a machine](#replacing-a-machine).

## When something does not start

`healthy` for Kafka means that it has joined the cluster once since it started, and listens. A broker that is cut off from the others later still says `healthy`; the command
for under-replicated partitions in [Everyday commands](#everyday-commands), run on another machine, shows it.

`ha logs kafka`, `ha logs worker`, `ha logs api`. What they say, and why:

| The log says | Reason |
|---|---|
| `check-node: ERROR: /certs/node.key cannot be read by user 10001` | the key belongs to somebody else: `sudo chown 10001 /etc/patternstudio/certs/node.key` |
| `/certs/api.key cannot be read: Permission denied (user 10001); it belongs to user ...` (the API) | the key of the API belongs to somebody else: `sudo chown 10001 /etc/patternstudio/certs/api.key` |
| `--metrics-token-file /certs/metrics.token cannot be read`, and the worker ends with code 2 | the same for the token of the metrics: `sudo chown 10001 /etc/patternstudio/certs/metrics.token` |
| `--metrics-host 0.0.0.0 is reachable from other machines`, and the worker ends with code 2 | a worker started by hand with the options of 2.1: add `--metrics-token-file` ([Metrics](runtime.md#metrics)) |
| `check-node: ERROR: ... is this the env file of another machine?` | `PATTERNSTUDIO_NODE` and `PATTERNSTUDIO_HOST` do not fit together |
| `check-node: ERROR: /var/lib/kafka/data cannot be written by user 10001` | the same for the directory in `PATTERNSTUDIO_KAFKA_DATA` |
| `check-node: waiting: the clock of this machine is not synchronised` | [Clocks](#clocks) |
| `PKIX path validation failed` ... `Path does not chain with any of the trust anchors`, and Kafka ends | `node.crt` is not signed by a CA in `ca.pem` of the same machine: [Renewing the certificates](#renewing-the-certificates), step 4 came too early, or the files are of another node |
| `check-node: ERROR: a certificate in /certs/node.crt expired on ...` | [Renewing the certificates](#renewing-the-certificates); a warning names the file 30 days before |
| `Authentication failed` | the password of the user is not the one that the brokers know. The line `connecting to Kafka at ... as the user ...` above it names the user. All env files must come from the same run of `new-cluster.sh` |
| `certificate verify failed` | `ca.pem` is of another CA, or the address is not one of those in the certificate: `openssl x509 -in node.crt -noout -ext subjectAltName`. During a renewal: [the order](#renewing-the-certificates) |
| `no permission`, `AUTHORIZATION_FAILED` | step 2 of the [first start](#first-start) was not done |
| `rules topic 'patternstudio.rules' unavailable` | the same, or fewer than two machines run Kafka |
| `cannot assign requested address`, from `ha up` or `docker inspect` | [The address after a power cut](#the-address-after-a-power-cut). `ha up -d` starts it once the address is there |
| timeouts or `No route to host` for the address of one machine, from the other two and from itself, though its Kafka runs | `PATTERNSTUDIO_BIND_ADDRESS` is not an address of that machine. With `ip_nonlocal_bind` Docker does not complain: compare it with `ip -4 addr` |
| timeouts to the address of the machine itself, while the other two answer | [The firewall](#the-firewall), rule 2 |
| `is Denied` in the log of Kafka | a client asked for something that its user may not do; the line names the user |
| `error: /certs/api.key ...` or `error: the key in /certs/api.key does not match the certificate in /certs/api.crt`, and the API ends with code 1 | the API cannot serve TLS with these files; the message names the file. The key and the certificate of one API belong together: copy both |
| `init` says `only 2 of 3 brokers answer` | Kafka does not run on one machine, or a firewall closes 9094 or 9093 |
