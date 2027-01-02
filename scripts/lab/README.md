# Lab machines

`remote.py` runs commands and integration tests on the physical machines of the lab over SSH, from
the machine that holds the repository. It needs `paramiko`, best in a virtual environment (names
that begin with `.venv` are ignored by git, so it is never synced):

```bash
python -m venv .venv-lab && .venv-lab/bin/pip install -r scripts/lab/requirements.txt   # Linux, macOS
python -m venv .venv-lab; .venv-lab\Scripts\pip install -r scripts\lab\requirements.txt  # Windows
```

## Inventory

The machines come from `devices.json` at the root of the repository, or from the file named by
`PATTERNSTUDIO_LAB_INVENTORY`. Both stay out of git and out of every image:

```json
{"devices": [{"hostname": "...", "user": "...", "pass": "...", "soc": "BCM2712"}]}
```

The machines are only ever called by lab names. A device with a field `"lab": "node1"` (or
`"helper1"`, ...) gets that name. Without any such field, the Raspberry Pi 5 (`soc` BCM2712) is
`node1` and the Orange Pi 5 Plus (RK3588) are `node2` and `node3`, in the order of the inventory;
other devices are never contacted. `facts` records each board's model, so a wrong order shows.
Only the `hostname` (or `address`) of the inventory is tried: no `.local` or other name.

Nothing printed, returned or written to `.superpowers/lab/` holds an address, user or password of
the inventory: all output, errors and paramiko's own warnings pass through `redact`. It also hides
IPv4 and IPv6 addresses other than loopback, MAC addresses, the short form of each host name and
the name each board gives itself (`uname -n`, learned when connecting).

## Host keys

The first host key of each node is kept in `.superpowers/lab/known_hosts` under its lab name, and
its fingerprint is printed:

```text
node1: new host key ssh-ed25519 SHA256:..., kept in known_hosts. Compare it on the board: ...
```

Compare it once, on the board itself (at its screen, or over a connection you already trust):

```bash
ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
```

If they differ, delete the line in `known_hosts` and do not use that connection. A different key
later is refused before any password is sent. If a machine was really reinstalled, delete its line.

## Commands

```bash
python scripts/lab/remote.py facts                  # every node, into .superpowers/lab/facts.json
python scripts/lab/remote.py sync node2             # the files that git tracks
python scripts/lab/remote.py run node2 -- docker ps
python scripts/lab/remote.py run --timeout 60 node2 -- docker ps
python scripts/lab/remote.py test tests/integration/test_cluster_faults.py --node node1
python scripts/lab/remote.py down node1
```

- **facts**: model, system, kernel, page size, processors, memory, swap, free disk, the kind of
  disk that holds Docker's data, versions of Docker and Compose, and whether `timedatectl` says the
  clock is synchronised.
- **sync** replaces `~/patternstudio-lab/runner/src` on the machine with the files that git tracks
  (`git ls-files`) and that exist. Untracked files never go, ignored or not, nor links. A tracked
  file named `devices*`, `.env*` or `known_hosts`, or one that holds a password of the inventory,
  stops the sync before anything is sent.
- **run** runs a command in that folder, with a terminal. Standard output and error come back
  together, at the end. `--timeout` (before the node; default 3600 s) is the limit in all: the
  command is ended then (`timeout` on the machine, exit code 124) and killed 30 s later.
- **test** syncs, builds the image of `Dockerfile.tests` (the development dependencies and a
  `docker` command line that uses the machine's daemon), starts the three brokers of
  `tests/integration/docker-compose.three.yml` if they are not running, and runs
  `pytest -m integration FILE` with the settings of the `integration` job of CI, within
  `--timeout` (default 3 h). `--env KEY=VALUE`, repeated, adds the settings of another job, such
  as `--env PATTERNSTUDIO_HA=1` for `test_ha_stack.py`. `FILE` may be typed with backslashes, or as an absolute path inside
  the repository. The source is mounted on its own path, so that Compose files that a test starts
  find their files. Tests that need the history of git (the workers of 2.0 from the tag `v2.0.0`)
  do not work there: the folder has no `.git`.
- **down** removes the containers, networks, volumes and images with the label
  `patternstudio-lab=1` (the image of `test` stays, for the next run), and the networks and volumes
  that Compose made for a project all of whose containers had the label. Nothing else.

Ctrl-C here, a lost connection or the time limit ends the remote command too: closing its terminal
hangs it up. What it had started (brokers, stacks of a test) may still run; `down` removes it.

## Rules on the machines

Everything goes under `~/patternstudio-lab/runner`, a folder that `remote.py` made and marks; if a
folder of that name exists without the mark, it refuses to touch it. Nothing needs `sudo`, and no
setting of the system, the kernel, the firewall or the clock is changed.

What carries the label `patternstudio-lab=1`:

- the container and image of `test`, and the three brokers;
- under `test` (`PATTERNSTUDIO_LAB=1`, see `labels.py`): the containers, images, networks and
  volumes that `tests/integration/ha.py` makes, so the stacks of `test_ha_stack.py`,
  `test_ha_faults.py`, `test_certificate_renewal.py` and `test_move_to_three_brokers.py`; the load
  balancers of `test_load_balancers.py`; the containers of `test_certificate_files.py`. Every
  service of their Compose stacks gets the label through one more `-f` file.

Not labelled: the networks and volumes that Compose makes for those stacks by itself (`down`
finds them by their project), and a few short containers of other tests that start with `--rm`
and are removed by the test (`test_shared_topic.py`, `test_shared_writer.py`). After an
interrupted run, `docker ps -a` on the machine shows whether any of those is left.

## The programme of the boards (3.0)

`programme.py` runs the board programme of 3.0 on node1-3 only (it checks the model each board reports first), with
the inventory, connection and redaction of `remote.py`:

```bash
python scripts/lab/programme.py checks [--only facts,sd,images,native,regex,sharedkeys,state,snapshot,latency,compare]
python scripts/lab/programme.py install [--from STEP | --only STEP]   # 2.1.0 HA by its own guide
python scripts/lab/programme.py upgrade [--from STEP | --only STEP]   # to --commit (default HEAD) by the guide of 3.0
python scripts/lab/programme.py loss NODE --by network [--times N] [--dry-run]
python scripts/lab/programme.py report .superpowers/lab/<date>
```

- Code reaches a board as `git archive` of a commit (never the working tree), in `~/patternstudio-lab/ps3-lab/<dir>`
  with `.ps3-lab-commit`; images are built there. What it makes carries the prefix `ps3-lab-` (the Compose project
  `ps3-lab-ha`, the containers `ps3-lab-traffic` and `ps3-lab-receiver`, the images `ps3-lab-runtime` and `ps3-lab-api`)
  or lives in that folder. The guides' `/etc/patternstudio` is `~/patternstudio-lab/ps3-lab/etc`, and files of user
  10001 are made by a container instead of `sudo`. The controllers use port 19093 (`lab.yml`), as 9093 is taken on a
  board.
- The keys and env files of the cluster are made on this computer in `.superpowers/lab/ps3-lab/` (ignored by git), with
  the guides' own scripts (Git Bash on Windows). Their secrets are hidden in every output, as those of the inventory.
- Results go to `.superpowers/lab/<date>/`, one JSON file a check; `report` puts them together with the commit and the
  SD storage of each board (fsync latency, bytes written per hour).
- `loss --by network` is an `nft` table whose elements end after 5 minutes in the kernel and that holds only the
  other two boards with the lab's ports: SSH and the other services of a board are never cut. `--by power` is refused
  without `--owner-consent RUN_ID`, and the programme never cuts power itself.

## The arm64 checks

`arm64_check.sh` proves on one machine the two assumptions V1 and V6 of the design of 2.1:

```bash
python scripts/lab/remote.py sync node1
python scripts/lab/remote.py run node1 -- sh scripts/lab/arm64_check.sh kafka build
```

- **kafka**: the Kafka image pinned in `docker-compose.ha.yml` starts, creates a topic, and
  1000 records are written and read back, each once (their sum is 500500).
- **build**: `Dockerfile.runtime` and `Dockerfile.api` are built natively without cache, then
  `import confluent_kafka, pydantic_core` runs in both. Packages built from source instead of from a
  wheel are listed. The two images are removed afterwards.

It refuses to start with less than `NEED_GB` (default 6) GB free for Docker. Results are
`KEY=VALUE` lines; logs of the builds and of the read go to `~/patternstudio-lab/runner/`.
