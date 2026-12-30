# Lab machines

`remote.py` runs commands and integration tests on the physical machines of the lab over SSH, from
the machine that holds the repository. It needs `paramiko`, best in a virtual environment:

```bash
python -m venv .venv-lab && .venv-lab/bin/pip install -r scripts/lab/requirements.txt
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

Nothing printed, returned or written to `.superpowers/lab/` holds an address, user or password of
the inventory: all output passes through `redact`, which also hides IPv4 addresses other than
loopback. The first host key of each node is kept in `.superpowers/lab/known_hosts` under its lab
name; a different key later is refused before any password is sent. If a machine was really
reinstalled, delete its line there.

## Commands

```bash
python scripts/lab/remote.py facts                  # every node, into .superpowers/lab/facts.json
python scripts/lab/remote.py sync node2             # the source, as git ls-files lists it
python scripts/lab/remote.py run node2 -- docker ps
python scripts/lab/remote.py test tests/integration/test_cluster_faults.py --node node1
python scripts/lab/remote.py down node1
```

- **facts**: model, system, kernel, page size, processors, memory, swap, free disk, the kind of
  disk that holds Docker's data, versions of Docker and Compose, and whether `timedatectl` says the
  clock is synchronised.
- **sync** replaces `~/patternstudio-lab/runner/src` on the machine with the files of
  `git ls-files`, new files that are not ignored included. Ignored files, such as `devices.json`
  and `.env`, never go.
- **run** runs a command in that folder. Standard output and error come back together; a command
  that prints nothing for `--timeout` seconds (default 3600) fails.
- **test** syncs, builds the image of `Dockerfile.tests` (the development dependencies and a
  `docker` command line that uses the machine's daemon), starts the three brokers of
  `tests/integration/docker-compose.three.yml` if they are not running, and runs
  `pytest -m integration FILE` with the settings of the `integration` job of CI. The source is
  mounted on its own path, so that Compose files that a test starts find their files. Tests that
  need the history of git (the workers of 2.0 from the tag `v2.0.0`) do not work there: the folder
  has no `.git`.
- **down** removes the containers, networks and volumes with the label `patternstudio-lab=1`, and
  nothing else.

## Rules on the machines

Everything goes under `~/patternstudio-lab/runner`, a folder that `remote.py` made and marks; if a
folder of that name exists without the mark, it refuses to touch it. Containers, networks and
images that it starts carry the label `patternstudio-lab=1`. Nothing needs `sudo`, and no setting
of the system, the kernel, the firewall or the clock is changed.

## The arm64 checks

`arm64_check.sh` proves on one machine the two assumptions V1 and V6 of the design of 2.1:

```bash
python scripts/lab/remote.py sync node1
python scripts/lab/remote.py run node1 -- sh scripts/lab/arm64_check.sh kafka build
```

- **kafka**: the Kafka image pinned in `docker-compose.cluster.yml` starts, creates a topic, and
  1000 records are written and read back, each once (their sum is 500500).
- **build**: `Dockerfile.runtime` and `Dockerfile.api` are built natively without cache, then
  `import confluent_kafka, pydantic_core` runs in both. Packages built from source instead of from a
  wheel are listed. The two images are removed afterwards.

It refuses to start with less than `NEED_GB` (default 6) GB free for Docker. Results are
`KEY=VALUE` lines; logs of the builds and of the read go to `~/patternstudio-lab/runner/`.
