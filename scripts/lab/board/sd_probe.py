"""The SD card of a board: fsync latency of 4 KiB writes, and the bytes the card wrote over a while.

    python3 - FOLDER COUNT SECONDS < sd_probe.py      # as programme.py runs it, on the board itself

Prints ``KEY=VALUE`` lines. Runs on the Python of the board (3.10 or newer), with nothing else.
"""

import os
import statistics
import subprocess
import sys
import time


def _disk(folder: str) -> str:
    source = subprocess.run(
        ["findmnt", "-no", "SOURCE", "--target", folder], capture_output=True, text=True, check=True
    ).stdout.strip()
    parent = subprocess.run(
        ["lsblk", "-no", "PKNAME", source], capture_output=True, text=True, check=False
    ).stdout.split()
    return parent[0] if parent else os.path.basename(source)


def _written(disk: str) -> int:
    with open(f"/sys/block/{disk}/stat") as stat:
        return int(stat.read().split()[6]) * 512  # sectors written


def main() -> None:
    folder, count, seconds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    os.makedirs(folder, exist_ok=True)
    disk = _disk(folder)
    print(f"disk={disk}")
    for name in ("type", "name", "manfid", "oemid", "date"):
        try:
            with open(f"/sys/block/{disk}/device/{name}") as value:
                print(f"card_{name}={value.read().strip()}")
        except OSError:
            pass
    with open(f"/sys/block/{disk}/size") as size:
        print(f"disk_bytes={int(size.read()) * 512}")
    path = os.path.join(folder, "fsync-probe")
    took = []
    block = os.urandom(4096)
    with open(path, "wb") as out:
        for _ in range(count):
            start = time.perf_counter()
            out.write(block)
            out.flush()
            os.fsync(out.fileno())
            took.append((time.perf_counter() - start) * 1000)
    os.remove(path)
    took.sort()
    print(f"fsync_count={count}")
    print(f"fsync_p50_ms={statistics.median(took):.2f}")
    print(f"fsync_p99_ms={took[max(0, int(len(took) * 0.99) - 1)]:.2f}")
    print(f"fsync_max_ms={took[-1]:.2f}")
    before = _written(disk)
    time.sleep(seconds)
    after = _written(disk)
    print(f"sample_s={seconds}")
    print(f"written_bytes_per_hour={int((after - before) * 3600 / seconds)}")


if __name__ == "__main__":
    main()
