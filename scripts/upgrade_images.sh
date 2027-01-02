#!/usr/bin/env bash
# The images of the releases to upgrade from, and of this working tree, for an upgrade on one computer:
# tests/integration/test_upgrade_from_2_0.py (2.0.0 to 2.1.0), tests/integration/test_upgrade_from_2_1.py (2.1.0
# to this tree), or the steps of docs/high-availability.md, "Upgrade from 2.0" and "Upgrade from 2.1", by hand.
#
#   scripts/upgrade_images.sh PREFIX [VERSION ...]
#
# VERSION is 2.0.0, 2.1.0 or tree; all three without one. 2.0.0 and 2.1.0 were never published to a registry, so
# their images are built from the tags v2.0.0 and v2.1.0: the files of the tag go to a new directory with
# `git archive`, and this working tree is not touched. The images get local names only, and nothing is pushed:
#
#   PREFIX-runtime:2.0.0  PREFIX-api:2.0.0   from the tag v2.0.0
#   PREFIX-runtime:2.1.0  PREFIX-api:2.1.0   from the tag v2.1.0
#   PREFIX-runtime:tree   PREFIX-api:tree    from this working tree (3.0)
#
# With PATTERNSTUDIO_UPGRADE_WHEELS=DIR it also builds the wheel of each tag that it builds images of into DIR
# (patternstudio-2.1.0-py3-none-any.whl, ...), with the Python of PYTHON (python3 by default) and without the
# packages it needs: the one server of the upgrade (docs/api.md, "One server") and tests/integration/test_open_2_x_files.py.
#
# Remove the images with `docker image rm` when they are no longer needed. The builds download the base image (pinned
# by digest) and the Python packages, as `docker build` does for every image.
set -euo pipefail

[ $# -ge 1 ] || { sed -n '6s/^# *//p' "$0" >&2; exit 2; }
prefix=$1
shift
versions=("$@")
[ ${#versions[@]} -gt 0 ] || versions=(2.0.0 2.1.0 tree)
repo=$(cd "$(dirname "$0")/.." && pwd)
wheels=${PATTERNSTUDIO_UPGRADE_WHEELS:-}
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

build() {  # IMAGE CONTEXT DOCKERFILE
  docker build -q -t "$1" -f "$2/$3" "$2" > /dev/null
  echo "$1"
}

for version in "${versions[@]}"; do
  case $version in
    tree)
      build "$prefix-runtime:tree" "$repo" Dockerfile.runtime
      build "$prefix-api:tree" "$repo" Dockerfile.api
      continue
      ;;
    2.0.0 | 2.1.0) ;;
    *) echo "error: no version $version: 2.0.0, 2.1.0 or tree" >&2; exit 2 ;;
  esac
  tag=v$version
  git -C "$repo" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null || {
    echo "error: no tag $tag in $repo (git fetch --tags)" >&2
    exit 2
  }
  source=$scratch/$version
  mkdir -p "$source"
  # only what the two Dockerfiles and the wheel take
  git -C "$repo" archive "$tag" .dockerignore Dockerfile.runtime Dockerfile.api pyproject.toml README.md LICENSE \
    patternstudio | tar -x -C "$source"
  build "$prefix-runtime:$version" "$source" Dockerfile.runtime
  build "$prefix-api:$version" "$source" Dockerfile.api
  if [ -n "$wheels" ]; then
    mkdir -p "$wheels"
    python=${PYTHON:-python3}
    isolation=()  # offline when the build backend is there already
    "$python" -c "import hatchling" 2> /dev/null && isolation=(--no-build-isolation)
    # as written: in bash before 4.4 (macOS) "set -u" takes an empty array for an unset variable
    "$python" -m pip wheel -q --no-deps ${isolation[@]+"${isolation[@]}"} -w "$wheels" "$source" > /dev/null
    echo "$wheels/patternstudio-$version-py3-none-any.whl"
  fi
done
