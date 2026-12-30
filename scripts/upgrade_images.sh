#!/usr/bin/env bash
# The images of PatternStudio 2.0.0 and of this working tree, for an upgrade on one computer:
# tests/integration/test_upgrade_from_2_0.py, or the steps of docs/high-availability.md, "Upgrade from 2.0", by hand.
#
#   scripts/upgrade_images.sh [PREFIX]
#
# 2.0.0 was never published to a registry, so its images are built from the tag v2.0.0 (PATTERNSTUDIO_OLD_TAG): the files
# of the tag go to a new directory with `git archive`, and this working tree is not touched. The images get local names
# only, and nothing is pushed:
#
#   PREFIX-runtime:2.0.0  PREFIX-api:2.0.0   from the tag
#   PREFIX-runtime:2.1    PREFIX-api:2.1     from this working tree
#
# PREFIX is patternstudio-upgrade by default. Remove them with `docker image rm` when they are no longer needed. The
# builds download the base image (pinned by digest) and the Python packages, as `docker build` does for every image.
set -euo pipefail

prefix=${1:-patternstudio-upgrade}
tag=${PATTERNSTUDIO_OLD_TAG:-v2.0.0}
repo=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

git -C "$repo" rev-parse --verify --quiet "refs/tags/$tag" > /dev/null || {
  echo "error: no tag $tag in $repo (git fetch --tags)" >&2
  exit 2
}
# only what the two Dockerfiles copy
git -C "$repo" archive "$tag" .dockerignore Dockerfile.runtime Dockerfile.api pyproject.toml README.md LICENSE \
  patternstudio | tar -x -C "$scratch"

build() {  # IMAGE CONTEXT DOCKERFILE
  docker build -q -t "$1" -f "$2/$3" "$2" > /dev/null
  echo "$1"
}
build "$prefix-runtime:2.0.0" "$scratch" Dockerfile.runtime
build "$prefix-api:2.0.0" "$scratch" Dockerfile.api
build "$prefix-runtime:2.1" "$repo" Dockerfile.runtime
build "$prefix-api:2.1" "$repo" Dockerfile.api
