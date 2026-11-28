#!/usr/bin/env bash
# Release "prepare" step, invoked by @semantic-release/exec with the new version.
# Builds the static binaries for the release into dist/ with SHA256SUMS;
# @semantic-release/github then uploads dist/* to the GitHub release.
set -euo pipefail

VER="${1:?usage: release-build.sh <version-tag>}" # e.g. v0.2.0
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

rm -rf dist
mkdir -p dist
for arch in amd64 arm64; do
  for cmd in agy-acp-muzzle acp-smoke; do
    GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X main.version=${VER}" \
      -o "dist/${cmd}-linux-${arch}" "./cmd/${cmd}"
  done
done
(cd dist && sha256sum -- * >SHA256SUMS)
cat dist/SHA256SUMS
