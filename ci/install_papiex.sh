#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
    echo "Usage: bash ci/install_papiex.sh PREFIX" >&2
    exit 2
fi
if [[ "$(uname -s)-$(uname -m)" != Linux-x86_64 ]]; then
    echo "This CI installer requires Linux x86-64; use conda to install papiex on other platforms." >&2
    exit 1
fi

workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT

curl --fail --location --retry 3 \
    https://github.com/mamba-org/micromamba-releases/releases/download/2.10.0-0/micromamba-linux-64 \
    --output "$workdir/micromamba"
printf '%s  %s\n' \
    701f39c06f8e6a670a0e186c8479b9e5c0502a2f0cda6cef65d83bdd2875e8bd \
    "$workdir/micromamba" | sha256sum --check
chmod +x "$workdir/micromamba"
MAMBA_ROOT_PREFIX="$workdir/root" "$workdir/micromamba" --no-rc create \
    --yes --prefix "$1" --channel conda-forge papiex=2.3.16
