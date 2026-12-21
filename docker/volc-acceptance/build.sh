#!/usr/bin/env bash
# Build the runtime image of the FineWeb text pipeline.
#
# usage: bash docker/volc-acceptance/build.sh [image tag]
#   image tag      default python-udf-jit-volc:acc311
# Environment variables that override the defaults of the Dockerfile:
#   PBS_URL        download location of the Python 3.11.18 build (the digest is checked)
#   PIP_INDEX      package index; a mirror close to the machine is faster
#   TORCH_INDEX    index of the CPU build of torch
#   DOCKER_NETWORK network of the build container; "host" where Docker's bridge network
#                  has no internet access (it is the case on some shared servers)
set -euo pipefail

cd "$(dirname "$0")"
tag="${1:-python-udf-jit-volc:acc311}"
network="${DOCKER_NETWORK:-default}"

build_args=()
for name in PBS_URL PIP_INDEX TORCH_INDEX; do
    if [[ -n "${!name:-}" ]]; then
        build_args+=(--build-arg "$name=${!name}")
    fi
done

docker build --network "$network" "${build_args[@]}" -t "$tag" .
echo "built $tag"
docker run --rm --network none --entrypoint python "$tag" -c \
    'import sys, daft, ray, lance, pyarrow, numpy, fasttext, kenlm, data_juicer; print("python", sys.version.split()[0], "daft", daft.__version__, "ray", ray.__version__, "pylance", lance.__version__, "pyarrow", pyarrow.__version__, "numpy", numpy.__version__)'
