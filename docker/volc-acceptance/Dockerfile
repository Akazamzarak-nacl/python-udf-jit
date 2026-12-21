# syntax=docker/dockerfile:1
# Runtime image for the FineWeb text pipeline with the software versions of the acceptance
# document (volc_operator_sim, deploy/benchmark_env_pins.yml): Python 3.11.18, Daft 0.7.2,
# Ray 2.48.0, pylance 8.0.1. The image carries the runtime and the bootstrap entry of
# python-udf-jit only. The pipeline repository, the input data, the models and the
# python-udf-jit checkout are mounted when the container starts; see
# docs/operations/unified-entry-acceleration-quickstart.md.
#
# Build: bash docker/volc-acceptance/build.sh [image tag]
FROM quay.io/openeuler/openeuler:24.03-lts-sp3

# Python 3.11.18 as a self-contained interpreter build. The digest is the one the GitHub
# release page publishes for this asset, so a download through a mirror can be checked.
ARG PBS_URL=https://github.com/astral-sh/python-build-standalone/releases/download/20261215/cpython-3.11.18+20261215-aarch64-unknown-linux-gnu-install_only.tar.gz
ARG PBS_SHA256=5600ee81f8844e91c346836cacb9bfd25fb049a1c7c39441388cb3db1040f442
ARG PIP_INDEX=https://pypi.org/simple
ARG TORCH_INDEX=https://download.pytorch.org/whl/cpu
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# Tools and libraries: the shell tools the pipeline calls, a C and C++ toolchain with the
# headers that the two source builds below need, and the X11 and OpenGL libraries that
# opencv-python loads.
RUN dnf -y --setopt=timeout=30 --setopt=retries=3 install \
        findutils which git tar gzip xz bzip2 util-linux procps-ng hostname \
        gcc gcc-c++ make cmake libgomp libstdc++ libstdc++-devel libatomic \
        eigen3-devel boost-devel zlib-devel bzip2-devel xz-devel \
        mesa-libGL libX11 libXext libSM libICE libxcb \
    && dnf clean all \
    && rm -rf /var/cache/dnf

RUN curl -fsSL --retry 5 --retry-delay 3 -o /tmp/python.tar.gz "$PBS_URL" \
    && echo "$PBS_SHA256  /tmp/python.tar.gz" | sha256sum --check - \
    && mkdir -p /opt/python311 \
    && tar -xzf /tmp/python.tar.gz -C /opt/python311 --strip-components=1 \
    && rm /tmp/python.tar.gz
ENV PATH=/opt/python311/bin:$PATH

COPY requirements.txt /opt/volc-requirements.txt
# This interpreter build names clang as its default compiler; the toolchain here is gcc.
RUN python -m pip install --no-cache-dir --index-url "$PIP_INDEX" "pip==25.3" "setuptools==81.0.0" wheel \
    && python -m pip install --no-cache-dir --index-url "$TORCH_INDEX" --extra-index-url "$PIP_INDEX" "torch==2.12.0+cpu" \
    && python -m pip install --no-cache-dir --no-deps --index-url "$PIP_INDEX" -r /opt/volc-requirements.txt \
    && CC=gcc CXX=g++ python -m pip install --no-cache-dir --no-build-isolation --index-url "$PIP_INDEX" "fasttext==0.9.3" "kenlm==0.3.0"

# The bootstrap of python-udf-jit, as the experiment image installs it. It only acts when
# python_udf_jit is importable, which is the case when the checkout is on PYTHONPATH.
RUN printf '%s\n' 'import importlib.util as _u; _u.find_spec("python_udf_jit") is not None and __import__("python_udf_jit.bootstrap", fromlist=["bootstrap_from_environment"]).bootstrap_from_environment()' \
        > "$(python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')/python-udf-jit-bootstrap.pth"

WORKDIR /opt/volc_operator_sim
CMD ["sleep", "infinity"]
