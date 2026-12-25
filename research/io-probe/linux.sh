#!/bin/sh
# Run from the io-probe directory after the macOS build.
set -eu
docker build -t naxus-m29-wal-tools - <Dockerfile
mkdir -p out/host
docker run --rm --network none -v "$PWD:/src:ro" -v "$PWD/out/host:/host" \
  naxus-m29-wal-tools sh -ec '
    mkdir -p /work/out
    cd /work
    cp /src/*.c /src/driver.go /src/driver.rs /src/driver-build.sh /src/measure.py .
    cp /src/out/driver.ll out/
    sh driver-build.sh >&2
    uname -a >&2
    stat -f -c "%T" /work /host >&2
    python3 measure.py linux /work >/host/linux.csv
    python3 measure.py linux-bind /host >/host/linux-bind.csv
  '
