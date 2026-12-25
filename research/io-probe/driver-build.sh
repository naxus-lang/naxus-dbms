#!/bin/sh
# Run in io-probe on macOS or a disposable copy in the Linux container.
set -eu
mkdir -p out
if [ "$(uname -s)" = Darwin ]; then
  cc=/usr/bin/cc
else
  cc=clang
fi
"$cc" --version | head -1
go version
rustc --version
"$cc" -O3 -Wall -Wextra -Werror -c kernel.c -o out/kernel.o
"$cc" -O3 driver.c out/kernel.o -o out/c
"$cc" -O0 driver.c kernel.c -o out/c-debug
rustc -O -C link-arg="$PWD/out/kernel.o" driver.rs -o out/rust
ar rcs out/libprobe.a out/kernel.o
CGO_ENABLED=1 CC="$cc" CGO_LDFLAGS="-L$PWD/out -lprobe" go build -a -o out/go driver.go
if [ "$(uname -s)" = Darwin ]; then
  ../../.work/sdk/bin/naxus build --link "$PWD/out/kernel.o"
  ../../.work/sdk/bin/naxus build --release --link "$PWD/out/kernel.o"
  cp out/debug/io-probe out/naxus-debug
  cp out/release/io-probe out/naxus
  cp .naxus/cache/self/main.ll out/driver.ll
else
  # Native scalar loop IR from the same SDK. No runtime allocation or
  # platform calls except the probe and fatal error reporting.
  "$cc" -O3 out/driver.ll linux-error.c out/kernel.o -o out/naxus
  "$cc" -O0 out/driver.ll linux-error.c out/kernel.o -o out/naxus-debug
fi
