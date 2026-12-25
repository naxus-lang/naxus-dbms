#!/bin/sh
# From the project root on Ubuntu arm64, with IR and runtime sources from the same SDK.
set -eu
ir=${1:-out/linux/main.ll}
rt=${2:-runtime}
dest=out
define=
case "${3:-normal}" in
  normal) ;;
  faults) dest=out/faults; define=-DNX_FAULTS ;;
  *) exit 2 ;;
esac
mkdir -p "$dest/release" "$dest/debug"
for profile in release debug; do
  opt=-O3
  if [ "$profile" = debug ]; then opt=-O0; fi
  clang "$opt" -c "$ir" -o "$dest/$profile"/main.o
  clang $define -std=c11 -D_GNU_SOURCE -O3 -Wall -Wextra -Werror -iquote . -c src/platform/common/io.c -o "$dest/$profile"/io.o
  clang -D_GNU_SOURCE -O3 -ffunction-sections -fdata-sections -Wl,--gc-sections \
    "$dest/$profile"/main.o "$dest/$profile"/io.o "$rt/naxus_core.c" "$rt/naxus_console.c" \
    "$rt/naxus_process.c" "$rt/naxus_memory.c" "$rt/naxus_list.c" \
    -lz -lm -pthread -o "$dest/$profile"/kv-bulk
done
