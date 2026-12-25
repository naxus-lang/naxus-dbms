#!/bin/sh
# Dedicated local arm64 guest for bulk/. Run from the DBMS checkout.
set -eu
cd "$(dirname "$0")"
vm="$PWD/../.work/ubuntu"
image=noble-server-cloudimg-arm64.img
pg=postgresql-19.0.tar.bz2
port=22429
umask 077

remote() {
    ssh -o IdentitiesOnly=yes -o UserKnownHostsFile="$vm/known_hosts" \
        -o StrictHostKeyChecking=accept-new -o ConnectTimeout=6 \
        -p "$port" -i "$vm/id" ubuntu@127.0.0.1 "$@"
}

stop_vm() {
    remote 'sudo shutdown -h now'
    i=0
    while [ -f "$vm/vm.pid" ]; do
        i=$((i+1))
        [ "$i" -lt 90 ] || exit 1
        sleep 1
    done
}

case "${1:-}" in
  create)
    mkdir -p ../.work
    mkdir "$vm"  # never replace an existing disk or SSH identity
    cd "$vm"
    url=https://cloud-images.ubuntu.com/noble/current
    curl -fsSL "$url/SHA256SUMS" -o sums
    awk -v image="$image" '$2==image || $2=="*"image' sums >SHA256SUMS
    test -s SHA256SUMS
    curl -fsSL "$url/$image" -o "$image"
    shasum -a 256 -c SHA256SUMS
    ssh-keygen -q -t ed25519 -N '' -f id
    mkdir seed
    printf 'instance-id: nx-m29-01\nlocal-hostname: nx-m29\n' >seed/meta-data
    printf '#cloud-config\nssh_pwauth: false\nssh_authorized_keys:\n  - %s\ngrowpart:\n  mode: auto\n  devices: ["/"]\nresize_rootfs: true\n' "$(cat id.pub)" >seed/user-data
    hdiutil makehybrid -o seed.iso -iso -joliet -default-volume-name cidata seed
    qemu-img create -f qcow2 -b "$image" -F qcow2 vm.qcow2 64G
    ;;
  start|trim)
    cd "$vm"
    # The benchmark keeps the original QEMU storage settings.
    extra=
    if [ "$1" = trim ]; then extra=,discard=unmap; fi
    qemu-system-aarch64 -machine virt,accel=hvf,highmem=on -cpu host -smp 4 -m 8192 \
        -bios "$(brew --prefix)/share/qemu/edk2-aarch64-code.fd" \
        -drive "file=vm.qcow2,if=virtio,format=qcow2,cache=none$extra" \
        -drive file=seed.iso,format=raw,if=virtio,readonly=on \
        -nic "user,model=virtio-net-pci,hostfwd=tcp:127.0.0.1:$port-:22" \
        -display none -serial file:boot.log -pidfile vm.pid -daemonize
    i=0
    until remote 'cloud-init status --wait && uname -a' 2>ssh.log; do
        i=$((i+1))
        [ "$i" -lt 45 ] || { cat ssh.log; exit 1; }
        sleep 2
    done
    if [ "$1" = trim ]; then
        remote 'sudo fstrim -v /'
        stop_vm
    fi
    ;;
  setup)
    cd "$vm"
    remote 'sudo apt-get update && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y clang build-essential bison flex zlib1g-dev libicu-dev pkg-config bzip2'
    curl -fsSL "https://ftp.postgresql.org/pub/source/v19.0/$pg" -o "$pg"
    echo "a89fd70efbad6a08c7dbed8d4872e3af30170d9e5ca9dc7906523be95b4e692d  $pg" | shasum -a 256 -c -
    remote 'set -e; tar xjf -; cd postgresql-19.0; ./configure --without-readline --prefix="$HOME/pg19"; make -j4; make install' <"$pg"
    ;;
  build)
    ../.work/layout312/bin/python -B build.py ../.work/sdk
    mkdir -p out/linux
    cp .naxus/cache/self/main.ll out/linux/main.ll
    export COPYFILE_DISABLE=1
    tar --no-xattrs -cf "$vm/build.tar" *.py *.h io.c linux-build.sh src out/linux/main.ll -C ../.work/sdk runtime
    remote 'set -e; mkdir -p bulk; cd bulk; tar xf -; sh linux-build.sh; sh linux-build.sh out/linux/main.ll runtime faults' <"$vm/build.tar"
    remote 'mkdir -p codec; cat >codec/check.py' <../codec/check.py
    ;;
  test)
    remote 'set -e; cd bulk; for t in bulk edits managed compact linux transactions; do python3 -B check_$t.py; done'
    ;;
  measure)
    remote 'cd bulk && PATH=$HOME/pg19/bin:$PATH python3 -Bu platform_probe.py measure'
    remote 'cd bulk && tar cf - out/platform/Linux-*.json' >"$vm/results.tar"
    tar xf "$vm/results.tar"
    ;;
  ssh) shift; remote "$@" ;;
  stop) stop_vm
    ;;
  *) echo 'usage: sh ubuntu-vm.sh create|start|setup|build|test|measure|ssh|stop|trim' >&2; exit 2 ;;
esac
