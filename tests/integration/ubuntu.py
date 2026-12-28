"""Run Linux regressions on a disposable child of the stopped DBMS test guest."""
import os
from pathlib import Path
import socket
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from tests.integration import restore_vm
from tools.build.build import ROOT

LINUX = ("integration.check_bulk", "integration.check_edits", "integration.check_managed",
         "recovery.check_compact", "integration.check_linux", "concurrency.check_transactions")
GUEST_TESTS = (*LINUX, restore_vm.MODULE.removeprefix("tests."))


def image():
    common = sp.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
                             text=True).strip()
    default = ROOT/".work/ubuntu"
    if not default.exists():
        default = Path(common).parent/".work/ubuntu"
    base = Path(os.environ.get("NX_DBMS_TEST_VM", default)).resolve()
    for name in ("vm.qcow2", "seed.iso", "id", "known_hosts"):
        if not (base/name).is_file():
            raise FileNotFoundError(f"missing {base/name} (see tools/build/ubuntu-vm.sh)")
    if (base/"vm.pid").exists() or sp.run(["lsof", base/"vm.qcow2"]).returncode != 1:
        raise RuntimeError("the DBMS test guest must be stopped")
    return base


def run(base, work):
    # The parent stays read-only. Never connect to the normal guest port.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    if port == 22429:
        raise RuntimeError("reserved port")
    sp.run(["qemu-img", "create", "-f", "qcow2", "-F", "qcow2", "-b", base/"vm.qcow2",
            "test.qcow2"], cwd=work, check=True)
    ssh = ["ssh", "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
           "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no", "-o", "ConnectTimeout=5",
           "-o", f"UserKnownHostsFile={base}/known_hosts", "-o", "HostKeyAlias=[127.0.0.1]:22429",
           "-p", str(port), "-i", base/"id", "ubuntu@127.0.0.1"]
    vm = sp.Popen(["qemu-system-aarch64", "-machine", "virt,accel=hvf,highmem=on",
                   "-cpu", "host", "-smp", "4", "-m", "4096",
                   "-bios", "/opt/homebrew/share/qemu/edk2-aarch64-code.fd",
                   "-drive", "file=test.qcow2,if=virtio,format=qcow2,cache=none",
                   "-drive", f"file={base}/seed.iso,format=raw,if=virtio,readonly=on",
                   "-nic", f"user,model=virtio-net-pci,restrict=on,hostfwd=tcp:127.0.0.1:{port}-:22",
                   "-display", "none", "-serial", "file:boot.log", "-monitor", "none"], cwd=work)

    def remote(command, **kwargs):
        if vm.poll() is not None:
            raise RuntimeError("test guest exited")
        return sp.run([*ssh, command], check=True, timeout=180, **kwargs)

    try:
        for attempt in range(30):
            try:
                remote("uname -srm", stderr=sp.PIPE)
                break
            except sp.CalledProcessError as exc:
                if attempt == 29:
                    raise RuntimeError(exc.stderr) from exc
                time.sleep(2)
        files = sp.check_output([
            "tar", "--no-xattrs", "-cf", "-", "naxus.toml", "src", "examples", "tools/build", "tests",
            "benchmarks/workloads", "benchmarks/datasets", "benchmarks/__init__.py", "research/__init__.py",
            "research/codec/check.py", "research/storage", "research/wal", "research/experiments",
            "research/cache", "tools/__init__.py", "tools/reporting", "tools/profiling",
            ".naxus/cache/self/main.ll", "-C", ".work/sdk", "runtime"])
        prefix = "set -eu; umask 077; cd /tmp/dbms-check; "
        remote("mkdir -m 700 /tmp/dbms-check && (" + prefix + "tar xf -; "
               "sh tools/build/linux-build.sh .naxus/cache/self/main.ll; "
               "sh tools/build/linux-build.sh .naxus/cache/self/main.ll runtime faults)", input=files)
        failed = []
        for module in LINUX:
            try:
                remote(prefix + "python3 -B -m tests." + module)
                print("PASS", module, flush=True)
            except sp.CalledProcessError:
                print("FAIL", module, flush=True)
                failed.append(module)
        restore_vm.run(remote)
        print("PASS", restore_vm.MODULE, flush=True)
        if failed:
            raise RuntimeError(failed)
    finally:
        vm.terminate()
        try:
            vm.wait(timeout=15)
        except sp.TimeoutExpired:
            vm.kill()
            vm.wait()


if __name__ == "__main__":
    os.environ["COPYFILE_DISABLE"] = "1"
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        run(image(), Path(tmp))
