"""External probes for burst trials only. Times share mach_absolute_time with the engine."""
import ctypes as c
import fcntl
import os
from threading import Event, Thread
from time import monotonic_ns

lib = c.CDLL(None)
host = lib.mach_host_self()


def memory():
    # Darwin mach/vm_statistics.h, HOST_VM_INFO64 revision 1.
    buf = (c.c_uint64*64)()
    size = c.c_uint(128)
    if lib.host_statistics64(host,4,c.byref(buf),c.byref(size)) or size.value<32:
        raise RuntimeError("HOST_VM_INFO64")
    return dict(free=buf[0]&0xffffffff,pageins=buf[4],pageouts=buf[5],
                compress=buf[13],swapin=buf[14],swapout=buf[15])


class Watch:
    def __init__(self):
        self.done = Event()
        self.trace = dict(vm=[],base=[],tree=[])
        self.failed = []

    def loop(self,kind,path):
        try:
            with path.open("rb") as f:
                if kind=="base":
                    fcntl.fcntl(f,fcntl.F_NOCACHE,1)
                i = 0
                while True:
                    t = monotonic_ns()
                    if kind=="vm":
                        row = memory()
                    else:
                        # The base file is immutable, and independent of the
                        # DB file. The tree probe rereads the same 4 KiB.
                        pos = i*16384%(64*1024**2) if kind=="base" else 0
                        if len(os.pread(f.fileno(),4096,pos))!=4096:
                            raise RuntimeError("probe short read")
                        row = {}
                    self.trace[kind].append(dict(start=t,ns=monotonic_ns()-t,**row))
                    i += 1
                    if self.done.wait(.01):
                        break
        except Exception as exc:
            self.failed.append(exc)

    def start(self,d,tree=None):
        if tree is None:
            tree, = d.glob("nodes.*")
        self.threads = [Thread(target=self.loop,args=(k,tree if k=="tree" else d/"base"),
                               daemon=True) for k in self.trace]
        for t in self.threads:
            t.start()

    def stop(self):
        self.done.set()
        for t in self.threads:
            t.join()
        if self.failed:
            raise self.failed[0]
        self.trace["vm"].append(dict(start=monotonic_ns(),ns=0,**memory()))
