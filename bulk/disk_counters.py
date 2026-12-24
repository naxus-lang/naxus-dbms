"""Read aggregate macOS block-device counters outside the transaction clock."""
import ctypes as c

ptr, u32, i32 = c.c_void_p, c.c_uint32, c.c_int32
io = c.CDLL("/System/Library/Frameworks/IOKit.framework/IOKit")
cf = c.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")


def api(lib, name, result, *args):
    f = getattr(lib, name)
    f.restype, f.argtypes = result, args
    return f


match = api(io, "IOBSDNameMatching", ptr, u32, u32, c.c_char_p)
service = api(io, "IOServiceGetMatchingService", u32, u32, ptr)
parent = api(io, "IORegistryEntryGetParentEntry", i32, u32, c.c_char_p, c.POINTER(u32))
property_cf = api(io, "IORegistryEntryCreateCFProperty", ptr, u32, ptr, ptr, u32)
drop = api(io, "IOObjectRelease", i32, u32)
release = api(cf, "CFRelease", None, ptr)
string = api(cf, "CFStringCreateWithCString", ptr, ptr, c.c_char_p, u32)
lookup = api(cf, "CFDictionaryGetValue", ptr, ptr, ptr)
number = api(cf, "CFNumberGetValue", c.c_ubyte, ptr, c.c_long, ptr)
stats_key = string(None, b"Statistics", 0x08000100)
keys = {k: string(None, v, 0x08000100) for k, v in
        [("read_bytes", b"Bytes (Read)"), ("write_bytes", b"Bytes (Write)"),
         ("reads", b"Operations (Read)"), ("writes", b"Operations (Write)")]}


class Disk:
    def __init__(self, name="disk0"):
        self.dev = service(0, match(0, 0, name.encode("ascii")))
        while self.dev:
            stats = property_cf(self.dev, stats_key, None, 0)
            if stats:
                release(stats)
                return
            p = u32()
            err = parent(self.dev, b"IOService", c.byref(p))
            drop(self.dev)
            self.dev = 0 if err else p.value
        raise RuntimeError("no storage statistics for "+name)

    def sample(self):
        stats = property_cf(self.dev, stats_key, None, 0)
        if not stats:
            raise RuntimeError("disk disappeared")
        try:
            result = {}
            for label, key in keys.items():
                value = lookup(stats, key)
                raw = c.c_int64()
                if not value or not number(value, 4, c.byref(raw)):  # kCFNumberSInt64Type
                    raise RuntimeError(label)
                result[label] = raw.value
            return result
        finally:
            release(stats)

    def delta(self, before):
        after = self.sample()
        diff = {k: after[k]-before[k] for k in before}
        if min(diff.values()) < 0:
            raise ValueError("disk counter reset")
        return diff

    def close(self):
        if self.dev:
            drop(self.dev)
            self.dev = 0
