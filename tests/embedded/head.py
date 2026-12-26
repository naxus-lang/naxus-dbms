"""Independent decoder for a fully published embedded management file."""
import zlib


def slots(raw):
    def number(data):
        return int.from_bytes(data, "big")

    stride = number(raw[12:20])
    assert raw[:4] == b"NXK1" and number(raw[28:32]) == zlib.crc32(raw[:28])
    assert stride ^ number(raw[20:28]) == (1 << 64)-1
    assert 4096 <= stride <= 1 << 31 and not stride & (stride-1)
    assert len(raw) == 4096+2*stride
    result = []
    for start in (4096, 4096+stride):
        n = number(raw[start:start+8])
        assert n ^ number(raw[start+8:start+16]) == (1 << 64)-1
        assert 92 <= n <= stride-16 and (n-92) % 16 == 0
        data = raw[start+16:start+16+n]
        assert data[:4] == b"NXH3" and data[4:12] == raw[4:12]
        assert number(data[28:32]) == zlib.crc32(data[:28]+data[32:])
        assert number(data[12:20]) ^ number(data[20:28]) == (1 << 64)-1
        seq = number(data[84:92])
        assert seq > 0
        result.append((seq, data))
    if result[0][0] == result[1][0]:
        assert result[0] == result[1]
    return result


def manifest(db):
    raw = (db/"tree.nxb").read_bytes()
    return max(slots(raw))[1] if raw[:4] == b"NXK1" else raw
