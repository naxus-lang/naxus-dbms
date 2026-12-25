"""Single-update sensitivity to packed pages vs reserving 10% free space."""
from struct import pack_into
from check import SIZES, PROJECT, changed, encode, expected, run, tuples


def fixed_groups(rows, size, per_page):
    # Keep the same slots on each page. Fail if one page no longer fits.
    pages = []
    for i in range(0, len(rows), per_page):
        image = bytearray(encode(rows[i:i+per_page], size))
        if len(image) != size:
            return None
        pack_into('<HH',image,6,(len(rows)+per_page-1)//per_page,len(pages))
        pack_into('<H',image,14,len(rows))
        pages.append(image)
    return b''.join(pages)


def main():
    original = tuples(256,120)
    footprint = 4+6+4+120  # slot, lengths, key, value
    print('page fill rows_per_page bytes growth fits/256')
    for size in SIZES[1:]:
        for fill in (100,90):
            capacity = (size*fill//100-16)//footprint
            baseline = fixed_groups(original,size,capacity)
            if fill==100:
                assert baseline==encode(original,size)
            for growth in (16,128):
                fit = 0
                for i in range(len(original)):
                    rows = original.copy()
                    rows[i] = (rows[i][0],b'\xff'*(120+growth))
                    trial = fixed_groups(rows,size,capacity)
                    if trial is None:
                        continue
                    assert len(trial)==len(baseline)
                    assert changed(baseline,trial,size)==1
                    if fit == 0:
                        for mode in ('debug','release'):
                            run(PROJECT/'out'/mode/'layout-probe',
                                PROJECT.parent/'io/out'/mode/'io-probe',
                                (size,fill,growth,mode),trial,expected(rows))
                    fit += 1
                print(size,fill,capacity,len(baseline),growth,fit)


if __name__=='__main__':
    if not __debug__:
        raise SystemExit("run without -O")
    main()
