// The server must read the exact IEEE checksum produced by every writer.
#include <assert.h>
#include "src/platform/common/value-crc.h"

int main(void) {
    unsigned char data[65536+64];
    assert(value_crc((const unsigned char *)"123456789",9)==0xcbf43926u);
    for (unsigned i=0;i<sizeof data;++i) data[i]=(i*83u+i/17u)^127;
    for (unsigned n=0;n<=1024;++n) {
        for (unsigned i=0;i<64;++i) {
            assert(value_crc(data+i,n)==crc32(0,data+i,n));
        }
    }
    for (unsigned n=1;n<=65;++n) {
        unsigned char *p=data+sizeof data-n;
        uint32_t expected=(uint32_t)crc32(0,p,n);
        assert(value_crc(p,n)==expected);
        for (unsigned j=0;j<n;++j) {
            p[j]^=1;
            assert(value_crc(p,n)!=expected);
            p[j]^=1;
        }
    }
    assert(value_crc(data+1,65536)==crc32(0,data+1,65536));
    return 0;
}
