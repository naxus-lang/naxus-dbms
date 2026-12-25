#include <stdint.h>
uint64_t probe_begin(void);
void probe_start(uint64_t);
void probe_write(void);
void probe_sync(void);
void probe_finish(void);
int main(void) {
    uint64_t count = probe_begin();
    for (uint64_t i=0; i<count; i++) {
        probe_start(i);
        probe_write();
        probe_sync();
    }
    probe_finish();
    return 0;
}
