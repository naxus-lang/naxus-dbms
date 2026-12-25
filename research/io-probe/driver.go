package main

/*
#include <stdint.h>
uint64_t probe_begin(void);
void probe_start(uint64_t);
void probe_write(void);
void probe_sync(void);
void probe_finish(void);
*/
import "C"

func main() {
    count := C.probe_begin()
    for i := C.uint64_t(0); i < count; i++ {
        C.probe_start(i)
        C.probe_write()
        C.probe_sync()
    }
    C.probe_finish()
}
