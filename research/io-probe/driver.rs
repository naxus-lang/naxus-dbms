extern "C" {
    fn probe_begin() -> u64;
    fn probe_start(i:u64);
    fn probe_write();
    fn probe_sync();
    fn probe_finish();
}

fn main() {
    unsafe {
        for i in 0..probe_begin() {
            probe_start(i);
            probe_write();
            probe_sync();
        }
        probe_finish();
    }
}
