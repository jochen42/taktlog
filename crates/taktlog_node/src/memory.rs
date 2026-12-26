//! The memory that the process uses, from the statistics of `jemalloc`.

use tikv_jemalloc_ctl::{epoch, stats};

/// The bytes in pages with at least one allocation.
pub fn used() -> Option<u64> {
    epoch::advance().ok()?;
    stats::active::read().ok().map(|bytes| bytes as u64)
}

/// Tests if the program uses `jemalloc`. With a different allocator, the statistics have no
/// relation to the memory of the process.
pub fn works() -> bool {
    const TEST: usize = 32 << 20;
    let Some(before) = used() else {
        return false;
    };
    let memory = std::hint::black_box(vec![1_u8; TEST]);
    let with = used().unwrap_or(0);
    drop(memory);
    with >= before + TEST as u64 / 2
}
