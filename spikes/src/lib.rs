//! Shared throwaway harness for the Grax P0B spikes.
//!
//! NOT production code. Cuts every corner that doesn't affect the number being
//! measured (phase-0b "Out of scope"). Each spike binary in `src/bin/` uses these.
#![allow(dead_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

// ------------------------------------------------------------------------------------
// Counting global allocator — the machine-INDEPENDENT metric for the row-model spike.
// phase-0b §2: "Gate on allocations and bytes copied per produced relationship, not
// elapsed time." Only armed while a measurement is running so it never taxes timing.
// ------------------------------------------------------------------------------------
pub static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
pub static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static ALLOC_ARMED: AtomicBool = AtomicBool::new(false);

pub struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ALLOC_ARMED.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ALLOC_ARMED.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            if new_size > layout.size() {
                ALLOC_BYTES.fetch_add((new_size - layout.size()) as u64, Ordering::Relaxed);
            }
        }
        System.realloc(ptr, layout, new_size)
    }
}

pub fn alloc_reset() {
    ALLOC_COUNT.store(0, Ordering::Relaxed);
    ALLOC_BYTES.store(0, Ordering::Relaxed);
}
pub fn alloc_arm(on: bool) {
    ALLOC_ARMED.store(on, Ordering::Relaxed);
}
/// (allocations, bytes) since the last reset.
pub fn alloc_snapshot() -> (u64, u64) {
    (
        ALLOC_COUNT.load(Ordering::Relaxed),
        ALLOC_BYTES.load(Ordering::Relaxed),
    )
}

// ------------------------------------------------------------------------------------
// Deterministic RNG (SplitMix64) — pinned seed => reproducible datasets (perf-contract §6).
// ------------------------------------------------------------------------------------
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// uniform in [0, n)
    #[inline]
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }
}

// ------------------------------------------------------------------------------------
// Latency summary (values in microseconds).
// ------------------------------------------------------------------------------------
pub struct Stats {
    pub n: usize,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}
impl Stats {
    pub fn line(&self, label: &str) -> String {
        format!(
            "{label:<44} n={:>7}  p50={:>9.3}  p95={:>9.3}  p99={:>9.3}  max={:>9.3}  mean={:>9.3}  (us)",
            self.n, self.p50_us, self.p95_us, self.p99_us, self.max_us, self.mean_us
        )
    }
}
/// Summarize a vector of nanosecond samples into microsecond percentiles.
pub fn summarize_ns(mut v: Vec<u64>) -> Stats {
    assert!(!v.is_empty());
    v.sort_unstable();
    let pick = |q: f64| -> f64 {
        let idx = ((v.len() as f64 - 1.0) * q).round() as usize;
        v[idx] as f64 / 1000.0
    };
    let sum: u128 = v.iter().map(|&x| x as u128).sum();
    Stats {
        n: v.len(),
        mean_us: (sum as f64 / v.len() as f64) / 1000.0,
        p50_us: pick(0.50),
        p95_us: pick(0.95),
        p99_us: pick(0.99),
        max_us: *v.last().unwrap() as f64 / 1000.0,
    }
}

// ------------------------------------------------------------------------------------
// Order-preserving big-endian key codecs (what a real OrderKey would do for ids).
// ------------------------------------------------------------------------------------
/// (src:u64, type:u32, edge:u64) — layouts A/B/C base key.
#[inline]
pub fn k_ste(src: u64, ty: u32, edge: u64) -> [u8; 20] {
    let mut k = [0u8; 20];
    k[0..8].copy_from_slice(&src.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k[12..20].copy_from_slice(&edge.to_be_bytes());
    k
}
/// (src:u64, type:u32, dst:u64, edge:u64) — layout D (dst promoted into key).
#[inline]
pub fn k_sted(src: u64, ty: u32, dst: u64, edge: u64) -> [u8; 28] {
    let mut k = [0u8; 28];
    k[0..8].copy_from_slice(&src.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k[12..20].copy_from_slice(&dst.to_be_bytes());
    k[20..28].copy_from_slice(&edge.to_be_bytes());
    k
}
/// (src:u64, dst:u64, type:u32, edge:u64) — layout E "pair" table.
#[inline]
pub fn k_sdte(src: u64, dst: u64, ty: u32, edge: u64) -> [u8; 28] {
    let mut k = [0u8; 28];
    k[0..8].copy_from_slice(&src.to_be_bytes());
    k[8..16].copy_from_slice(&dst.to_be_bytes());
    k[16..20].copy_from_slice(&ty.to_be_bytes());
    k[20..28].copy_from_slice(&edge.to_be_bytes());
    k
}

// ------------------------------------------------------------------------------------
// Process / filesystem helpers.
// ------------------------------------------------------------------------------------
/// Resident set size in KiB via `ps` (portable enough for a spike trend; not an
/// authoritative governor measurement).
pub fn rss_kib() -> u64 {
    let pid = std::process::id();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output();
    match out {
        Ok(o) => String::from_utf8_lossy(&o.stdout)
            .trim()
            .parse::<u64>()
            .unwrap_or(0),
        Err(_) => 0,
    }
}

/// A fresh temp path (removes any prior file/dir at that location).
pub fn fresh_path(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("grax-spike-{}-{}", std::process::id(), tag));
    let _ = std::fs::remove_file(&p);
    let _ = std::fs::remove_dir_all(&p);
    p
}

pub fn file_len(p: &std::path::Path) -> u64 {
    std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

/// st_nlink for the hard-link-detection validation (durability.md §4).
#[cfg(unix)]
pub fn nlink(p: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(p).map(|m| m.nlink()).unwrap_or(0)
}

pub const REDB_VERSION: &str = "4.1.0";
