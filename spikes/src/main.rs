//! Grax P0B spikes — index. Run each spike binary directly:
//!   cargo run --release --bin spike0_redb        # redb config & lifecycle
//!   cargo run --release --bin spike1_adjacency   # adjacency layouts A/B/C/D/E
//!   cargo run --release --bin spike2_rowmodel     # row / used-edge representation
//!   cargo run --release --bin spike3_server       # ReadView + concurrency model
fn main() {
    println!("Grax P0B spikes — run: cargo run --release --bin spike{{0_redb,1_adjacency,2_rowmodel,3_server}}");
}
