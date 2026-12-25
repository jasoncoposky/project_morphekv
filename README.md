# Project MorpheKV

A **Telos-verified, zero-copy, geo-distributed key-value store** built on **Project Morphe** (`project_morphe`) and **Telos 1.0.0 GA** (Telos-native port of `L3KV`).

## Architecture & Porting Waves

`project_morphekv` is ported wave-by-wave to **Z3-verified Telos modules** (`telos/modules/`), compiled directly to LLVM 18 `-O3 --lto` native libraries with formal bounds, monotonicity, and concurrency contracts, and benchmarked head-to-head against legacy C++ `L3KV` at every wave.

| Wave | Telos Modules | Status | Scope |
| :--- | :--- | :--- | :--- |
| **Wave 1** | `morphekv_key`, `morphekv_clock`, `morphekv_merkle`, `morphekv_repl_log` | **Complete (368/368 Z3 VCs)** | Zero-copy KeyBuilder, lock-free HLC + ThreadLocalClock, 5-level lazy SIMD XXH3 Merkle Tree, bounded ring ReplicationLog |
| **Wave 2** | `morphekv_btree`, `morphekv_wal` | Planned | Sharded in-memory B-Tree index, append-only WAL framing (xxHash + zstd) & crash recovery |
| **Wave 3** | `morphekv_store`, `morphekv_sync` | Planned | Sharded `Engine` (get/put/del/scan/CAS/TTL/batch) & anti-entropy Merkle SyncManager |
| **Wave 4** | `morphekv_cdc`, `morphekv_mesh`, `morphekv_creds`, `morphekv_server` | Planned | Lock-free ZMQ_PUB CDC bus, peer mesh, CURVE credential manager & ZMQ server |

## Wave 1 Verification & Parity Benchmark (`Release -O3 --lto`)

- **Z3 Formal Verification**: 4/4 modules verified, **368/368 VCs passed**, 18/18 loops proved, 37 slice bounds proved, 0 diagnostics.
- **Bit-for-bit Merkle Parity**: Verified exact match against legacy C++ `L3KV` (`empty_root = 6781785555576706455`).
- **Head-to-Head Parity Benchmark** (`./build/bench_morphekv_wave1_parity`):

| Workload | Legacy C++ (`L3KV`) | MorpheKV (`Telos 1.0.0`) | Speedup |
| :--- | ---: | ---: | ---: |
| `KeyBuilder::meta_key` (zero-copy) | 15.81 ns | **6.92 ns** | **2.29x** |
| `HybridLogicalClock::now()` | 67.73 ns | **44.33 ns** | **1.53x** |
| `ThreadLocalClock::now()` | 38.80 ns | **35.68 ns** | **1.09x** |
| `MerkleTree::apply_delta()` | 10.51 ns | 12.62 ns | 0.83x |
| `MerkleTree::get_root_hash` (64 dirty) | 34,147.28 ns | **7,536.35 ns** | **4.53x** |
| `ReplicationLog` (64x append+pop_batch) | 4,032.97 ns | **3,471.87 ns** | **1.16x** |

## Quick Start

```bash
# Verify all Telos modules with Z3
telos ws verify --dir telos

# Configure, build (-O3 + LTO), and run CTest
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure

# Run head-to-head parity benchmark against legacy C++ L3KV (when ../L3KV is present)
./build/bench_morphekv_wave1_parity
```
