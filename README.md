# Project MorpheKV

A **Telos-verified, zero-copy, geo-distributed key-value store** built on **Project Morphe** (`project_morphe`) and **Telos 1.0.0 GA** (Telos-native port of `L3KV`).

## Architecture & Porting Waves

`project_morphekv` is ported wave-by-wave to **Z3-verified Telos modules** (`telos/modules/`), compiled directly to LLVM 18 `-O3 --lto` native libraries with formal bounds, monotonicity, and concurrency contracts, and benchmarked head-to-head against legacy C++ `L3KV` at every wave.

| Wave | Telos Modules | Status | Scope |
| :--- | :--- | :--- | :--- |
| **Wave 1** | `morphekv_key`, `morphekv_clock`, `morphekv_merkle`, `morphekv_repl_log` | **Complete (368 Z3 VCs)** | Zero-copy KeyBuilder, lock-free HLC + ThreadLocalClock, 5-level lazy SIMD XXH3 Merkle Tree, bounded ring ReplicationLog |
| **Wave 2** | `morphekv_btree_read`, `morphekv_btree_write`, `morphekv_btree_erase`, `morphekv_wal` | **Complete (1,887 total Z3 VCs)** | Flat-arena 8-byte-prefix B+Tree index (split/borrow/merge/prefix scan), wire-compatible slicing-by-8 CRC32 WAL & buffered crash recovery |
| **Wave 3** | `morphekv_store_codec`, `morphekv_store`, `morphekv_sync` | **Complete (2,064 total Z3 VCs)** | Sharded `Engine` (get/put/del/scan/CAS/TTL/batch/zstd/WAL compaction/LWW) & anti-entropy Merkle `SyncManager` |
| **Wave 4** | `morphekv_cdc`, `morphekv_mesh`, `morphekv_creds`, `morphekv_server` | Planned | Lock-free ZMQ_PUB CDC bus, peer mesh, CURVE credential manager & ZMQ server |

## Verification Summary (`Release -O3 --lto`)

- **Z3 Formal Verification**: **11/11 modules verified**, **2,064/2,064 VCs passed**, **74/74 loops proved**, **337 slice bounds proved**, **0 diagnostics**.
- **Exact Wire & Hash Parity**: Verified bit-for-bit identical Merkle root hashes (`empty_root = 6781785555576706455`), IEEE 802.3 CRC32 vectors (`0xCBF43926`), and WAL frame layout against legacy C++ `L3KV`.

### Wave 1 Head-to-Head Parity (`./build/bench_morphekv_wave1_parity`)

| Workload | Legacy C++ (`L3KV`) | MorpheKV (`Telos 1.0.0`) | Speedup |
| :--- | ---: | ---: | ---: |
| `KeyBuilder::meta_key` (zero-copy) | 15.81 ns | **6.92 ns** | **2.29x** |
| `HybridLogicalClock::now()` | 67.73 ns | **44.33 ns** | **1.53x** |
| `ThreadLocalClock::now()` | 38.80 ns | **35.68 ns** | **1.09x** |
| `MerkleTree::apply_delta()` | 10.51 ns | 12.62 ns | 0.83x |
| `MerkleTree::get_root_hash` (64 dirty) | 34,147.28 ns | **7,536.35 ns** | **4.53x** |
| `ReplicationLog` (64x append+pop_batch) | 4,032.97 ns | **3,471.87 ns** | **1.16x** |

### Wave 2 Head-to-Head Parity (`./build/bench_morphekv_wave2_parity`)

| Workload | Legacy C++ (`L3KV`) | MorpheKV (`Telos 1.0.0`) | Speedup |
| :--- | ---: | ---: | ---: |
| `BTree insert` (50k random keys) | 928.59 ns | **391.42 ns** | **2.37x** |
| `BTree find hit` (50k tree, 500k ops) | 666.44 ns | **288.30 ns** | **2.31x** |
| `BTree prefix scan` (100 keys) | 595.14 ns | 753.42 ns | 0.79x |
| `BTree erase` (25k random keys) | 873.59 ns | **506.92 ns** | **1.72x** |
| `WAL encode_record` (128B + CRC32) | 105.02 ns | 128.44 ns | 0.82x |
| `WAL append` (20k records, buffered) | 164.46 ns | 185.60 ns | 0.89x |
| `WAL recover` (20k records) | 4,344.10 ns | **191.27 ns** | **22.71x** |

### Wave 3 Head-to-Head Engine Parity (`./build/bench_morphekv_wave3_parity`)

| Workload | Legacy C++ (`L3KV`) | MorpheKV (`Telos 1.0.0`) | Speedup |
| :--- | ---: | ---: | ---: |
| `Engine::put` (1T, 10k JSON ops + WAL + Merkle) | 492,668 ops/sec | **613,381 ops/sec** | **1.25x** |
| `Engine::put` (16T, 1.6M JSON ops + WAL + Merkle) | 932,825 ops/sec | **1,149,581 ops/sec** | **1.23x** |
| `Engine::get_view` (1T, 100k zero-copy hits) | — | **5,016,858 ops/sec** | — |

## Quick Start

```bash
# Verify all 11 Telos modules with Z3
telos ws verify --dir telos

# Configure, build (-O3 + LTO), and run CTest
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure

# Run head-to-head parity benchmarks against legacy C++ L3KV (when ../L3KV is present)
./build/bench_morphekv_wave1_parity
./build/bench_morphekv_wave2_parity
./build/bench_morphekv_wave3_parity
```
