<p align="center">
  <img src="assets/project_morphekv_banner.jpeg" alt="Project MorpheKV Banner" width="100%" />
</p>

# Project MorpheKV

A **Telos-verified, zero-copy, geo-distributed key-value store** built on **Project Morphe** (`project_morphe`) and **Telos 1.0.0 GA** (Telos-native port of `L3KV`).

## Architecture & Porting Waves

`project_morphekv` is ported wave-by-wave to **Z3-verified Telos modules** (`telos/modules/`), compiled directly to LLVM 18 `-O3 --lto` native libraries with formal bounds, monotonicity, and concurrency contracts, and benchmarked head-to-head against legacy C++ `L3KV` at every wave.

| Wave | Telos Modules | Status | Scope |
| :--- | :--- | :--- | :--- |
| **Wave 1** | `morphekv_key`, `morphekv_clock`, `morphekv_merkle`, `morphekv_repl_log` | **Complete (368 Z3 VCs)** | Zero-copy KeyBuilder, lock-free HLC + ThreadLocalClock, 5-level lazy SIMD XXH3 Merkle Tree, bounded ring ReplicationLog |
| **Wave 2** | `morphekv_btree_read`, `morphekv_btree_write`, `morphekv_btree_erase`, `morphekv_wal` | **Complete (1,887 total Z3 VCs)** | Flat-arena 8-byte-prefix B+Tree index (split/borrow/merge/prefix scan), wire-compatible slicing-by-8 CRC32 WAL & buffered crash recovery |
| **Wave 3** | `morphekv_store_codec`, `morphekv_store`, `morphekv_sync` | **Complete (2,064 total Z3 VCs)** | Sharded `Engine` (get/put/del/scan/CAS/TTL/batch/zstd/WAL compaction/LWW) & anti-entropy Merkle `SyncManager` |
| **Wave 4** | `morphekv_creds`, `morphekv_cdc`, `morphekv_mesh`, `morphekv_server` | **Complete (2,130 total Z3 VCs)** | Lock-free ZMQ_PUB CDC bus, multi-lane POSIX TCP peer mesh, ACL & principal propagation, ZMQ ROUTER server + `morphekv_server` binary |

## Verification Summary (`Release -O3 --lto`)

- **Z3 Formal Verification**: **15/15 modules verified**, **2,172/2,172 VCs passed**, **76/76 loops proved**, **369 slice bounds proved**, **0 diagnostics**.
- **Assurance scope**: all 128 Telos functions are memory/bounds-safe; 12 carry `strong` functional contracts (LWW merge, HLC recovery, SEC commutativity), 10 `partial`, 106 safety-only. The `MorphekvSyncWal` TLA+ model is checked within bounds (2 nodes, 1 key, ≤2 in-flight messages) and trace-validated on tested paths. Trusted, not proven: ~4.7k LOC of C++ headers (`store.hpp`, `sync_manager.hpp`, mesh/ZMQ) and 8 uncontracted external calls (POSIX I/O, xxHash, 1 callback). See [ASSURANCE.md](https://github.com/jasoncoposky/project_dendron/blob/main/docs/ASSURANCE.md).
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

### Wave 4 Networking, CDC & ACL Benchmarks (`./build/bench_morphekv_wave4_parity`)

| Workload | MorpheKV (`Telos 1.0.0`) | Throughput |
| :--- | ---: | ---: |
| `CDC reserve + topic + done` (lock-free atomic) | **36.94 ns/op** | **27.07M ops/sec** |
| `CredentialManager::check_permission` (longest-prefix ACL) | **49.45 ns/op** | **20.22M ops/sec** |
| `ZmqServer PUT RTT` (live loopback ZMQ ROUTER + WAL + Merkle) | **149.91 µs/op** | **6,670 req/sec** |

## Quick Start

```bash
# Verify all 15 Telos modules with Z3
telos ws verify --dir telos

# Configure, build (-O3 + LTO), and run CTest (4/4 suites)
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure

# Run standalone MorpheKV server
./build/morphekv_server --address 127.0.0.1 --port 5555 --wal morphekv.wal --cdc-pub tcp://127.0.0.1:5557

# Run head-to-head parity benchmarks against legacy C++ L3KV (when ../L3KV is present)
./build/bench_morphekv_wave1_parity
./build/bench_morphekv_wave2_parity
./build/bench_morphekv_wave3_parity
./build/bench_morphekv_wave4_parity
```
