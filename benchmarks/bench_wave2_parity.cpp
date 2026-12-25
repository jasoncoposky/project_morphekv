#include <morphekv/morphekv.hpp>

// Legacy C++ L3KV headers for direct head-to-head parity comparison
#include "engine/btree_map.hpp"
#include "engine/wal.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

namespace {

template <typename Fn>
double measure_ns_per_op(int iters, Fn&& fn) {
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < iters; ++i) fn(i);
    auto t1 = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::nano>(t1 - t0).count() / static_cast<double>(iters);
}

void print_row(const char* name, double cpp_ns, double telos_ns) {
    double ratio = cpp_ns / telos_ns;
    std::cout << std::left << std::setw(40) << name
              << std::right << std::setw(10) << std::fixed << std::setprecision(2) << cpp_ns << " ns"
              << std::setw(12) << telos_ns << " ns"
              << std::setw(10) << std::setprecision(2) << ratio << "x\n";
}

} // namespace

int main() {
    volatile uint64_t sink = 0;

    std::cout << "==========================================================================\n";
    std::cout << " MorpheKV Wave 2 Parity Benchmark: Legacy C++ (L3KV) vs Telos 1.0.0 GA\n";
    std::cout << "==========================================================================\n";
    std::cout << std::left << std::setw(40) << "Workload"
              << std::right << std::setw(13) << "L3KV C++"
              << std::setw(15) << "MorpheKV Telos"
              << std::setw(11) << "Speedup\n";
    std::cout << "--------------------------------------------------------------------------\n";

    // Prepare 50,000 realistic keys (mix of short & tenant-prefixed)
    constexpr int kNumKeys = 50000;
    std::vector<std::string> keys;
    keys.reserve(kNumKeys);
    for (int i = 0; i < kNumKeys; ++i) {
        char buf[64];
        int len = std::snprintf(buf, sizeof(buf), "u%06d:profile:v1", i);
        keys.emplace_back(buf, static_cast<size_t>(len));
    }
    std::vector<int> perm(kNumKeys);
    for (int i = 0; i < kNumKeys; ++i) perm[i] = i;
    std::mt19937 rng(42);
    std::shuffle(perm.begin(), perm.end(), rng);

    // 1. BTree Insert (50k random-order keys)
    l3kv::BTreeMap<std::string, uint64_t> cpp_bt;
    morphekv::BTreeIndex telos_bt;
    {
        double cpp_ns = measure_ns_per_op(kNumKeys, [&](int i) {
            cpp_bt.insert_or_assign(keys[perm[i]], static_cast<uint64_t>(i));
        });
        double telos_ns = measure_ns_per_op(kNumKeys, [&](int i) {
            telos_bt.insert_or_assign(keys[perm[i]], static_cast<uint64_t>(i));
        });
        print_row("BTree insert (50k random keys)", cpp_ns, telos_ns);
    }

    // 2. BTree Point Lookup (500k random hits)
    {
        constexpr int kLookups = 500000;
        double cpp_ns = measure_ns_per_op(kLookups, [&](int i) {
            auto it = cpp_bt.find(keys[perm[i % kNumKeys]]);
            if (it != cpp_bt.end()) sink ^= it->second;
        });
        double telos_ns = measure_ns_per_op(kLookups, [&](int i) {
            uint64_t v = 0;
            if (telos_bt.find(keys[perm[i % kNumKeys]], v)) sink ^= v;
        });
        print_row("BTree find hit (50k tree, 500k ops)", cpp_ns, telos_ns);
    }

    // 3. BTree Prefix Scan (100-key prefix range x 5,000 iters)
    {
        constexpr int kScans = 5000;
        const std::string pfx = "u0123";
        double cpp_ns = measure_ns_per_op(kScans, [&](int) {
            uint64_t acc = 0;
            for (auto it = cpp_bt.lower_bound(pfx); it != cpp_bt.end(); ++it) {
                if (it->first.rfind(pfx, 0) != 0) break;
                acc ^= it->second;
            }
            sink ^= acc;
        });
        double telos_ns = measure_ns_per_op(kScans, [&](int) {
            uint64_t acc = 0;
            telos_bt.scan_prefix(pfx, 1000, [&](std::string_view, uint64_t v) {
                acc ^= v;
                return true;
            });
            sink ^= acc;
        });
        print_row("BTree prefix scan (100 keys)", cpp_ns, telos_ns);
    }

    // 4. BTree Erase (25k random keys)
    {
        constexpr int kErase = kNumKeys / 2;
        double cpp_ns = measure_ns_per_op(kErase, [&](int i) {
            sink ^= cpp_bt.erase(keys[perm[i]]);
        });
        double telos_ns = measure_ns_per_op(kErase, [&](int i) {
            sink ^= static_cast<uint64_t>(telos_bt.erase(keys[perm[i]]));
        });
        print_row("BTree erase (25k random keys)", cpp_ns, telos_ns);
    }

    // 5. WAL encode_record (128B payload, 500k ops)
    {
        constexpr int kEnc = 500000;
        std::string key = "tenant:prod:order:991234";
        std::string payload(128, 'A');
        std::vector<uint8_t> cpp_out;
        std::vector<uint8_t> telos_out;
        cpp_out.reserve(256);
        telos_out.reserve(256);
        double cpp_ns = measure_ns_per_op(kEnc, [&](int) {
            cpp_out.clear();
            l3kv::WriteAheadLog::encode_record(cpp_out, l3kv::WalOp::PUT, key, payload);
            sink ^= cpp_out[0];
        });
        double telos_ns = measure_ns_per_op(kEnc, [&](int) {
            telos_out.clear();
            morphekv::WriteAheadLog::encode_record(telos_out, morphekv::WalOp::PUT, key, payload);
            sink ^= telos_out[0];
        });
        if (cpp_out != telos_out) {
            std::cerr << "ERROR: WAL wire encoding mismatch between L3KV and MorpheKV!\n";
            return 1;
        }
        print_row("WAL encode_record (128B + CRC32)", cpp_ns, telos_ns);
    }

    // 6. WAL Append + Flush (20k records) & Full Crash Recovery (20k records)
    {
        constexpr int kRecs = 20000;
        const std::string p_cpp = "/tmp/bench_w2_cpp.wal";
        const std::string p_telos = "/tmp/bench_w2_telos.wal";
        std::filesystem::remove(p_cpp);
        std::filesystem::remove(p_telos);
        std::string payload = "{\"age\":25,\"name\":\"John Doe\",\"active\":true,\"score\":98.5}";

        {
            l3kv::WriteAheadLog w_cpp(p_cpp);
            morphekv::WriteAheadLog w_telos(p_telos);
            double cpp_ns = measure_ns_per_op(kRecs, [&](int i) {
                w_cpp.append(l3kv::WalOp::PUT, keys[i], payload);
            });
            w_cpp.flush();
            double telos_ns = measure_ns_per_op(kRecs, [&](int i) {
                w_telos.append(morphekv::WalOp::PUT, keys[i], payload);
            });
            w_telos.flush();
            print_row("WAL append (20k records, buffered)", cpp_ns, telos_ns);
        }

        // Cross-compatibility + recovery benchmark (both read their 20k-record WAL)
        {
            l3kv::WriteAheadLog w_cpp(p_cpp);
            auto t0 = std::chrono::steady_clock::now();
            size_t c_cpp = 0;
            w_cpp.recover([&](l3kv::WalOp, std::string_view k, std::string_view v) {
                sink ^= k.size() ^ v.size();
                ++c_cpp;
            });
            auto t1 = std::chrono::steady_clock::now();
            double cpp_ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / kRecs;

            morphekv::WriteAheadLog w_telos(p_telos);
            auto t2 = std::chrono::steady_clock::now();
            size_t c_telos = w_telos.recover([&](morphekv::WalOp, std::string_view k, std::string_view v) {
                sink ^= k.size() ^ v.size();
            });
            auto t3 = std::chrono::steady_clock::now();
            double telos_ns = std::chrono::duration<double, std::nano>(t3 - t2).count() / kRecs;

            if (c_cpp != kRecs || c_telos != kRecs) {
                std::cerr << "ERROR: WAL recover count mismatch: cpp=" << c_cpp << " telos=" << c_telos << "\n";
                return 1;
            }
            print_row("WAL recover (20k records)", cpp_ns, telos_ns);
        }

        std::filesystem::remove(p_cpp);
        std::filesystem::remove(p_telos);
    }

    std::cout << "==========================================================================\n";
    std::cout << "WAL wire-format byte-for-byte parity verified (sink=" << sink << ").\n";
    return 0;
}
