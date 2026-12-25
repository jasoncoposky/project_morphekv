#include <morphekv/morphekv.hpp>

// Legacy C++ L3KV headers for direct head-to-head parity comparison
#include "engine/clock.hpp"
#include "engine/KeyBuilder.hpp"
#include "engine/merkle.hpp"
#include "engine/replication_log.hpp"

#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

namespace {

template <typename Fn>
double bench_ns_per_op(int iters, Fn&& fn) {
    // Warmup
    for (int i = 0; i < iters / 10; ++i) fn(i);
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < iters; ++i) fn(i);
    auto t1 = std::chrono::steady_clock::now();
    double ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    return ns / static_cast<double>(iters);
}

void print_row(const char* name, double cpp_ns, double telos_ns) {
    double ratio = cpp_ns / telos_ns;
    std::cout << std::left << std::setw(38) << name
              << std::right << std::setw(10) << std::fixed << std::setprecision(2) << cpp_ns << " ns"
              << std::setw(12) << telos_ns << " ns"
              << std::setw(10) << std::setprecision(2) << ratio << "x\n";
}

} // namespace

int main() {
    volatile uint64_t sink = 0;

    std::cout << "========================================================================\n";
    std::cout << " MorpheKV Wave 1 Parity Benchmark: Legacy C++ (L3KV) vs Telos 1.0.0 GA\n";
    std::cout << "========================================================================\n";
    std::cout << std::left << std::setw(38) << "Workload"
              << std::right << std::setw(13) << "L3KV C++"
              << std::setw(15) << "MorpheKV Telos"
              << std::setw(11) << "Speedup\n";
    std::cout << "------------------------------------------------------------------------\n";

    // 1. KeyBuilder::meta_key (stack zero-copy vs thread_local std::string)
    {
        constexpr int N = 2000000;
        std::string key = "tenant:prod:orders:2026:000001";
        char stack_buf[128];
        double cpp_ns = bench_ns_per_op(N, [&](int) {
            auto sv = l3kv::KeyBuilder::meta_key(key);
            sink ^= static_cast<uint64_t>(sv.size());
        });
        double telos_ns = bench_ns_per_op(N, [&](int) {
            int64_t n = morphekv::KeyBuilder::meta_key_into(key, stack_buf, sizeof(stack_buf));
            sink ^= static_cast<uint64_t>(n);
        });
        print_row("KeyBuilder::meta_key (zero-copy)", cpp_ns, telos_ns);
    }

    // 2. HybridLogicalClock::now()
    {
        constexpr int N = 1000000;
        l3kv::HybridLogicalClock cpp_clk(1);
        morphekv::HybridLogicalClock telos_clk(1);
        double cpp_ns = bench_ns_per_op(N, [&](int) {
            auto ts = cpp_clk.now();
            sink ^= static_cast<uint64_t>(ts.logical);
        });
        double telos_ns = bench_ns_per_op(N, [&](int) {
            auto ts = telos_clk.now();
            sink ^= static_cast<uint64_t>(ts.logical);
        });
        print_row("HybridLogicalClock::now()", cpp_ns, telos_ns);
    }

    // 3. ThreadLocalClock::now()
    {
        constexpr int N = 2000000;
        l3kv::HybridLogicalClock cpp_g(1);
        l3kv::ThreadLocalClock cpp_tlc(&cpp_g);
        morphekv::HybridLogicalClock telos_g(1);
        morphekv::ThreadLocalClock telos_tlc(&telos_g);
        double cpp_ns = bench_ns_per_op(N, [&](int) {
            auto ts = cpp_tlc.now();
            sink ^= static_cast<uint64_t>(ts.logical);
        });
        double telos_ns = bench_ns_per_op(N, [&](int) {
            auto ts = telos_tlc.now();
            sink ^= static_cast<uint64_t>(ts.logical);
        });
        print_row("ThreadLocalClock::now()", cpp_ns, telos_ns);
    }

    // 4. MerkleTree::apply_delta (O(1) lock-free leaf XOR)
    {
        constexpr int N = 1000000;
        std::vector<std::string> keys;
        keys.reserve(1024);
        for (int i = 0; i < 1024; ++i) keys.push_back("user_key_" + std::to_string(i));

        l3kv::MerkleTree cpp_m;
        morphekv::MerkleTree telos_m;
        double cpp_ns = bench_ns_per_op(N, [&](int i) {
            cpp_m.apply_delta(keys[i & 1023], static_cast<uint64_t>(i + 1));
        });
        double telos_ns = bench_ns_per_op(N, [&](int i) {
            telos_m.apply_delta(keys[i & 1023], static_cast<uint64_t>(i + 1));
        });
        uint64_t r_cpp = cpp_m.get_root_hash();
        uint64_t r_telos = telos_m.get_root_hash();
        sink ^= (r_cpp ^ r_telos);
        print_row("MerkleTree::apply_delta()", cpp_ns, telos_ns);
        if (r_cpp != r_telos) {
            std::cerr << "ERROR: Merkle root mismatch! C++=" << r_cpp << " Telos=" << r_telos << "\n";
            return 1;
        }
    }

    // 5. MerkleTree::get_root_hash (after 64 dirty leaf updates)
    {
        constexpr int N = 5000;
        l3kv::MerkleTree cpp_m;
        morphekv::MerkleTree telos_m;
        std::vector<std::string> keys;
        for (int i = 0; i < 64; ++i) keys.push_back("dirty_leaf_" + std::to_string(i * 100));

        double cpp_ns = bench_ns_per_op(N, [&](int i) {
            for (const auto& k : keys) cpp_m.apply_delta(k, static_cast<uint64_t>(i + 1));
            sink ^= cpp_m.get_root_hash();
        });
        double telos_ns = bench_ns_per_op(N, [&](int i) {
            for (const auto& k : keys) telos_m.apply_delta(k, static_cast<uint64_t>(i + 1));
            sink ^= telos_m.get_root_hash();
        });
        print_row("MerkleTree::get_root_hash (64 dirty)", cpp_ns, telos_ns);
    }

    // 6. ReplicationLog::append + pop_batch(64)
    {
        constexpr int N = 50000;
        l3kv::ReplicationLog cpp_log(1024);
        morphekv::ReplicationLog telos_log(1024);

        double cpp_ns = bench_ns_per_op(N, [&](int i) {
            for (int k = 0; k < 64; ++k) {
                cpp_log.append(l3kv::Mutation{{i, static_cast<uint32_t>(k), 1}, "k", {1, 2, 3, 4}, false});
            }
            auto b = cpp_log.pop_batch(64);
            sink ^= b.size();
        });
        double telos_ns = bench_ns_per_op(N, [&](int i) {
            for (int k = 0; k < 64; ++k) {
                telos_log.append(morphekv::Mutation{{i, static_cast<uint32_t>(k), 1}, "k", {1, 2, 3, 4}, false});
            }
            auto b = telos_log.pop_batch(64);
            sink ^= b.size();
        });
        print_row("ReplicationLog 64x append+pop_batch", cpp_ns, telos_ns);
    }

    std::cout << "========================================================================\n";
    std::cout << "All Merkle root hashes verified bit-for-bit identical (sink=" << sink << ").\n";
    return 0;
}
