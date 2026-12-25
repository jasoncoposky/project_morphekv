#include "morphekv/store.hpp"

#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace morphekv;

int main() {
    const std::string payload =
        R"({"age": 25, "name": "John Doe", "active": true, "score": 98.5})";

    // 1. Exact parity with L3KV engine_bench (10,000 single-threaded puts; legacy baseline = 492,668 ops/sec)
    {
        const std::string path = "/tmp/bench_morphekv_w3_1t.wal";
        std::filesystem::remove(path);
        constexpr int kIters = 10000;
        {
            Engine db(path, 1);
            auto t0 = std::chrono::high_resolution_clock::now();
            for (int i = 0; i < kIters; ++i) {
                db.put("u" + std::to_string(i), payload);
            }
            db.wait_all_shards();
            auto t1 = std::chrono::high_resolution_clock::now();
            const double sec = std::chrono::duration<double>(t1 - t0).count();
            const double ops = kIters / sec;
            std::cout << "[Wave 3 1T Engine Put] " << static_cast<int64_t>(ops)
                      << " ops/sec  (" << std::fixed << std::setprecision(4) << sec
                      << "s)  [L3KV C++ baseline: 492668 ops/sec, speedup: "
                      << std::setprecision(2) << (ops / 492668.0) << "x]\n";

            // Also measure 1T point-get throughput on populated 10k store
            auto g0 = std::chrono::high_resolution_clock::now();
            size_t hits = 0;
            for (int r = 0; r < 10; ++r) {
                for (int i = 0; i < kIters; ++i) {
                    auto b = db.get_view("u" + std::to_string(i));
                    if (b) ++hits;
                }
            }
            auto g1 = std::chrono::high_resolution_clock::now();
            const double gsec = std::chrono::duration<double>(g1 - g0).count();
            std::cout << "[Wave 3 1T Engine Get] " << static_cast<int64_t>(hits / gsec)
                      << " ops/sec  (hits=" << hits << ", " << std::fixed
                      << std::setprecision(4) << gsec << "s)\n";
        }
        std::filesystem::remove(path);
    }

    // 2. Exact parity with L3KV bench_engine_threaded (16 threads x 100,000 puts = 1.6M ops; legacy baseline = 932,825 ops/sec)
    {
        const std::string path = "/tmp/bench_morphekv_w3_16t.wal";
        std::filesystem::remove(path);
        constexpr int kThreads = 16;
        constexpr int kItersPerThread = 100000;
        {
            Engine db(path, 1);
            std::vector<std::thread> workers;
            workers.reserve(kThreads);
            auto t0 = std::chrono::high_resolution_clock::now();
            for (int t = 0; t < kThreads; ++t) {
                workers.emplace_back([&, t]() {
                    for (int i = 0; i < kItersPerThread; ++i) {
                        db.put("u" + std::to_string(t) + "_" + std::to_string(i), payload);
                    }
                });
            }
            for (auto& w : workers) w.join();
            db.wait_all_shards();
            auto t1 = std::chrono::high_resolution_clock::now();
            const double sec = std::chrono::duration<double>(t1 - t0).count();
            const double total_ops = static_cast<double>(kThreads) * kItersPerThread;
            const double ops = total_ops / sec;
            std::cout << "[Wave 3 16T Engine Put] " << static_cast<int64_t>(ops)
                      << " ops/sec  (" << std::fixed << std::setprecision(4) << sec
                      << "s for 1.6M ops)  [L3KV C++ baseline: 932825 ops/sec, speedup: "
                      << std::setprecision(2) << (ops / 932825.0) << "x]\n";
        }
        std::filesystem::remove(path);
    }

    return 0;
}
