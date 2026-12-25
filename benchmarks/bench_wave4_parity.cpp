#include "morphekv/cdc_bus.hpp"
#include "morphekv/store.hpp"
#include "morphekv/zmq_server.hpp"

#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

using namespace morphekv;

int main() {
    // 1. Telos CDC topic formatting + lock-free reserve throughput
    {
        MorphekvCdcCounters cnt{};
        morphekv_cdc_counters_init(&cnt, 10000000);
        morphekv_cdc_set_running(&cnt, true);
        char topic_buf[128];
        constexpr int kIters = 1000000;
        const std::string key = "tenant:prod:order:987654";

        auto t0 = std::chrono::steady_clock::now();
        uint64_t sink = 0;
        for (int i = 0; i < kIters; ++i) {
            uint64_t s = morphekv_cdc_try_reserve(&cnt);
            int64_t n = morphekv_cdc_format_topic(1, as_slice(key), as_mut_slice(topic_buf, sizeof(topic_buf)));
            morphekv_cdc_mark_done(&cnt, true);
            sink += s + static_cast<uint64_t>(n);
        }
        auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / kIters;
        std::cout << "[Wave 4 CDC reserve+topic+done] " << std::fixed << std::setprecision(2)
                  << ns << " ns/op (" << static_cast<int64_t>(1e9 / ns) << " ops/sec, sink=" << (sink & 1) << ")\n";
    }

    // 2. CredentialManager ACL longest-prefix match throughput
    {
        CredentialManager cm;
        cm.register_user(101, "svc", "pk");
        cm.set_acl(101, "n:{us:", Permission::WRITE);
        cm.set_acl(101, "n:{us:admin:", Permission::ADMIN);
        cm.set_acl(101, "*", Permission::READ);
        constexpr int kIters = 500000;
        const std::string key = "n:{us:user:42}";
        auto t0 = std::chrono::steady_clock::now();
        size_t ok = 0;
        for (int i = 0; i < kIters; ++i) {
            if (cm.check_permission(101, key) == Permission::WRITE) ++ok;
        }
        auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / kIters;
        std::cout << "[Wave 4 ACL check_permission]   " << std::fixed << std::setprecision(2)
                  << ns << " ns/op (" << static_cast<int64_t>(1e9 / ns) << " ops/sec, ok=" << ok << ")\n";
    }

    // 3. Live ZmqServer end-to-end PUT+GET RPC round-trip latency
    {
        const std::string wal = "/tmp/bench_morphekv_w4_zmq.wal";
        std::filesystem::remove(wal);
        {
            Engine db(wal, 1);
            ZmqServer srv(&db, "127.0.0.1", 0);
            srv.start_background();

            zmq::context_t ctx(1);
            zmq::socket_t dealer(ctx, zmq::socket_type::dealer);
            dealer.set(zmq::sockopt::routing_id, "bench-cli");
            dealer.connect(srv.bound_endpoint());

            constexpr int kRpc = 5000;
            const uint32_t uid = 0;
            const std::string val = R"({"age":25,"active":true})";

            auto t0 = std::chrono::steady_clock::now();
            for (int i = 0; i < kRpc; ++i) {
                std::string k = "k" + std::to_string(i);
                char op = 'P';
                std::vector<zmq::message_t> req;
                req.emplace_back();
                req.emplace_back(&uid, sizeof(uid));
                req.emplace_back(&op, 1);
                req.emplace_back(k.data(), k.size());
                req.emplace_back(val.data(), val.size());
                zmq::send_multipart(dealer, req);
                std::vector<zmq::message_t> rep;
                (void)zmq::recv_multipart(dealer, std::back_inserter(rep));
            }
            auto t1 = std::chrono::steady_clock::now();
            const double us = std::chrono::duration<double, std::micro>(t1 - t0).count() / kRpc;
            std::cout << "[Wave 4 ZmqServer PUT RTT]      " << std::fixed << std::setprecision(2)
                      << us << " us/op (" << static_cast<int64_t>(1e6 / us) << " req/sec)\n";

            srv.stop();
        }
        std::filesystem::remove(wal);
    }

    return 0;
}
