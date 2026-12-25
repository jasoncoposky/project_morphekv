#include "morphekv/cdc_bus.hpp"
#include "morphekv/mesh.hpp"
#include "morphekv/store.hpp"
#include "morphekv/sync_manager.hpp"
#include "morphekv/zmq_server.hpp"

#include <gtest/gtest.h>
#include <zmq.hpp>
#include <zmq_addon.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

using namespace morphekv;
using namespace morphe::literals;

namespace {

std::string unique_wal(const char* tag) {
    static std::atomic<uint64_t> seq{0};
    auto p = std::filesystem::temp_directory_path() /
             ("morphekv_w4_" + std::string(tag) + "_" + std::to_string(seq.fetch_add(1)) + ".wal");
    std::filesystem::remove(p);
    return p.string();
}

struct RecvCdc {
    std::string topic;
    morphe::Buffer env;
};

bool recv_cdc(zmq::socket_t& sub, RecvCdc& out, int timeout_ms = 2000) {
    sub.set(zmq::sockopt::rcvtimeo, timeout_ms);
    std::vector<zmq::message_t> frames;
    auto res = zmq::recv_multipart(sub, std::back_inserter(frames));
    if (!res || frames.size() != 2) return false;
    out.topic.assign(static_cast<const char*>(frames[0].data()), frames[0].size());
    out.env = morphe::Buffer(static_cast<const uint8_t*>(frames[1].data()), frames[1].size());
    return true;
}

std::string zmq_rpc(zmq::socket_t& dealer, uint32_t uid, char op,
                    const std::vector<std::string>& args) {
    std::vector<zmq::message_t> out;
    out.emplace_back(); // empty delimiter
    out.emplace_back(&uid, sizeof(uid));
    out.emplace_back(&op, 1);
    for (const auto& a : args) {
        out.emplace_back(a.data(), a.size());
    }
    zmq::send_multipart(dealer, out);

    std::vector<zmq::message_t> rep;
    auto r = zmq::recv_multipart(dealer, std::back_inserter(rep));
    if (!r || rep.size() < 2) return "";
    return std::string(static_cast<const char*>(rep.back().data()), rep.back().size());
}

} // namespace

TEST(Wave4CredsAndAuth, PrincipalPropagationAndConstantTimeSecret) {
    EXPECT_EQ(morphekv_creds_effective_uid(101, 0), 101u); // No escalation!
    EXPECT_EQ(morphekv_creds_effective_uid(0, 101), 101u);   // Admin propagates
    EXPECT_EQ(morphekv_creds_effective_uid(INTERNAL_UID, 202), 202u);

    EXPECT_TRUE(morphekv_server_check_secret(as_slice("s3cr3t!"), as_slice("s3cr3t!")));
    EXPECT_FALSE(morphekv_server_check_secret(as_slice("s3cr3t?"), as_slice("s3cr3t!")));
    EXPECT_FALSE(morphekv_server_check_secret(as_slice("short"), as_slice("s3cr3t!")));

    CredentialManager cm;
    ASSERT_TRUE(cm.register_user(101, "US-Cluster-1", "pk_101"));
    EXPECT_FALSE(cm.register_user(101, "Dup", "pk_dup"));
    cm.set_acl(101, "n:{us:", Permission::WRITE);
    cm.set_acl(101, "n:{us:admin:", Permission::ADMIN);
    cm.set_acl(101, "*", Permission::READ);

    EXPECT_EQ(cm.check_permission(101, "n:{us:admin:keys}"), Permission::ADMIN);
    EXPECT_EQ(cm.check_permission(101, "n:{us:user1}"), Permission::WRITE);
    EXPECT_EQ(cm.check_permission(101, "other:key"), Permission::READ);
}

TEST(Wave4CdcBus, LiveZmqPubSubEndToEnd) {
    const std::string wal = unique_wal("cdc");
    {
        Engine db(wal, 42);
        EXPECT_FALSE(db.is_cdc_enabled());
        db.put("pre:key", R"({"hello":"world"})");

        ASSERT_TRUE(db.enable_cdc("tcp://127.0.0.1:0"));
        ASSERT_TRUE(db.is_cdc_enabled());
        const std::string ep = db.cdc_bus()->bound_endpoint();
        ASSERT_FALSE(ep.empty());

        zmq::context_t ctx(1);
        zmq::socket_t sub_all(ctx, zmq::socket_type::sub);
        sub_all.connect(ep);
        sub_all.set(zmq::sockopt::subscribe, "kv.");

        zmq::socket_t sub_del(ctx, zmq::socket_type::sub);
        sub_del.connect(ep);
        sub_del.set(zmq::sockopt::subscribe, "kv.del.");

        std::this_thread::sleep_for(std::chrono::milliseconds(120));

        db.put("ws:mod:math", R"({"kind":"module","name":"math"})");
        auto v0 = db.get_view("ws:mod:math");
        ASSERT_NE(v0, nullptr);
        ASSERT_TRUE(db.cas_put("ws:mod:math", R"({"kind":"module","ver":2})", v0->content_hash()).ok);
        db.patch_int("ws:mod:math", "ver", 3);
        db.patch_str("ws:mod:math", "status", "verified");

        morphe::Buffer batch;
        batch.init_object();
        batch.set_str(0, "ws:sym:add"_hk, R"({"fn":"add"})");
        batch.set_str(0, "ws:sym:sub"_hk, R"({"fn":"sub"})");
        db.batch_put(batch);
        ASSERT_TRUE(db.del("ws:sym:sub"));

        std::vector<RecvCdc> evs;
        for (int i = 0; i < 7; ++i) {
            RecvCdc r;
            ASSERT_TRUE(recv_cdc(sub_all, r));
            evs.push_back(std::move(r));
        }

        int64_t prev_seq = 0;
        for (const auto& ev : evs) {
            auto v = ev.env.try_get_i64(0, "v"_hk);
            auto seq = ev.env.try_get_i64(0, "seq"_hk);
            auto wall = ev.env.try_get_i64(0, "hlc_wall"_hk);
            auto node = ev.env.try_get_i64(0, "hlc_node"_hk);
            ASSERT_TRUE(v && *v == 1);
            ASSERT_TRUE(seq && *seq > prev_seq);
            ASSERT_TRUE(wall && *wall > 0);
            ASSERT_TRUE(node && *node == 42);
            prev_seq = *seq;
        }
        EXPECT_EQ(evs[0].topic, "kv.put.ws:mod:math");
        EXPECT_EQ(evs[2].topic, "kv.patch.ws:mod:math");
        EXPECT_EQ(evs[2].env.try_get_i64(0, "val_i64"_hk), 3);
        EXPECT_EQ(evs[3].env.try_get_str(0, "val_str"_hk), "verified");
        EXPECT_EQ(evs[6].topic, "kv.del.ws:sym:sub");

        RecvCdc del_ev;
        ASSERT_TRUE(recv_cdc(sub_del, del_ev));
        EXPECT_EQ(del_ev.topic, "kv.del.ws:sym:sub");
        EXPECT_EQ(db.cdc_bus()->dropped_count(), 0u);
        db.disable_cdc();
    }
    std::filesystem::remove(wal);
}

TEST(Wave4TcpMesh, ConcurrencyLargePayloadAndLiveAntiEntropySync) {
    // 1. 4-thread 2,000-msg concurrency + 1 MB payload over real POSIX TCP loopback
    {
        TcpMesh server(10, 0);
        std::atomic<int> received{0};
        std::atomic<bool> got_large{false};
        server.set_on_message([&](NodeID from, Lane lane, const morphe::Buffer& pay) {
            if (from != 20) return;
            if (lane == Lane::Heavy && pay.size() == 1024 * 1024) {
                if (pay.data()[0] == 'A' && pay.data()[pay.size() - 1] == 'A') {
                    got_large.store(true, std::memory_order_release);
                }
            } else {
                received.fetch_add(1, std::memory_order_relaxed);
            }
        });
        server.listen();

        TcpMesh client(20, 0);
        client.connect(10, "127.0.0.1", server.bound_port());

        constexpr int kThreads = 4;
        constexpr int kMsgs = 500;
        std::vector<std::thread> senders;
        for (int t = 0; t < kThreads; ++t) {
            senders.emplace_back([&, t]() {
                for (int m = 0; m < kMsgs; ++m) {
                    std::string s = "T" + std::to_string(t) + ":M" + std::to_string(m);
                    std::vector<uint8_t> bytes(s.begin(), s.end());
                    client.send(10, (m % 2 == 0) ? Lane::Standard : Lane::Express,
                                morphe::Buffer(std::move(bytes)));
                }
            });
        }
        for (auto& th : senders) th.join();

        std::vector<uint8_t> big(1024 * 1024, 'A');
        client.send(10, Lane::Heavy, morphe::Buffer(std::move(big)));

        for (int i = 0; i < 100; ++i) {
            if (received.load() == kThreads * kMsgs && got_large.load()) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        EXPECT_EQ(received.load(), kThreads * kMsgs);
        EXPECT_TRUE(got_large.load());
        client.stop();
        server.stop();
    }

    // 2. Live 2-node TCP anti-entropy Merkle sync
    const std::string walA = unique_wal("mesh_sync_a");
    const std::string walB = unique_wal("mesh_sync_b");
    {
        Engine engineA(walA, 1);
        Engine engineB(walB, 2);
        TcpMesh meshA(1, 0);
        TcpMesh meshB(2, 0);
        SyncManager syncA(meshA, engineA, 1);
        SyncManager syncB(meshB, engineB, 2);

        meshA.set_on_message([&](NodeID from, Lane, const morphe::Buffer& p) {
            if (morphekv_mesh_is_sync_payload(as_slice(p.data(), p.size()))) {
                syncA.handle_message(from, p);
            }
        });
        meshB.set_on_message([&](NodeID from, Lane, const morphe::Buffer& p) {
            if (morphekv_mesh_is_sync_payload(as_slice(p.data(), p.size()))) {
                syncB.handle_message(from, p);
            }
        });

        meshA.listen();
        meshB.listen();
        meshA.connect(2, "127.0.0.1", meshB.bound_port());
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        engineA.put("tcp_repaired", R"({"status":"synced"})");
        syncA.send_sync_init(2);

        for (int i = 0; i < 100; ++i) {
            if (engineB.get("tcp_repaired").size() > 0) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        auto valB = engineB.get("tcp_repaired");
        ASSERT_GT(valB.size(), 0u);
        EXPECT_EQ(valB.get_str(0, "status"), "synced");
        EXPECT_EQ(engineA.get_merkle_root_hash(), engineB.get_merkle_root_hash());

        meshA.stop();
        meshB.stop();
    }
    std::filesystem::remove(walA);
    std::filesystem::remove(walB);
}

TEST(Wave4ZmqServer, AuthPrincipalPropagationAndCrudRpcs) {
    const std::string wal = unique_wal("zmq_srv");
    {
        Engine db(wal, 7);
        db.put("sys:u:101", R"({"name":"alice","public_key":"pk_a"})");
        db.put("sys:acl:101:alice:", "READ,WRITE");

        ZmqServer srv(&db, "127.0.0.1", 0);
        srv.set_secret("topsecret");
        ASSERT_TRUE(srv.start_background());
        const std::string ep = srv.bound_endpoint();
        ASSERT_FALSE(ep.empty());

        zmq::context_t ctx(1);
        zmq::socket_t dealer(ctx, zmq::socket_type::dealer);
        dealer.set(zmq::sockopt::routing_id, "client-alice");
        dealer.set(zmq::sockopt::rcvtimeo, 2000);
        dealer.connect(ep);

        // Unauthenticated GET rejected
        EXPECT_EQ(zmq_rpc(dealer, 101, 'G', {"alice:k1"}), "ERR_UNAUTH");

        // Wrong secret rejected
        EXPECT_EQ(zmq_rpc(dealer, 0, 'A', {"101", "wrong"}), "ERR_AUTH");

        // Valid AUTH succeeds for UID 101
        EXPECT_EQ(zmq_rpc(dealer, 0, 'A', {"101", "topsecret"}), "OK");

        // Allowed write under alice: prefix (even if client tries spoofing uid=0!)
        EXPECT_EQ(zmq_rpc(dealer, 0, 'P', {"alice:k1", R"({"v":42})"}), "OK");

        // Forbidden write outside alice: prefix — Z3-proved non-escalation blocks uid=0 spoof!
        EXPECT_EQ(zmq_rpc(dealer, 0, 'P', {"admin:secret", R"({"v":99})"}), "ERR_FORBIDDEN");

        // Read back alice:k1
        std::string raw = zmq_rpc(dealer, 101, 'G', {"alice:k1"});
        ASSERT_GT(raw.size(), 0u);
        morphe::Buffer mbuf(reinterpret_cast<const uint8_t*>(raw.data()), raw.size());
        EXPECT_EQ(mbuf.get_i64(0, "v"), 42);

        // MGET + DEL
        std::string mraw = zmq_rpc(dealer, 101, 'M', {"alice:k1"});
        ASSERT_GT(mraw.size(), 0u);
        EXPECT_EQ(zmq_rpc(dealer, 101, 'D', {"alice:k1"}), "OK");
        EXPECT_EQ(zmq_rpc(dealer, 101, 'G', {"alice:k1"}), "");

        srv.stop();
    }
    std::filesystem::remove(wal);
}
