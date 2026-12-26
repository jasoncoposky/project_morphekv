#include "morphekv/store.hpp"
#include "morphekv/sync_manager.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace morphekv;

namespace {

std::string unique_wal_path(const char* tag) {
    static std::atomic<uint64_t> seq{0};
    auto p = std::filesystem::temp_directory_path() /
             ("morphekv_w3_" + std::string(tag) + "_" + std::to_string(seq.fetch_add(1)) + ".wal");
    std::filesystem::remove(p);
    return p.string();
}

// Deterministic in-memory bidirectional IMesh for active anti-entropy SyncManager tests
class InMemoryMeshBus {
public:
    struct Envelope {
        NodeID from;
        NodeID to;
        Lane lane;
        morphe::Buffer payload;
    };

    class Endpoint : public IMesh {
        InMemoryMeshBus& bus_;
        NodeID self_;
    public:
        Endpoint(InMemoryMeshBus& bus, NodeID self) : bus_(bus), self_(self) {}
        void send(NodeID target, Lane lane, morphe::Buffer payload) override {
            bus_.enqueue({self_, target, lane, std::move(payload)});
        }
        std::vector<NodeID> get_active_peers() override {
            return bus_.peers_of(self_);
        }
    };

    void attach(NodeID id, SyncManager* mgr) { managers_[id] = mgr; }

    void enqueue(Envelope env) { queue_.push(std::move(env)); }

    std::vector<NodeID> peers_of(NodeID self) const {
        std::vector<NodeID> out;
        for (const auto& [id, _] : managers_) {
            if (id != self) out.push_back(id);
        }
        return out;
    }

    size_t drain() {
        size_t delivered = 0;
        while (!queue_.empty()) {
            auto env = std::move(queue_.front());
            queue_.pop();
            auto it = managers_.find(env.to);
            if (it != managers_.end() && it->second) {
                it->second->handle_message(env.from, env.payload);
                ++delivered;
            }
        }
        return delivered;
    }

private:
    std::unordered_map<NodeID, SyncManager*> managers_;
    std::queue<Envelope> queue_;
};

} // namespace

TEST(Wave3StoreCodec, RoutingSpanAndPatchCodecs) {
    // Tag routing
    const auto sp1 = morphekv_store_routing_span(as_slice("order:{acct42}:item1"));
    EXPECT_TRUE(sp1.has_tag);
    EXPECT_EQ(std::string_view("order:{acct42}:item1").substr(sp1.offset, sp1.len), "acct42");

    // Meta suffix routes to same shard as base key
    EXPECT_EQ(morphekv_store_routing_shard(as_slice("doc1"), 8),
              morphekv_store_routing_shard(as_slice("doc1:meta"), 8));

    // Binary & legacy PATCH_I64 round-trip
    std::string buf(64, '\0');
    const int64_t n = morphekv_store_encode_patch_i64(
        as_slice("score"), -9876543210LL, as_mut_slice(buf.data(), buf.size()));
    ASSERT_EQ(n, 18);
    const auto d1 = morphekv_store_decode_patch_i64(as_slice(buf.data(), static_cast<size_t>(n)));
    ASSERT_TRUE(d1.ok);
    EXPECT_EQ(std::string_view(buf.data() + d1.field_off, static_cast<size_t>(d1.field_len)), "score");
    EXPECT_EQ(d1.val, -9876543210LL);

    const std::string legacy = "age:42";
    const auto d2 = morphekv_store_decode_patch_i64(as_slice(legacy));
    ASSERT_TRUE(d2.ok);
    EXPECT_EQ(legacy.substr(static_cast<size_t>(d2.field_off), static_cast<size_t>(d2.field_len)), "age");
    EXPECT_EQ(d2.val, 42);

    // Binary & legacy PATCH_STR round-trip
    const int64_t ns = morphekv_store_encode_patch_str(
        as_slice("name"), as_slice("MorpheKV"), as_mut_slice(buf.data(), buf.size()));
    ASSERT_EQ(ns, 5 + 4 + 8);
    const auto ds = morphekv_store_decode_patch_str(as_slice(buf.data(), static_cast<size_t>(ns)));
    ASSERT_TRUE(ds.ok);
    EXPECT_EQ(std::string_view(buf.data() + ds.field_off, static_cast<size_t>(ds.field_len)), "name");
    EXPECT_EQ(std::string_view(buf.data() + ds.val_off, static_cast<size_t>(ds.val_len)), "MorpheKV");
}

TEST(Wave3Engine, PutGetSidecarPatchMerkleRecovery) {
    const std::string path = unique_wal_path("basic");
    uint64_t hash_before = 0;
    {
        Engine db(path, 1);
        db.put("user1", R"({"age":20,"name":"alice"})");
        db.put("user2", R"({"age":30,"name":"bob"})");
        db.patch_int("user1", "age", 21);
        db.patch_str("user1", "name", "alicia");

        auto val = db.get("user1");
        ASSERT_GT(val.size(), 0u);
        EXPECT_EQ(val.get_i64(0, "age"), 21);
        EXPECT_EQ(val.get_str(0, "name"), "alicia");

        auto meta = db.get("user1:meta");
        ASSERT_GT(meta.size(), 0u);
        EXPECT_GT(meta.get_i64(0, "ts"), 0);

        hash_before = db.get_merkle_root_hash();
        EXPECT_NE(hash_before, 0u);
    }

    // Reopen from WAL: data + Merkle root must recover identically!
    {
        Engine db(path, 1);
        EXPECT_EQ(db.get_merkle_root_hash(), hash_before);
        auto val = db.get("user1");
        ASSERT_GT(val.size(), 0u);
        EXPECT_EQ(val.get_i64(0, "age"), 21);
        EXPECT_EQ(val.get_str(0, "name"), "alicia");
    }
    std::filesystem::remove(path);
}

TEST(Wave3Engine, CasContentionTtlAndWalRecovery) {
    const std::string path = unique_wal_path("cas_ttl");
    {
        Engine db(path, 1);

        // Create-if-absent
        auto r1 = db.cas_put("ref:main", R"({"head":"c1"})", 0);
        ASSERT_TRUE(r1.ok);
        ASSERT_NE(r1.new_hash, 0u);

        auto r2 = db.cas_put("ref:main", R"({"head":"c2"})", 0);
        ASSERT_FALSE(r2.ok);
        EXPECT_EQ(r2.actual_hash, r1.new_hash);

        auto r3 = db.cas_put("ref:main", R"({"head":"c2"})", r1.new_hash + 1);
        ASSERT_FALSE(r3.ok);

        auto r4 = db.cas_put("ref:main", R"({"head":"c2"})", r1.new_hash);
        ASSERT_TRUE(r4.ok);
        EXPECT_EQ(db.get("ref:main").get_str(0, "head"), "c2");

        // 8-thread CAS increment contention
        ASSERT_TRUE(db.cas_put("counter", R"({"v":0})", 0).ok);
        constexpr int kThreads = 8;
        constexpr int kIters = 120;
        std::vector<std::thread> workers;
        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&]() {
                for (int i = 0; i < kIters; ++i) {
                    for (;;) {
                        auto blob = db.get_blob("counter");
                        ASSERT_NE(blob, nullptr);
                        const uint64_t h = blob->content_hash();
                        const int64_t v = blob->buf_.get_i64(0, morphe::HashedKey("v"));
                        auto res = db.cas_put("counter", R"({"v":)" + std::to_string(v + 1) + "}", h);
                        if (res.ok) break;
                    }
                }
            });
        }
        for (auto& th : workers) th.join();
        EXPECT_EQ(db.get("counter").get_i64(0, "v"), kThreads * kIters);

        // TTL expiration, prefix scan filtering, CAS on expired key, sweep & WAL recovery
        db.put("lock:{ov1}:1", R"({"holder":1})", ADMIN_UID, 60);
        db.put("lock:{ov1}:2", R"({"holder":2})", ADMIN_UID, 5000);
        EXPECT_EQ(db.scan_prefix_kv("lock:{ov1}:", "", 10).size(), 2u);

        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        EXPECT_EQ(db.get("lock:{ov1}:1").size(), 0u);
        EXPECT_GT(db.get("lock:{ov1}:2").size(), 0u);
        auto rows = db.scan_prefix_kv("lock:{ov1}:", "", 10);
        ASSERT_EQ(rows.size(), 1u);
        EXPECT_EQ(rows[0].first, "lock:{ov1}:2");

        auto cas_exp = db.cas_put("lock:{ov1}:1", R"({"holder":9})", 0, ADMIN_UID, 50);
        ASSERT_TRUE(cas_exp.ok);
        std::this_thread::sleep_for(std::chrono::milliseconds(70));
        EXPECT_GE(db.sweep_expired_keys(), 1u);
    }

    // Reopen WAL and verify TTLs survived recovery
    {
        Engine db(path, 1);
        EXPECT_EQ(db.get("lock:{ov1}:1").size(), 0u);
        EXPECT_GT(db.get("lock:{ov1}:2").size(), 0u);
    }
    std::filesystem::remove(path);
}

TEST(Wave3Engine, PrefixMaxKeyWith0xFFAndBatchPutGetAndAcls) {
    const std::string path = unique_wal_path("prefix_acl");
    {
        Engine db(path, 1);

        // Trailing 0xFF edge cases
        EXPECT_TRUE(db.get_max_key_with_prefix("").empty());
        const std::string pfx_ff("bin\xFF", 4);
        const std::string k_fe("bin\xFE_lo", 7);
        const std::string k_ff1("bin\xFF_1", 6);
        const std::string k_ff2("bin\xFF_2", 6);
        const std::string k_bio("bio_hi");
        db.put(k_fe, R"({"v":0})");
        db.put(k_ff1, R"({"v":1})");
        db.put(k_ff2, R"({"v":2})");
        db.put(k_bio, R"({"v":3})");
        EXPECT_EQ(db.get_max_key_with_prefix(pfx_ff), k_ff2);

        const std::string pfx_only_ff("\xFF\xFF", 2);
        const std::string k_only_ff1("\xFF\xFF_a", 4);
        const std::string k_only_ff2("\xFF\xFF_z", 4);
        db.put(k_only_ff1, R"({"v":1})");
        db.put(k_only_ff2, R"({"v":2})");
        EXPECT_EQ(db.get_max_key_with_prefix(pfx_only_ff), k_only_ff2);

        // System hooks: register user + ACL
        db.put("sys:u:101", R"({"name":"alice","public_key":"pk_alice"})");
        db.put("sys:acl:101:tenantA:", "READ,WRITE");
        auto u = db.credentials().get_user_by_key("pk_alice");
        ASSERT_TRUE(u.has_value());
        EXPECT_EQ(u->uid, 101u);

        db.put("tenantA:doc1", R"({"ok":1})", 101);
        EXPECT_GT(db.get("tenantA:doc1", 101).size(), 0u);
        EXPECT_THROW(db.put("tenantB:doc1", R"({"ok":1})", 101), std::runtime_error);
        EXPECT_EQ(db.get("tenantB:doc1", 101).size(), 0u);

        // Batch put & batch get
        morphe::Buffer b;
        b.init_object();
        b.set_str(0, "bp:1", R"({"x":10})");
        b.set_str(0, "bp:2", R"({"x":20})");
        db.batch_put(b);
        auto bg = db.batch_get({"bp:1", "bp:2"});
        EXPECT_GT(bg.size(), 0u);
        EXPECT_EQ(db.get("bp:1").get_i64(0, "x"), 10);
        EXPECT_EQ(db.get("bp:2").get_i64(0, "x"), 20);

        // Compaction preserves live keys and prunes expired tombstones
        ASSERT_TRUE(db.del("bp:1"));
        ASSERT_TRUE(db.compact_wal(/*tombstone_ttl_ms=*/0));
        EXPECT_EQ(db.get("bp:1").size(), 0u);
        EXPECT_EQ(db.get("bp:2").get_i64(0, "x"), 20);

        // Zero-value prefix key enumeration across all shards
        db.put("pfx:c", R"({"v":3})");
        db.put("pfx:a", R"({"v":1})");
        db.put("pfx:b", R"({"v":2})");
        db.put("other:x", R"({"v":9})");
        ASSERT_TRUE(db.del("pfx:b"));
        auto keys = db.get_prefix_keys_all_shards("pfx:");
        ASSERT_EQ(keys.size(), 2u);
        EXPECT_EQ(keys[0], "pfx:a");
        EXPECT_EQ(keys[1], "pfx:c");
        auto lim_keys = db.get_prefix_keys_all_shards("pfx:", 1);
        ASSERT_EQ(lim_keys.size(), 1u);
        EXPECT_EQ(lim_keys[0], "pfx:a");
    }
    std::filesystem::remove(path);
}

TEST(Wave3Engine, LwwConflictResolutionAndActiveAntiEntropySync) {
    const std::string pathA = unique_wal_path("sync_a");
    const std::string pathB = unique_wal_path("sync_b");
    {
        Engine engineA(pathA, 1);
        Engine engineB(pathB, 2);

        // LWW rejects stale mutations
        Mutation m1;
        m1.key = "lww_k";
        std::string v1 = R"({"v":"newer"})";
        m1.value.assign(v1.begin(), v1.end());
        m1.timestamp = {1000, 0, 1};
        engineA.apply_mutation(m1);

        Mutation m_stale;
        m_stale.key = "lww_k";
        std::string v_stale = R"({"v":"stale"})";
        m_stale.value.assign(v_stale.begin(), v_stale.end());
        m_stale.timestamp = {900, 5, 2};
        engineA.apply_mutation(m_stale);
        EXPECT_EQ(engineA.get("lww_k").get_str(0, "v"), "newer");

        // Active anti-entropy Merkle sync between Node A and Node B
        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint epA(bus, 1);
        InMemoryMeshBus::Endpoint epB(bus, 2);
        SyncManager syncA(epA, engineA, 1);
        SyncManager syncB(epB, engineB, 2);
        bus.attach(1, &syncA);
        bus.attach(2, &syncB);

        engineA.put("divergent_1", R"({"val":"exists_1"})");
        engineA.put("divergent_2", R"({"val":"exists_2"})");
        EXPECT_EQ(engineB.get("divergent_1").size(), 0u);

        // Trigger gossip from A -> B and drain all Merkle tree drill-down + bucket + value messages
        syncA.send_sync_init(2);
        const size_t msgs = bus.drain();
        EXPECT_GT(msgs, 0u);

        ASSERT_GT(engineB.get("divergent_1").size(), 0u);
        EXPECT_EQ(engineB.get("divergent_1").get_str(0, "val"), "exists_1");
        EXPECT_EQ(engineB.get("divergent_2").get_str(0, "val"), "exists_2");
        EXPECT_EQ(engineB.get("lww_k").get_str(0, "v"), "newer");
        EXPECT_EQ(engineA.get_merkle_root_hash(), engineB.get_merkle_root_hash());

        // Deletion tombstone propagation via anti-entropy sync
        ASSERT_TRUE(engineA.del("divergent_1"));
        EXPECT_NE(engineA.get_merkle_root_hash(), engineB.get_merkle_root_hash());

        // B gossips with A (or A gossips with B) -> B discovers divergent bucket & pulls tombstone
        syncA.send_sync_init(2);
        bus.drain();
        EXPECT_EQ(engineB.get("divergent_1").size(), 0u);
        EXPECT_EQ(engineA.get_merkle_root_hash(), engineB.get_merkle_root_hash());
    }
    std::filesystem::remove(pathA);
    std::filesystem::remove(pathB);
}
