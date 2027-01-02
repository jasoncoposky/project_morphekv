#include <morphekv/morphekv.hpp>

#include <gtest/gtest.h>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

using namespace morphekv;

TEST(MorpheKVWave1Key, MetaKeyBuildStripPrefix) {
    EXPECT_EQ(KeyBuilder::meta_key("user:42"), "user:42:meta");
    EXPECT_EQ(KeyBuilder::meta_key(""), ":meta");

    char stack_dst[32];
    int64_t n = KeyBuilder::meta_key_into("alpha", stack_dst, sizeof(stack_dst));
    ASSERT_EQ(n, 10);
    EXPECT_EQ(std::string_view(stack_dst, static_cast<size_t>(n)), "alpha:meta");

    // Too small destination fails safely with -1
    EXPECT_EQ(KeyBuilder::meta_key_into("alpha", stack_dst, 9), -1);

    EXPECT_TRUE(KeyBuilder::is_meta("alpha:meta"));
    EXPECT_TRUE(KeyBuilder::is_meta(":meta"));
    EXPECT_FALSE(KeyBuilder::is_meta("alpha"));
    EXPECT_FALSE(KeyBuilder::is_meta("meta"));
    EXPECT_EQ(KeyBuilder::strip_meta("alpha:meta"), "alpha");
    EXPECT_EQ(KeyBuilder::strip_meta("alpha"), "alpha");

    EXPECT_TRUE(KeyBuilder::has_prefix("tenant:a:key1", "tenant:a:"));
    EXPECT_TRUE(KeyBuilder::has_prefix("abc", ""));
    EXPECT_FALSE(KeyBuilder::has_prefix("ab", "abc"));
    EXPECT_FALSE(KeyBuilder::has_prefix("tenant:b:key1", "tenant:a:"));
}

TEST(MorpheKVWave1Clock, MonotonicityAndCausality) {
    HybridLogicalClock clock(7);
    Timestamp t1 = clock.now(1000000);
    Timestamp t2 = clock.now(1000000);
    EXPECT_GT(t2, t1);
    EXPECT_EQ(t1.wall_time, 1000000);
    EXPECT_EQ(t1.logical, 0u);
    EXPECT_EQ(t2.logical, 1u);
    EXPECT_EQ(t2.node_id, 7u);

    // Receive message from future
    Timestamp remote{t2.wall_time + 5000, 3, 2};
    clock.update(remote, 1000000);
    Timestamp t3 = clock.now(1000000);
    EXPECT_GE(t3.wall_time, remote.wall_time);
    EXPECT_GT(t3, remote);
    EXPECT_EQ(t3.logical, 5u);
}

TEST(MorpheKVWave1Clock, LogicalOverflowRollsWallTime) {
    uint64_t packed = morphekv_hlc_pack(1000, 4095);
    EXPECT_EQ(morphekv_hlc_unpack_wall(packed), 1000);
    EXPECT_EQ(morphekv_hlc_unpack_logical(packed), 4095u);

    uint64_t next = morphekv_hlc_step_send(packed, 500);
    EXPECT_EQ(morphekv_hlc_unpack_wall(next), 1001);
    EXPECT_EQ(morphekv_hlc_unpack_logical(next), 0u);
    EXPECT_GT(next, packed);
}

TEST(MorpheKVWave1Clock, ThreadLocalFutureSkewNoSpin) {
    HybridLogicalClock clock(1);
    Timestamp base = clock.now();
    Timestamp future_remote{base.wall_time + 3600LL * 1000000LL, 5, 2};
    clock.update(future_remote);

    constexpr int kThreads = 4;
    constexpr int kOpsPerThread = 500;
    std::vector<std::vector<Timestamp>> per_thread(kThreads);
    auto t0 = std::chrono::steady_clock::now();

    std::vector<std::thread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            ThreadLocalClock local(&clock);
            per_thread[t].reserve(kOpsPerThread);
            for (int i = 0; i < kOpsPerThread; ++i) {
                per_thread[t].push_back(local.now());
            }
        });
    }
    for (auto& w : workers) w.join();

    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
    EXPECT_LT(elapsed_ms, 1000);

    for (int t = 0; t < kThreads; ++t) {
        Timestamp prev = future_remote;
        for (const auto& ts : per_thread[t]) {
            EXPECT_GT(ts, prev);
            prev = ts;
        }
    }
}

TEST(MorpheKVWave1Merkle, EmptyHashParityAndXorCancellation) {
    // Verify XXH3_64bits empty-input boundary contract against linked libxxhash v0.8.2
    static_assert(0x2d06800538d394c2ULL == 3244421341483603138ULL);
    EXPECT_EQ(morphekv_xxh3_64(as_slice("")), 0x2d06800538d394c2ULL);
    EXPECT_EQ(morphekv_xxh3_64(telos_slice_u8{nullptr, 0}), 0x2d06800538d394c2ULL);

    MerkleTree tree;

    // Exact bit-for-bit parity with L3KV MerkleTree empty root hash
    uint64_t h_empty = tree.get_root_hash();
    EXPECT_EQ(h_empty, 6781785555576706455ULL);

    tree.apply_delta("k1", 0xAA);
    uint64_t r1 = tree.get_root_hash();
    EXPECT_NE(r1, h_empty);

    // XOR cancellation returns exact empty root hash
    tree.apply_delta("k1", 0xAA);
    EXPECT_EQ(tree.get_root_hash(), h_empty);

    // Order-independent concurrent XOR updates
    std::vector<std::thread> workers;
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&, t]() {
            for (int i = 0; i < 1000; ++i) {
                std::string k = "key_" + std::to_string(t) + "_" + std::to_string(i);
                uint64_t delta = static_cast<uint64_t>(t * 10000 + i + 1);
                tree.apply_delta(k, delta);
                tree.apply_delta(k, delta);
            }
        });
    }
    for (auto& w : workers) w.join();
    EXPECT_EQ(tree.get_root_hash(), h_empty);
}

TEST(MorpheKVWave1ReplLog, BoundedRingDropOldestAndBatchPop) {
    ReplicationLog log(4);
    EXPECT_TRUE(log.empty());

    for (int i = 0; i < 6; ++i) {
        Mutation m;
        m.timestamp = Timestamp{100 + i, 0, 1};
        m.key = "k" + std::to_string(i);
        m.value = {static_cast<uint8_t>(i)};
        log.append(std::move(m));
    }

    EXPECT_EQ(log.size(), 4u);
    EXPECT_EQ(log.dropped_total(), 2u);

    auto b1 = log.pop_batch(2);
    ASSERT_EQ(b1.size(), 2u);
    EXPECT_EQ(b1[0].key, "k2");
    EXPECT_EQ(b1[1].key, "k3");

    auto b2 = log.pop_batch(10);
    ASSERT_EQ(b2.size(), 2u);
    EXPECT_EQ(b2[0].key, "k4");
    EXPECT_EQ(b2[1].key, "k5");
    EXPECT_TRUE(log.empty());
}
