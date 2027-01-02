#include <morphekv/morphekv.hpp>

#include <gtest/gtest.h>
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <vector>

using namespace morphekv;

TEST(MorpheKVWave2BTree, DifferentialInsertUpdateLookupErase) {
    BTreeIndex bt;
    std::map<std::string, uint64_t> oracle;

    std::mt19937_64 rng(0x5EED1234ULL);
    // Mix of short (<=8 bytes), shared-prefix (>8 bytes), and random keys
    std::vector<std::string> pool;
    pool.reserve(4000);
    for (int i = 0; i < 1500; ++i) {
        pool.push_back("k" + std::to_string(i));
    }
    for (int i = 0; i < 1500; ++i) {
        pool.push_back("tenant:prod:order:2026:" + std::to_string(100000 + i));
    }
    for (int i = 0; i < 1000; ++i) {
        pool.push_back("z_" + std::to_string(rng() % 50000));
    }

    // Phase 1: Random inserts & updates (exercises multi-level leaf + internal splits)
    for (int step = 0; step < 6000; ++step) {
        const std::string& k = pool[rng() % pool.size()];
        uint64_t v = static_cast<uint64_t>(step + 1);
        uint64_t prev_bt = 0;
        bool ins_bt = bt.insert_or_assign(k, v, &prev_bt);
        auto it = oracle.find(k);
        if (it == oracle.end()) {
            EXPECT_TRUE(ins_bt);
            oracle.emplace(k, v);
        } else {
            EXPECT_FALSE(ins_bt);
            EXPECT_EQ(prev_bt, it->second);
            it->second = v;
        }
        ASSERT_EQ(bt.size(), oracle.size());
    }

    // Verify all keys present & exact values
    for (const auto& [k, v] : oracle) {
        uint64_t got = 0;
        ASSERT_TRUE(bt.find(k, got)) << "Missing key: " << k;
        EXPECT_EQ(got, v);
    }

    // Phase 2: Prefix range scan parity
    std::vector<std::pair<std::string, uint64_t>> scanned;
    bt.scan_prefix("tenant:prod:order:2026:1005", 1000, [&](std::string_view k, uint64_t v) {
        scanned.emplace_back(std::string(k), v);
        return true;
    });
    std::vector<std::pair<std::string, uint64_t>> expected;
    for (auto it = oracle.lower_bound("tenant:prod:order:2026:1005"); it != oracle.end(); ++it) {
        if (it->first.rfind("tenant:prod:order:2026:1005", 0) != 0) break;
        expected.emplace_back(it->first, it->second);
    }
    EXPECT_EQ(scanned, expected);

    // Phase 3: Erase 90% of keys in shuffled order (exercises borrow, merge, root collapse)
    std::vector<std::string> keys;
    keys.reserve(oracle.size());
    for (const auto& [k, _] : oracle) keys.push_back(k);
    std::shuffle(keys.begin(), keys.end(), rng);

    const size_t to_erase = (keys.size() * 9) / 10;
    for (size_t i = 0; i < to_erase; ++i) {
        const auto& k = keys[i];
        uint64_t old_bt = 0;
        ASSERT_TRUE(bt.erase(k, &old_bt)) << "Failed erase for " << k;
        EXPECT_EQ(old_bt, oracle[k]);
        oracle.erase(k);
        EXPECT_EQ(bt.size(), oracle.size());
        uint64_t dummy = 0;
        EXPECT_FALSE(bt.find(k, dummy));
    }

    // Verify remaining 10% in sorted order via full scan
    std::vector<std::pair<std::string, uint64_t>> rem_bt;
    bt.scan_prefix("", 100000, [&](std::string_view k, uint64_t v) {
        rem_bt.emplace_back(std::string(k), v);
        return true;
    });
    std::vector<std::pair<std::string, uint64_t>> rem_oracle(oracle.begin(), oracle.end());
    EXPECT_EQ(rem_bt, rem_oracle);

    // Erase the rest down to empty
    for (size_t i = to_erase; i < keys.size(); ++i) {
        ASSERT_TRUE(bt.erase(keys[i]));
    }
    EXPECT_TRUE(bt.empty());
    EXPECT_EQ(bt.size(), 0u);
}

TEST(MorpheKVWave2BTree, ScanPrefixEarlyStop) {
    BTreeIndex bt;
    for (int i = 0; i < 10; ++i) {
        bt.insert_or_assign("pfx:" + std::to_string(i), static_cast<uint64_t>(100 + i));
    }

    constexpr size_t kStopAfter = 3;
    std::vector<std::pair<std::string, uint64_t>> seen;
    const size_t emitted = bt.scan_prefix("pfx:", 100, [&](std::string_view k, uint64_t v) {
        seen.emplace_back(std::string(k), v);
        return seen.size() < kStopAfter;
    });

    EXPECT_EQ(emitted, kStopAfter);
    ASSERT_EQ(seen.size(), kStopAfter);
    EXPECT_EQ(seen[0], (std::pair<std::string, uint64_t>{"pfx:0", 100}));
    EXPECT_EQ(seen[1], (std::pair<std::string, uint64_t>{"pfx:1", 101}));
    EXPECT_EQ(seen[2], (std::pair<std::string, uint64_t>{"pfx:2", 102}));
}

TEST(MorpheKVWave2Wal, Crc32IeeeStandardVectors) {
    // Standard IEEE 802.3 CRC32("123456789") == 0xCBF43926
    uint32_t crc = WriteAheadLog::compute_crc(static_cast<WalOp>('1'), "2345", "6789");
    EXPECT_EQ(crc, 0xCBF43926u);
}

TEST(MorpheKVWave2Wal, AppendBatchRecoverAndTruncateCorruptTail) {
    const std::string path = "/tmp/test_morphekv_wave2.wal";
    std::filesystem::remove(path);

    {
        WriteAheadLog wal(path);
        wal.append(WalOp::PUT, "k1", "v1");
        wal.append(WalOp::DELETE_, "k2", "");
        wal.append_batch({
            {WalOp::PUT, "bk1", "bv1"},
            {WalOp::PUT, "bk2", "bv2"},
            {WalOp::PATCH_I64, "cnt", "42"},
        });
        // Reject oversize key (>65535) cleanly without corrupting WAL
        std::string big_key(70000, 'x');
        EXPECT_THROW(wal.append(WalOp::PUT, big_key, "payload"), std::invalid_argument);
        // Max valid key (65535) must succeed
        std::string max_key(65535, 'm');
        wal.append(WalOp::PUT, max_key, "ok_max");
        wal.flush();
    }

    const uint64_t good_size = std::filesystem::file_size(path);
    // Append partial/corrupt trailing garbage to simulate power-loss crash
    {
        std::ofstream f(path, std::ios::binary | std::ios::app);
        const char garbage[17] = {0x12, 0x34, 0x56, 0x78, 0x01, 0x10, 0x00, 0x20, 0x00, 0x00, 0x00, 'b', 'a', 'd', 't', 'a', 'i'};
        f.write(garbage, sizeof(garbage));
    }
    EXPECT_GT(std::filesystem::file_size(path), good_size);

    {
        WriteAheadLog wal(path);
        std::vector<std::tuple<WalOp, std::string, std::string>> ops;
        size_t n = wal.recover([&](WalOp op, std::string_view k, std::string_view v) {
            ops.emplace_back(op, std::string(k), std::string(v));
        });
        ASSERT_EQ(n, 6u);
        ASSERT_EQ(ops.size(), 6u);
        EXPECT_EQ(std::get<1>(ops[0]), "k1");
        EXPECT_EQ(std::get<2>(ops[0]), "v1");
        EXPECT_EQ(std::get<0>(ops[1]), WalOp::DELETE_);
        EXPECT_EQ(std::get<1>(ops[2]), "bk1");
        EXPECT_EQ(std::get<1>(ops[3]), "bk2");
        EXPECT_EQ(std::get<0>(ops[4]), WalOp::PATCH_I64);
        EXPECT_EQ(std::get<1>(ops[5]).size(), 65535u);
        EXPECT_EQ(std::get<2>(ops[5]), "ok_max");
        // Corrupt tail was truncated cleanly
        EXPECT_EQ(wal.file_size(), good_size);
    }

    std::filesystem::remove(path);
}
