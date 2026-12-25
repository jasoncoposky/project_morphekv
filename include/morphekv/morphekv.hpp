#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

// Generated Z3-verified Telos C-ABI header
#include "morphekv_telos.h"

namespace morphekv {

inline telos_slice_u8 as_slice(std::string_view sv) noexcept {
    return telos_slice_u8{
        reinterpret_cast<const uint8_t*>(sv.data()),
        static_cast<int64_t>(sv.size())};
}

inline telos_slice_u8 as_slice(const void* data, size_t len) noexcept {
    return telos_slice_u8{
        static_cast<const uint8_t*>(data),
        static_cast<int64_t>(len)};
}

inline telos_mut_slice_u8 as_mut_slice(void* data, size_t len) noexcept {
    return telos_mut_slice_u8{
        static_cast<uint8_t*>(data),
        static_cast<int64_t>(len)};
}

// ============================================================================
// Wave 1.1: Zero-Copy KeyBuilder (morphekv_key.telos)
// ============================================================================
class KeyBuilder {
public:
    static constexpr size_t kMetaSuffixLen = 5;

    static int64_t meta_key_into(std::string_view key, char* dst, size_t dst_cap) noexcept {
        return morphekv_key_build_meta(as_slice(key), as_mut_slice(dst, dst_cap));
    }

    static std::string_view meta_key(std::string_view key) {
        thread_local std::string buf;
        const int64_t needed = morphekv_key_meta_len(static_cast<int64_t>(key.size()));
        buf.resize(static_cast<size_t>(needed));
        morphekv_key_build_meta(
            as_slice(key),
            as_mut_slice(buf.data(), static_cast<size_t>(needed)));
        return buf;
    }

    static bool is_meta(std::string_view key) noexcept {
        return morphekv_key_is_meta(as_slice(key));
    }

    static std::string_view strip_meta(std::string_view key) noexcept {
        const int64_t base_len = morphekv_key_strip_meta_len(as_slice(key));
        return key.substr(0, static_cast<size_t>(base_len));
    }

    static bool has_prefix(std::string_view key, std::string_view prefix) noexcept {
        return morphekv_key_has_prefix(as_slice(key), as_slice(prefix));
    }
};

// ============================================================================
// Wave 1.2: Hybrid Logical Clock (morphekv_clock.telos)
// ============================================================================
struct Timestamp {
    int64_t wall_time{0};
    uint32_t logical{0};
    uint32_t node_id{0};

    bool operator==(const Timestamp& o) const noexcept {
        return wall_time == o.wall_time && logical == o.logical && node_id == o.node_id;
    }
    bool operator!=(const Timestamp& o) const noexcept { return !(*this == o); }
    bool operator<(const Timestamp& o) const noexcept {
        if (wall_time != o.wall_time) return wall_time < o.wall_time;
        if (logical != o.logical) return logical < o.logical;
        return node_id < o.node_id;
    }
    bool operator>(const Timestamp& o) const noexcept { return o < *this; }
    bool operator<=(const Timestamp& o) const noexcept { return !(o < *this); }
    bool operator>=(const Timestamp& o) const noexcept { return !(*this < o); }
};

static_assert(sizeof(Timestamp) == sizeof(MorphekvTimestamp),
              "Timestamp ABI must match Telos MorphekvTimestamp");

inline int64_t physical_time_us() noexcept {
    using namespace std::chrono;
    return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

class HybridLogicalClock {
    MorphekvHlcState state_{};

public:
    explicit HybridLogicalClock(uint32_t node_id) noexcept {
        morphekv_hlc_init(&state_, node_id);
    }

    Timestamp now(int64_t phys_now = physical_time_us()) noexcept {
        MorphekvTimestamp raw{};
        const int64_t warn_diff = morphekv_hlc_now(&state_, phys_now, &raw);
        if (warn_diff > 5000000) {
            std::cerr << "[HLC] WARNING: Physical clock lagging logical clock by "
                      << (warn_diff / 1000) << "ms. (System clock moved backwards?)\n";
        }
        return Timestamp{raw.wall_time, raw.logical, raw.node_id};
    }

    void update(const Timestamp& incoming, int64_t phys_now = physical_time_us()) noexcept {
        morphekv_hlc_update(&state_, incoming.wall_time, incoming.logical, phys_now);
    }

    int64_t reserve_logical(int64_t for_phys_time, int count,
                            int64_t phys_now = physical_time_us()) noexcept {
        return morphekv_hlc_reserve_logical(&state_, for_phys_time, phys_now, count);
    }

    bool reserve_batch(int64_t min_phys_time, uint32_t count,
                       int64_t& out_wall_time, uint32_t& out_start_logical,
                       int64_t phys_now = physical_time_us()) noexcept {
        return morphekv_hlc_reserve_batch(
            &state_, min_phys_time, phys_now, count, &out_wall_time, &out_start_logical);
    }

    uint32_t get_node_id() const noexcept { return state_.node_id; }
    const MorphekvHlcState* raw_state() const noexcept { return &state_; }
};

class ThreadLocalClock {
    HybridLogicalClock* global_clock_;
    MorphekvTlcState tlc_{};

public:
    explicit ThreadLocalClock(HybridLogicalClock* global) noexcept
        : global_clock_(global) {
        morphekv_tlc_init(&tlc_);
    }

    Timestamp now(int64_t phys_now = physical_time_us()) noexcept {
        MorphekvTimestamp raw{};
        morphekv_tlc_now(&tlc_, global_clock_->raw_state(), phys_now, &raw);
        return Timestamp{raw.wall_time, raw.logical, raw.node_id};
    }

    void update(const Timestamp& incoming, int64_t phys_now = physical_time_us()) noexcept {
        global_clock_->update(incoming, phys_now);
        morphekv_tlc_invalidate(&tlc_);
    }
};

// ============================================================================
// Wave 1.3: Lazy 5-Level Merkle Tree (morphekv_merkle.telos)
// ============================================================================
inline uint64_t xxh3_64(const void* data, size_t len) noexcept {
    return morphekv_xxh3_64(as_slice(data, len));
}

inline uint64_t xxh3_64(std::string_view s) noexcept {
    return morphekv_xxh3_64(as_slice(s));
}

class MerkleTree {
    MerkleTreeH handle_{nullptr};

public:
    MerkleTree() : handle_(morphekv_merkle_create()) {}
    ~MerkleTree() {
        if (handle_) {
            morphekv_merkle_destroy(handle_);
        }
    }

    MerkleTree(const MerkleTree&) = delete;
    MerkleTree& operator=(const MerkleTree&) = delete;

    MerkleTree(MerkleTree&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }
    MerkleTree& operator=(MerkleTree&& other) noexcept {
        if (this != &other) {
            if (handle_) morphekv_merkle_destroy(handle_);
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    void apply_delta(std::string_view key, uint64_t hash_delta) noexcept {
        morphekv_merkle_apply_delta(handle_, as_slice(key), hash_delta);
    }

    void apply_delta_hashed(uint64_t key_hash, uint64_t hash_delta) noexcept {
        morphekv_merkle_apply_delta_hashed(handle_, key_hash, hash_delta);
    }

    uint64_t get_root_hash() noexcept {
        return morphekv_merkle_get_root_hash(handle_);
    }

    uint64_t get_node_hash(int level, size_t index) const noexcept {
        return morphekv_merkle_get_node_hash(
            handle_, static_cast<int32_t>(level), static_cast<uint64_t>(index));
    }
};

// ============================================================================
// Wave 1.4: Bounded Ring-Buffer Replication Log (morphekv_repl_log.telos)
// ============================================================================
struct Mutation {
    Timestamp timestamp;
    std::string key;
    std::vector<uint8_t> value;
    bool is_delete{false};
};

class ReplicationLog {
    mutable std::mutex mx_;
    MorphekvReplRingMeta meta_{};
    std::vector<Mutation> slots_;

public:
    explicit ReplicationLog(size_t max_size = 10000) : slots_(max_size == 0 ? 1 : max_size) {
        morphekv_repl_ring_init(&meta_, static_cast<int64_t>(slots_.size()));
    }

    void append(Mutation m) {
        std::lock_guard<std::mutex> lock(mx_);
        const int64_t slot = morphekv_repl_ring_push_slot(&meta_);
        slots_[static_cast<size_t>(slot)] = std::move(m);
    }

    std::vector<Mutation> pop_batch(size_t limit) {
        std::lock_guard<std::mutex> lock(mx_);
        const int64_t n = morphekv_repl_ring_batch_count(&meta_, static_cast<int64_t>(limit));
        std::vector<Mutation> batch;
        batch.reserve(static_cast<size_t>(n));
        for (int64_t i = 0; i < n; ++i) {
            const int64_t slot = morphekv_repl_ring_pop_slot(&meta_);
            if (slot < 0) break;
            batch.push_back(std::move(slots_[static_cast<size_t>(slot)]));
        }
        return batch;
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mx_);
        return static_cast<size_t>(meta_.count);
    }

    bool empty() const {
        std::lock_guard<std::mutex> lock(mx_);
        return meta_.count == 0;
    }

    uint64_t dropped_total() const {
        std::lock_guard<std::mutex> lock(mx_);
        return meta_.dropped_total;
    }
};

} // namespace morphekv
