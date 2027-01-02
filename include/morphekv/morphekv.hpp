#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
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
    Timestamp peek() const noexcept {
        const uint64_t packed = __atomic_load_n(&state_.state, __ATOMIC_ACQUIRE);
        return Timestamp{
            morphekv_hlc_unpack_wall(packed),
            morphekv_hlc_unpack_logical(packed),
            state_.node_id};
    }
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

    MerkleTreeH raw_handle() const noexcept { return handle_; }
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

// ============================================================================
// Wave 2.1: Flat-Arena 8-Byte-Prefix B+Tree Index (morphekv_btree.telos)
// ============================================================================
class BTreeIndex {
    MorphekvBTree tree_;
    bool alive_{true};

public:
    BTreeIndex() : tree_(morphekv_btree_new()), alive_(true) {}
    ~BTreeIndex() {
        if (alive_) {
            morphekv_btree_drop(tree_);
            alive_ = false;
        }
    }

    BTreeIndex(const BTreeIndex&) = delete;
    BTreeIndex& operator=(const BTreeIndex&) = delete;

    BTreeIndex(BTreeIndex&& other) noexcept : tree_(other.tree_), alive_(other.alive_) {
        other.alive_ = false;
    }
    BTreeIndex& operator=(BTreeIndex&& other) noexcept {
        if (this != &other) {
            if (alive_) morphekv_btree_drop(tree_);
            tree_ = other.tree_;
            alive_ = other.alive_;
            other.alive_ = false;
        }
        return *this;
    }

    size_t size() const noexcept { return static_cast<size_t>(morphekv_btree_size(&tree_)); }
    bool empty() const noexcept { return size() == 0; }
    void clear() noexcept { morphekv_btree_clear(&tree_); }

    bool find(std::string_view key, uint64_t& out_val) const noexcept {
        return morphekv_btree_find(&tree_, as_slice(key), &out_val);
    }

    // Returns true if inserted, false if existed (prev value returned in out_prev if non-null)
    bool insert_or_assign(std::string_view key, uint64_t val, uint64_t* out_prev = nullptr) noexcept {
        uint64_t prev = 0;
        bool inserted = morphekv_btree_put(&tree_, as_slice(key), val, true, &prev);
        if (!inserted && out_prev) *out_prev = prev;
        return inserted;
    }

    bool emplace(std::string_view key, uint64_t val, uint64_t* out_prev = nullptr) noexcept {
        uint64_t prev = 0;
        bool inserted = morphekv_btree_put(&tree_, as_slice(key), val, false, &prev);
        if (!inserted && out_prev) *out_prev = prev;
        return inserted;
    }

    bool erase(std::string_view key, uint64_t* out_old = nullptr) noexcept {
        uint64_t old = 0;
        bool ok = morphekv_btree_erase(&tree_, as_slice(key), &old);
        if (ok && out_old) *out_old = old;
        return ok;
    }

    template <typename Fn>
    size_t scan_prefix(std::string_view prefix, size_t limit, Fn&& fn) const {
        struct Trampoline {
            Fn* fn_ptr;
            static int32_t call(void* kptr, int64_t klen, uint64_t val, uint64_t ctx) {
                auto* self = reinterpret_cast<Trampoline*>(static_cast<uintptr_t>(ctx));
                std::string_view k(static_cast<const char*>(kptr), static_cast<size_t>(klen));
                return (*self->fn_ptr)(k, val) ? 1 : 0;
            }
        };
        Trampoline tramp{&fn};
        int64_t n = morphekv_btree_scan_prefix(
            &tree_,
            as_slice(prefix),
            static_cast<int64_t>(limit),
            &Trampoline::call,
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&tramp)));
        return n > 0 ? static_cast<size_t>(n) : 0;
    }

    bool cursor_begin(MorphekvBTreeCursor& out) const noexcept {
        return morphekv_btree_first(&tree_, &out);
    }

    bool cursor_last(MorphekvBTreeCursor& out) const noexcept {
        return morphekv_btree_cursor_last(&tree_, &out);
    }

    bool lower_bound(std::string_view key, MorphekvBTreeCursor& out) const noexcept {
        return morphekv_btree_lower_bound(&tree_, as_slice(key), &out);
    }

    bool cursor_next(MorphekvBTreeCursor& cur) const noexcept {
        return morphekv_btree_cursor_next(&tree_, &cur);
    }

    bool cursor_prev(MorphekvBTreeCursor& cur) const noexcept {
        return morphekv_btree_cursor_prev(&tree_, &cur);
    }

    bool cursor_read(const MorphekvBTreeCursor& cur, std::string_view& out_key, uint64_t& out_val) const noexcept {
        void* kptr = nullptr;
        int64_t klen = 0;
        if (!morphekv_btree_cursor_read(&tree_, &cur, &kptr, &klen, &out_val)) {
            return false;
        }
        out_key = std::string_view(static_cast<const char*>(kptr), static_cast<size_t>(klen));
        return true;
    }

    const MorphekvBTree* raw() const noexcept { return &tree_; }
    MorphekvBTree* raw() noexcept { return &tree_; }
};

// ============================================================================
// Wave 2.2: Wire-Compatible Write-Ahead Log (morphekv_wal.telos)
// ============================================================================
enum class WalOp : uint8_t {
    PUT = 1,
    PATCH_I64 = 2,
    DELETE_ = 3,
    BATCH = 4,
    PATCH_STR = 5
};

struct BatchOp {
    WalOp op;
    std::string_view key;
    std::string_view value;
};

struct WalStats {
    size_t bytes_written{0};
    size_t bytes_read{0};
    size_t last_recovered_ops{0};
    int last_error_code{0};
};

class WriteAheadLog {
    std::string path_;
    WalH handle_{nullptr};

public:
    explicit WriteAheadLog(std::string path) : path_(std::move(path)) {
        int fd = ::open(path_.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd < 0) {
            throw std::runtime_error("Failed to open MorpheKV WAL file: " + path_);
        }
        handle_ = morphekv_wal_from_fd(fd);
        if (!handle_) {
            ::close(fd);
            throw std::runtime_error("Failed to initialize MorpheKV WAL handle: " + path_);
        }
    }

    ~WriteAheadLog() {
        if (handle_) {
            morphekv_wal_close(handle_);
            handle_ = nullptr;
        }
    }

    WriteAheadLog(const WriteAheadLog&) = delete;
    WriteAheadLog& operator=(const WriteAheadLog&) = delete;

    static uint32_t compute_crc(WalOp op, std::string_view key, std::string_view payload) noexcept {
        return morphekv_crc32_ieee(static_cast<uint32_t>(op), as_slice(key), as_slice(payload));
    }

    static void encode_record(std::vector<uint8_t>& out, WalOp op,
                              std::string_view key, std::string_view payload) {
        const int64_t need = morphekv_wal_record_size(
            static_cast<int64_t>(key.size()), static_cast<int64_t>(payload.size()));
        if (need < 0) {
            throw std::invalid_argument("WAL key or payload size exceeds wire limits");
        }
        const size_t old_size = out.size();
        out.resize(old_size + static_cast<size_t>(need));
        const int64_t written = morphekv_wal_encode_record(
            static_cast<uint32_t>(op),
            as_slice(key),
            as_slice(payload),
            as_mut_slice(out.data() + old_size, static_cast<size_t>(need)));
        if (written != need) {
            out.resize(old_size);
            throw std::runtime_error("morphekv_wal_encode_record failed");
        }
    }

    void append(WalOp op, std::string_view key, std::string_view payload) {
        const int32_t rc = morphekv_wal_append(
            handle_, static_cast<uint32_t>(op), as_slice(key), as_slice(payload));
        if (rc == -22) {
            throw std::invalid_argument("WAL key or payload size exceeds wire limits");
        }
        if (rc != 0) {
            throw std::runtime_error("WAL append failed with error " + std::to_string(rc));
        }
    }

    void append_prebuilt(const void* data, size_t len) {
        if (!data || len == 0) return;
        const int32_t rc = morphekv_wal_append_prebuilt(handle_, as_slice(data, len));
        if (rc != 0) {
            throw std::runtime_error("WAL append_prebuilt failed with error " + std::to_string(rc));
        }
    }

    void append_batch(const std::vector<BatchOp>& ops) {
        if (ops.empty()) return;
        size_t payload_size = 4;
        for (const auto& op : ops) {
            if (op.key.size() > UINT16_MAX) {
                throw std::invalid_argument("WAL batch key size exceeds UINT16_MAX");
            }
            if (op.value.size() > UINT32_MAX) {
                throw std::invalid_argument("WAL batch value size exceeds UINT32_MAX");
            }
            const size_t entry_size = 1 + 2 + op.key.size() + 4 + op.value.size();
            if (entry_size > UINT32_MAX - payload_size) {
                throw std::invalid_argument("WAL batch payload size exceeds UINT32_MAX");
            }
            payload_size += entry_size;
        }
        thread_local std::vector<uint8_t> payload;
        payload.resize(payload_size);
        uint32_t count = static_cast<uint32_t>(ops.size());
        std::memcpy(payload.data(), &count, 4);
        uint8_t* p = payload.data() + 4;
        for (const auto& op : ops) {
            *p++ = static_cast<uint8_t>(op.op);
            uint16_t klen = static_cast<uint16_t>(op.key.size());
            std::memcpy(p, &klen, 2);
            p += 2;
            if (klen > 0) {
                std::memcpy(p, op.key.data(), klen);
                p += klen;
            }
            uint32_t vlen = static_cast<uint32_t>(op.value.size());
            std::memcpy(p, &vlen, 4);
            p += 4;
            if (vlen > 0) {
                std::memcpy(p, op.value.data(), vlen);
                p += vlen;
            }
        }
        std::string_view pay_sv(reinterpret_cast<const char*>(payload.data()), payload.size());
        append(WalOp::BATCH, "", pay_sv);
    }

    template <typename Callback>
    size_t recover(Callback&& cb) {
        struct Trampoline {
            Callback* cb_ptr;
            static int32_t call(uint32_t op, void* kptr, int64_t klen,
                                void* vptr, int64_t vlen, uint64_t ctx) {
                auto* self = reinterpret_cast<Trampoline*>(static_cast<uintptr_t>(ctx));
                std::string_view k(static_cast<const char*>(kptr), static_cast<size_t>(klen));
                std::string_view v(static_cast<const char*>(vptr), static_cast<size_t>(vlen));
                (*self->cb_ptr)(static_cast<WalOp>(op), k, v);
                return 0;
            }
        };
        Trampoline tramp{&cb};
        const int64_t n = morphekv_wal_recover(
            handle_,
            &Trampoline::call,
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&tramp)));
        return n > 0 ? static_cast<size_t>(n) : 0;
    }

    void flush() {
        morphekv_wal_flush(handle_);
    }

    uint64_t file_size() const noexcept {
        return morphekv_wal_file_size(handle_);
    }

    WalStats stats() const noexcept {
        MorphekvWalStats raw{};
        morphekv_wal_stats(handle_, &raw);
        return WalStats{
            static_cast<size_t>(raw.bytes_written),
            static_cast<size_t>(raw.bytes_read),
            static_cast<size_t>(raw.last_recovered_ops),
            static_cast<int>(raw.last_error_code)};
    }

    size_t last_recovered_ops() const noexcept {
        return stats().last_recovered_ops;
    }

    WalH raw_handle() const noexcept { return handle_; }

    template <typename ChunkProducer>
    bool compact_streaming(ChunkProducer&& producer) {
        std::string tmp_path = path_ + ".compact.tmp";
        ::unlink(tmp_path.c_str());
        int tmp_fd = ::open(tmp_path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (tmp_fd < 0) return false;
        WalH tmp_wal = morphekv_wal_from_fd(tmp_fd);
        if (!tmp_wal) {
            ::close(tmp_fd);
            ::unlink(tmp_path.c_str());
            return false;
        }

        std::vector<std::pair<std::string, std::string>> chunk;
        bool ok = true;
        try {
            while (producer(chunk)) {
                if (chunk.empty()) continue;
                std::vector<BatchOp> batch;
                batch.reserve(chunk.size());
                for (const auto& kv : chunk) {
                    batch.push_back({WalOp::PUT, kv.first, kv.second});
                }
                // Encode and append batch into tmp_wal
                size_t payload_size = 4;
                for (const auto& op : batch) {
                    payload_size += 1 + 2 + op.key.size() + 4 + op.value.size();
                }
                std::vector<uint8_t> payload(payload_size);
                uint32_t count = static_cast<uint32_t>(batch.size());
                std::memcpy(payload.data(), &count, 4);
                uint8_t* p = payload.data() + 4;
                for (const auto& op : batch) {
                    *p++ = static_cast<uint8_t>(op.op);
                    uint16_t klen = static_cast<uint16_t>(op.key.size());
                    std::memcpy(p, &klen, 2);
                    p += 2;
                    if (klen > 0) {
                        std::memcpy(p, op.key.data(), klen);
                        p += klen;
                    }
                    uint32_t vlen = static_cast<uint32_t>(op.value.size());
                    std::memcpy(p, &vlen, 4);
                    p += 4;
                    if (vlen > 0) {
                        std::memcpy(p, op.value.data(), vlen);
                        p += vlen;
                    }
                }
                if (morphekv_wal_append(tmp_wal, static_cast<uint32_t>(WalOp::BATCH),
                                        as_slice("", 0), as_slice(payload.data(), payload.size())) != 0) {
                    ok = false;
                    break;
                }
            }
            if (ok) {
                morphekv_wal_flush(tmp_wal);
            }
        } catch (...) {
            ok = false;
        }

        morphekv_wal_close(tmp_wal);
        if (!ok) {
            ::unlink(tmp_path.c_str());
            return false;
        }

        if (handle_) {
            morphekv_wal_close(handle_);
            handle_ = nullptr;
        }
        std::error_code ec;
        std::filesystem::rename(tmp_path, path_, ec);
        if (ec) {
            ::unlink(tmp_path.c_str());
            int rfd = ::open(path_.c_str(), O_RDWR | O_CREAT, 0644);
            if (rfd >= 0) handle_ = morphekv_wal_from_fd(rfd);
            return false;
        }
        int new_fd = ::open(path_.c_str(), O_RDWR | O_CREAT, 0644);
        if (new_fd < 0) return false;
        handle_ = morphekv_wal_from_fd(new_fd);
        return handle_ != nullptr;
    }
};

} // namespace morphekv
