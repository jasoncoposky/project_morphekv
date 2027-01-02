#pragma once

#include "morphekv/cdc_bus.hpp"
#include "morphekv/credentials.hpp"
#include "morphekv/morphekv.hpp"

#ifdef MORPHEKV_HAS_TRACE_SINK
#include <dendron/trace_sink.hpp>
#endif

#include <morphe/morphe.hpp>
#include <xxhash.h>
#include <zdict.h>
#include <zstd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace morphekv {

// ============================================================================
// Zstd Dictionary Manager (async background training on >= 512B payloads)
// ============================================================================
struct CCtxWrapper {
    ZSTD_CCtx* ctx{nullptr};
    CCtxWrapper() : ctx(ZSTD_createCCtx()) {}
    ~CCtxWrapper() {
        if (ctx) ZSTD_freeCCtx(ctx);
    }
};

struct DCtxWrapper {
    ZSTD_DCtx* ctx{nullptr};
    DCtxWrapper() : ctx(ZSTD_createDCtx()) {}
    ~DCtxWrapper() {
        if (ctx) ZSTD_freeDCtx(ctx);
    }
};

class ZstdManager {
public:
    struct TrainedDict {
        ZSTD_CDict* cdict{nullptr};
        ZSTD_DDict* ddict{nullptr};
        ~TrainedDict() {
            if (cdict) ZSTD_freeCDict(cdict);
            if (ddict) ZSTD_freeDDict(ddict);
        }
    };

private:
    mutable std::mutex mx_;
    mutable std::condition_variable cv_;
    std::vector<std::string> samples_;
    size_t samples_bytes_{0};
    std::atomic<bool> sampling_done_{false};
    std::atomic<bool> training_in_flight_{false};
    std::atomic<std::shared_ptr<const TrainedDict>> dict_{nullptr};
    std::thread training_thread_;

    void train_from_samples(std::vector<std::string> samples, size_t total_bytes) {
        struct FlightGuard {
            ZstdManager* self;
            ~FlightGuard() {
                std::lock_guard<std::mutex> lk(self->mx_);
                self->training_in_flight_.store(false, std::memory_order_release);
                self->cv_.notify_all();
            }
        } guard{this};

        if (samples.empty()) return;

        std::vector<size_t> sizes;
        sizes.reserve(samples.size());
        std::vector<uint8_t> buffer;
        buffer.reserve(total_bytes);
        for (const auto& s : samples) {
            sizes.push_back(s.size());
            buffer.insert(buffer.end(), s.begin(), s.end());
        }

        size_t dict_cap = std::min(static_cast<size_t>(100 * 1024),
                                   std::max(static_cast<size_t>(256), buffer.size() / 10));
        std::vector<uint8_t> dict_buffer(dict_cap);

        size_t dict_size = ZDICT_trainFromBuffer(
            dict_buffer.data(), dict_cap, buffer.data(), sizes.data(),
            static_cast<unsigned>(sizes.size()));
        if (ZDICT_isError(dict_size)) {
            return;
        }

        auto trained = std::make_shared<TrainedDict>();
        trained->cdict = ZSTD_createCDict(dict_buffer.data(), dict_size, 3);
        trained->ddict = ZSTD_createDDict(dict_buffer.data(), dict_size);
        if (!trained->cdict || !trained->ddict) return;

        dict_.store(std::shared_ptr<const TrainedDict>(std::move(trained)),
                    std::memory_order_release);
    }

public:
    ZstdManager() = default;
    ~ZstdManager() {
        if (training_thread_.joinable()) {
            training_thread_.join();
        }
    }

    void add_sample(std::string_view data) {
        if (data.size() < 512) return;
        if (sampling_done_.load(std::memory_order_acquire)) return;

        std::lock_guard<std::mutex> lock(mx_);
        if (sampling_done_.load(std::memory_order_relaxed)) return;

        samples_.emplace_back(data);
        samples_bytes_ += data.size();

        if (samples_.size() >= 1000 || samples_bytes_ >= 100 * 1024) {
            sampling_done_.store(true, std::memory_order_release);
            training_in_flight_.store(true, std::memory_order_release);
            auto to_train = std::move(samples_);
            const size_t total_bytes = samples_bytes_;
            samples_.clear();
            samples_.shrink_to_fit();
            samples_bytes_ = 0;
            training_thread_ = std::thread(
                [this, s = std::move(to_train), total_bytes]() mutable {
                    train_from_samples(std::move(s), total_bytes);
                });
        }
    }

    std::shared_ptr<const TrainedDict> get_dict() const noexcept {
        return dict_.load(std::memory_order_acquire);
    }

    bool is_active() const {
        if (dict_.load(std::memory_order_acquire) != nullptr) return true;
        if (training_in_flight_.load(std::memory_order_acquire)) {
            std::unique_lock<std::mutex> lock(mx_);
            cv_.wait(lock, [this]() {
                return !training_in_flight_.load(std::memory_order_acquire);
            });
            return dict_.load(std::memory_order_acquire) != nullptr;
        }
        return false;
    }

    bool decompress_into(const void* src, size_t src_size, void* dst,
                         size_t original_size) const {
        auto d = get_dict();
        if (!d || !d->ddict) return false;
        static thread_local DCtxWrapper dctx;
        size_t dsize = ZSTD_decompress_usingDDict(
            dctx.ctx, dst, original_size, src, src_size, d->ddict);
        return !ZSTD_isError(dsize) && dsize == original_size;
    }
};

inline bool is_json_payload(std::string_view data) noexcept {
    return morphekv_store_is_json_payload(as_slice(data));
}

// ============================================================================
// Intrusively Ref-Counted Blob (zero shared_ptr control-block overhead;
// raw pointer stored directly as u64 inside Z3-verified MorphekvBTree!)
// ============================================================================
class Blob {
    mutable std::atomic<uint32_t> refs_{1};

public:
    morphe::Buffer buf_;
    bool compressed_{false};
    bool is_tombstone_{false};
    bool has_hlc_{false};
    uint32_t original_size_{0};
    uint64_t content_hash_{0};
    int64_t expires_at_us_{0};
    Timestamp hlc_{0, 0, 0};

    Blob() = default;
    Blob(const Blob& o)
        : refs_(1),
          buf_(o.buf_),
          compressed_(o.compressed_),
          is_tombstone_(o.is_tombstone_),
          has_hlc_(o.has_hlc_),
          original_size_(o.original_size_),
          content_hash_(o.content_hash_),
          expires_at_us_(o.expires_at_us_),
          hlc_(o.hlc_) {}

    explicit Blob(std::string_view data, ZstdManager* zstd = nullptr,
                  bool allow_compress = true) {
        overwrite(data, allow_compress ? zstd : nullptr);
    }

    void retain() const noexcept {
        refs_.fetch_add(1, std::memory_order_relaxed);
    }

    void release() const noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    static const Blob* from_raw(uint64_t raw) noexcept {
        return reinterpret_cast<const Blob*>(static_cast<uintptr_t>(raw));
    }

    static void release_raw(uint64_t raw) noexcept {
        if (raw != 0) {
            from_raw(raw)->release();
        }
    }

    static uint64_t non_zero_hash(const uint8_t* data, size_t len) noexcept {
        if (len == 0) return 0;
        const uint64_t h = XXH3_64bits(data, len);
        return h == 0 ? 1 : h;
    }

    uint64_t content_hash() const noexcept { return content_hash_; }
    uint64_t merkle_hash() const noexcept { return is_tombstone_ ? 0 : content_hash_; }

    bool is_expired(int64_t now_us) const noexcept {
        return morphekv_store_is_expired(expires_at_us_, now_us);
    }

    bool is_tombstone_expired(int64_t now_wall_us, uint64_t tombstone_ttl_ms) const noexcept {
        return morphekv_store_is_tombstone_expired(
            is_tombstone_, has_hlc_, hlc_.wall_time, now_wall_us, tombstone_ttl_ms);
    }

    void compress(ZstdManager* zstd) {
        if (compressed_ || buf_.size() < 512 || !zstd) return;
        auto dict = zstd->get_dict();
        if (!dict || !dict->cdict) return;

        const size_t src_size = buf_.size();
        const size_t bound = ZSTD_compressBound(src_size);
        thread_local std::vector<uint8_t> cscratch;
        cscratch.resize(bound);

        static thread_local CCtxWrapper cctx;
        size_t csize = ZSTD_compress_usingCDict(
            cctx.ctx, cscratch.data(), bound, buf_.data(), src_size, dict->cdict);
        if (!ZSTD_isError(csize) && csize + 32 < src_size) {
            original_size_ = static_cast<uint32_t>(src_size);
            compressed_ = true;
            buf_ = morphe::Buffer(cscratch.data(), csize);
        }
        if (cscratch.capacity() > 4ULL * 1024 * 1024 && bound < 65536) {
            cscratch.clear();
            cscratch.shrink_to_fit();
        }
    }

    void decompress(ZstdManager* zstd) {
        if (!compressed_ || !zstd) return;
        std::vector<uint8_t> dst(original_size_);
        if (zstd->decompress_into(buf_.data(), buf_.size(), dst.data(), dst.size())) {
            compressed_ = false;
            buf_ = morphe::Buffer(std::move(dst));
        }
    }

    void overwrite(std::string_view data, ZstdManager* zstd) {
        if (data.empty()) {
            buf_ = morphe::Buffer();
            compressed_ = false;
            original_size_ = 0;
            content_hash_ = 0;
            return;
        }
        if (is_json_payload(data)) {
            try {
                morphe::json::from_json_into(data, buf_);
                compressed_ = false;
                original_size_ = static_cast<uint32_t>(buf_.size());
                content_hash_ = non_zero_hash(buf_.data(), buf_.size());
                if (zstd && buf_.size() >= 512) {
                    zstd->add_sample(std::string_view(
                        reinterpret_cast<const char*>(buf_.data()), buf_.size()));
                    compress(zstd);
                }
                return;
            } catch (...) {
            }
        }
        buf_ = morphe::Buffer(reinterpret_cast<const uint8_t*>(data.data()), data.size());
        compressed_ = false;
        original_size_ = static_cast<uint32_t>(buf_.size());
        content_hash_ = non_zero_hash(buf_.data(), buf_.size());
        if (zstd && buf_.size() >= 512) {
            zstd->add_sample(std::string_view(
                reinterpret_cast<const char*>(buf_.data()), buf_.size()));
            compress(zstd);
        }
    }

    bool set_int(std::string_view key, int64_t val, ZstdManager* zstd, bool recompress = true) {
        if (compressed_) decompress(zstd);
        if (compressed_) return false;
        if (buf_.size() == 0) buf_.init_object();
        buf_.set_i64(0, morphe::HashedKey(key), val);
        original_size_ = static_cast<uint32_t>(buf_.size());
        content_hash_ = buf_.size() > 0 ? non_zero_hash(buf_.data(), buf_.size()) : 0;
        if (recompress && zstd && buf_.size() >= 512) compress(zstd);
        return true;
    }

    bool set_str(std::string_view key, std::string_view val, ZstdManager* zstd, bool recompress = true) {
        if (compressed_) decompress(zstd);
        if (compressed_) return false;
        if (buf_.size() == 0) buf_.init_object();
        buf_.set_str(0, morphe::HashedKey(key), val);
        original_size_ = static_cast<uint32_t>(buf_.size());
        content_hash_ = buf_.size() > 0 ? non_zero_hash(buf_.data(), buf_.size()) : 0;
        if (recompress && zstd && buf_.size() >= 512) compress(zstd);
        return true;
    }

    std::span<const uint8_t> view() const noexcept { return {buf_.data(), buf_.size()}; }
};

class BlobPtr {
    const Blob* ptr_{nullptr};

public:
    BlobPtr() noexcept = default;
    explicit BlobPtr(const Blob* p, bool add_ref = false) noexcept : ptr_(p) {
        if (ptr_ && add_ref) ptr_->retain();
    }
    BlobPtr(std::nullptr_t) noexcept : ptr_(nullptr) {}

    BlobPtr(const BlobPtr& o) noexcept : ptr_(o.ptr_) {
        if (ptr_) ptr_->retain();
    }
    BlobPtr(BlobPtr&& o) noexcept : ptr_(o.ptr_) { o.ptr_ = nullptr; }

    BlobPtr& operator=(const BlobPtr& o) noexcept {
        if (this != &o) {
            if (ptr_) ptr_->release();
            ptr_ = o.ptr_;
            if (ptr_) ptr_->retain();
        }
        return *this;
    }
    BlobPtr& operator=(BlobPtr&& o) noexcept {
        if (this != &o) {
            if (ptr_) ptr_->release();
            ptr_ = o.ptr_;
            o.ptr_ = nullptr;
        }
        return *this;
    }
    ~BlobPtr() {
        if (ptr_) ptr_->release();
    }

    static BlobPtr retain_raw(uint64_t raw) noexcept {
        if (raw == 0) return BlobPtr{};
        return BlobPtr(Blob::from_raw(raw), true);
    }

    uint64_t detach_raw() noexcept {
        const uint64_t r = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ptr_));
        ptr_ = nullptr;
        return r;
    }

    void reset() noexcept {
        if (ptr_) {
            ptr_->release();
            ptr_ = nullptr;
        }
    }

    const Blob* get() const noexcept { return ptr_; }
    const Blob* operator->() const noexcept { return ptr_; }
    const Blob& operator*() const noexcept { return *ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }
    bool operator==(std::nullptr_t) const noexcept { return ptr_ == nullptr; }
    bool operator!=(std::nullptr_t) const noexcept { return ptr_ != nullptr; }
};

// Using Wave 4 CdcOp / CdcEvent from morphekv/cdc_bus.hpp
using CdcRecord = CdcEvent;

// ============================================================================
// Wave 3: Sharded Z3-Verified Telos KV Engine (morphekv_store + morphekv_store_codec)
// ============================================================================
class Engine {
public:
    static constexpr size_t SHARDS = 8;

    struct CasResult {
        bool ok{false};
        uint64_t new_hash{0};
        uint64_t actual_hash{0};
    };

    struct ShardMutation {
        std::vector<std::pair<std::string, std::string>> puts;
        std::vector<std::string> dels;
    };

private:
    struct alignas(64) Shard {
        BTreeIndex index;
        MorphekvShardWal swal;
        mutable std::mutex write_mu;
        mutable std::shared_mutex read_mu;

        // Async worker queue for submit_to_shard / submit_async
        std::mutex q_mu;
        std::condition_variable q_cv;
        std::queue<std::function<void()>> q;
        std::atomic<bool> stop_flag{false};
        std::thread core_thread;

        Shard() : swal(morphekv_shard_wal_new()) {}
        ~Shard() {
            // Release all retained Blob handles stored in the B+Tree
            MorphekvBTreeCursor cur{};
            if (index.cursor_begin(cur)) {
                do {
                    std::string_view k;
                    uint64_t raw = 0;
                    if (index.cursor_read(cur, k, raw) && raw != 0) {
                        Blob::release_raw(raw);
                    }
                } while (index.cursor_next(cur));
            }
            morphekv_shard_wal_drop(swal);
        }
    };

    static uint64_t next_instance_id() noexcept {
        static std::atomic<uint64_t> seq{1};
        return seq.fetch_add(1, std::memory_order_relaxed);
    }

    const uint64_t instance_id_{next_instance_id()};
    std::atomic<uint64_t> clock_epoch_{1};
    std::atomic<size_t> async_enqueued_{0};
    std::atomic<bool> trace_wal_dirty_{false};

    std::vector<std::unique_ptr<Shard>> shards_;
    std::unique_ptr<WriteAheadLog> wal_;
    HybridLogicalClock clock_;
    MerkleTree merkle_;
    std::unique_ptr<ZstdManager> zstd_manager_;
    std::unique_ptr<CredentialManager> credentials_;
    std::unique_ptr<CdcBus> cdc_bus_;
    std::function<void(CdcRecord&&)> cdc_sink_;
    std::atomic<bool> cdc_enabled_{false};

    void emit_cdc(CdcEvent&& ev) {
        if (cdc_bus_) {
            cdc_bus_->publish(std::move(ev));
        } else if (cdc_sink_) {
            cdc_sink_(std::move(ev));
        }
    }

    void flush_shard_wal_locked(Shard& s) {
        if (!wal_) return;
        const int32_t rc = morphekv_shard_flush_wal(&s.swal, wal_->raw_handle());
        if (rc != 0) {
            throw std::runtime_error("MorpheKV shard WAL flush failed: " + std::to_string(rc));
        }
    }

    void append_wal_shard_locked(Shard& s, WalOp op, std::string_view key,
                                 std::string_view payload) {
        if (!wal_) return;
        const int32_t rc = morphekv_shard_buffer_wal(
            &s.swal, wal_->raw_handle(), static_cast<uint32_t>(op),
            as_slice(key), as_slice(payload));
        if (rc == -22) {
            throw std::invalid_argument("WAL key or payload size exceeds wire limits");
        }
        if (rc != 0) {
            throw std::runtime_error("MorpheKV shard WAL buffer failed: " + std::to_string(rc));
        }
        trace_wal_dirty_.store(true, std::memory_order_relaxed);
    }

    static void validate_wal_key_size(std::string_view key, bool is_meta) {
        if (key.size() > 65535u || (!is_meta && key.size() > 65530u)) {
            throw std::invalid_argument("WAL key size exceeds wire limits");
        }
    }

    void append_meta_wal_shard_locked(Shard& s, std::string_view key,
                                      const Timestamp& hlc,
                                      bool tombstone = false,
                                      int64_t expires_at_us = 0) {
        if (!wal_ || KeyBuilder::is_meta(key)) return;
        auto& mbuf = format_meta_tl(hlc, tombstone, expires_at_us);
        std::string_view mkey = KeyBuilder::meta_key(key);
        std::string_view mpay(reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
        append_wal_shard_locked(s, WalOp::PUT, mkey, mpay);
    }

#ifdef MORPHEKV_HAS_TRACE_SINK
    struct SpecularTraceConfig {
        static constexpr uint8_t kUninit = 0;
        static constexpr uint8_t kDisabled = 1;
        static constexpr uint8_t kEnabled = 2;

        std::mutex mu;
        std::atomic<uint8_t> proto_state{kUninit};
        std::atomic<int64_t> base_us{0};

        static SpecularTraceConfig& instance() noexcept {
            static SpecularTraceConfig* cfg = new SpecularTraceConfig();
            return *cfg;
        }

        bool protocol_enabled() noexcept {
            const uint8_t st = proto_state.load(std::memory_order_acquire);
            if (st != kUninit) [[likely]] {
                return st == kEnabled;
            }
            std::lock_guard<std::mutex> lk(mu);
            const uint8_t cur = proto_state.load(std::memory_order_relaxed);
            if (cur != kUninit) {
                return cur == kEnabled;
            }
            return refresh_locked();
        }

        bool refresh_locked() noexcept {
            const char* proto = std::getenv("SPECULAR_TRACE_PROTOCOL");
            const bool match = (proto != nullptr && std::string_view(proto) == "MorphekvSyncWal");
            proto_state.store(match ? kEnabled : kDisabled, std::memory_order_release);
            return match;
        }

        void reload() noexcept {
            std::lock_guard<std::mutex> lk(mu);
            dendron::trace::TraceSink::instance().reload_from_env();
            base_us.store(0, std::memory_order_release);
            refresh_locked();
        }
    };

    static bool specular_trace_active() noexcept {
        if (!dendron::trace::TraceSink::instance().enabled()) [[likely]] {
            return false;
        }
        return SpecularTraceConfig::instance().protocol_enabled();
    }

    static int64_t specular_rel_wall(int64_t wall_us) noexcept {
        if (wall_us <= 0) return 0;
        auto& base_atomic = SpecularTraceConfig::instance().base_us;
        int64_t b = base_atomic.load(std::memory_order_acquire);
        if (b == 0) {
            const int64_t phys = physical_time_us();
            const int64_t min_w = std::min(wall_us, phys);
            // 100s headroom below start and ~1900s headroom above within 32-bit TLC IntValue
            const int64_t cand = (min_w > 100'000'000LL) ? (min_w - 100'000'000LL) : 0LL;
            int64_t expected = 0;
            if (base_atomic.compare_exchange_strong(expected, cand, std::memory_order_acq_rel)) {
                b = cand;
            } else {
                b = expected;
            }
        }
        const int64_t delta = wall_us - b;
        if (delta < 1) return 1;
        if (delta > 2'000'000'000LL) return 2'000'000'000LL;
        return delta;
    }

    int specular_val_tag_blob(const Blob* b) const {
        if (!b || b->is_tombstone_ || b->buf_.size() == 0) return 0;
        using namespace morphe::literals;
        if (!b->compressed_ && b->buf_.size() >= morphe::config::node_size) {
            auto v = b->buf_.view().try_get_i64(0, "v"_hk);
            if (v && (*v == 1 || *v == 2)) return static_cast<int>(*v);
        } else if (b->compressed_ && zstd_manager_ && b->original_size_ >= morphe::config::node_size) {
            std::vector<uint8_t> raw(b->original_size_);
            if (zstd_manager_->decompress_into(b->buf_.data(), b->buf_.size(), raw.data(), raw.size())) {
                morphe::BufferView bv(raw.data(), raw.size());
                auto v = bv.try_get_i64(0, "v"_hk);
                if (v && (*v == 1 || *v == 2)) return static_cast<int>(*v);
            }
        }
        return static_cast<int>((b->content_hash_ % 2u) + 1u);
    }

    struct SpecularKeySnapshot {
        int val{0};
        bool tomb{false};
        bool has_hlc{false};
        Timestamp hlc{0, 0, 0};
    };

    SpecularKeySnapshot specular_snapshot_any_key() const {
        SpecularKeySnapshot snap;
        for (size_t i = 0; i < SHARDS; ++i) {
            auto& s = *shards_[i];
            std::shared_lock<std::shared_mutex> lk(s.read_mu);
            MorphekvBTreeCursor cur{};
            if (!s.index.cursor_begin(cur)) continue;
            do {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw) || raw == 0) continue;
                if (KeyBuilder::is_meta(k)) continue;
                const Blob* b = Blob::from_raw(raw);
                if (b->has_hlc_ || b->is_tombstone_ || b->buf_.size() > 0) {
                    if (!snap.has_hlc || (b->has_hlc_ && b->hlc_ > snap.hlc)) {
                        snap.val = specular_val_tag_blob(b);
                        snap.tomb = b->is_tombstone_;
                        snap.has_hlc = b->has_hlc_;
                        snap.hlc = b->hlc_;
                    }
                }
            } while (s.index.cursor_next(cur));
        }
        return snap;
    }

    void specular_emit_node_action(std::string_view action,
                                   int val, bool tomb, bool has_hlc,
                                   const Timestamp& key_hlc,
                                   const Timestamp& clk_hlc,
                                   bool wal_dirty) const {
        if (!specular_trace_active()) [[likely]] return;
        try {
            const uint32_t nid = clock_.get_node_id();
            std::string actor = "node" + std::to_string(nid);
            std::string json;
            json.reserve(192);
            json += "{\"node\":";
            json += std::to_string(nid);
            json += ",\"val\":";
            json += std::to_string(val);
            json += ",\"tomb\":";
            json += tomb ? "true" : "false";
            json += ",\"hasHlc\":";
            json += has_hlc ? "true" : "false";
            json += ",\"keyWall\":";
            json += std::to_string(has_hlc ? specular_rel_wall(key_hlc.wall_time) : 0);
            json += ",\"keyLog\":";
            json += std::to_string(has_hlc ? key_hlc.logical : 0u);
            json += ",\"keyNode\":";
            json += std::to_string(has_hlc ? key_hlc.node_id : 0u);
            json += ",\"clkWall\":";
            json += std::to_string(specular_rel_wall(clk_hlc.wall_time));
            json += ",\"clkLog\":";
            json += std::to_string(clk_hlc.logical);
            json += ",\"walDirty\":";
            json += wal_dirty ? "true" : "false";
            json += "}";
            dendron::trace::TraceSink::instance().emit("MorphekvSyncWal", actor, action, json);
        } catch (...) {
        }
    }
#endif

    Timestamp next_timestamp() noexcept {
        struct BoundTlClock {
            const Engine* engine{nullptr};
            uint64_t instance_id{0};
            uint64_t epoch{0};
            ThreadLocalClock clock{nullptr};
        };
        thread_local BoundTlClock tl;
        const uint64_t ep = clock_epoch_.load(std::memory_order_acquire);
        if (tl.engine != this || tl.instance_id != instance_id_ || tl.epoch != ep) {
            tl.engine = this;
            tl.instance_id = instance_id_;
            tl.epoch = ep;
            tl.clock = ThreadLocalClock(&clock_);
        }
        return tl.clock.now();
    }

    static int64_t now_epoch_us() noexcept { return physical_time_us(); }

    static morphe::Buffer& format_meta_tl(const Timestamp& ts,
                                          bool tombstone = false,
                                          int64_t expires_at_us = 0) {
        using namespace morphe::literals;
        if (!tombstone && expires_at_us > 0) {
            thread_local morphe::Buffer tl_ttl_mbuf;
            if (tl_ttl_mbuf.size() == 0) {
                tl_ttl_mbuf.reserve(160);
                tl_ttl_mbuf.init_object();
                tl_ttl_mbuf.set_i64(0, "ts"_hk, ts.wall_time);
                tl_ttl_mbuf.set_i64(0, "l"_hk, ts.logical);
                tl_ttl_mbuf.set_i64(0, "n"_hk, ts.node_id);
                tl_ttl_mbuf.set_i64(0, "exp"_hk, expires_at_us);
            } else {
                tl_ttl_mbuf.set_i64(0, "ts"_hk, ts.wall_time);
                tl_ttl_mbuf.set_i64(0, "l"_hk, ts.logical);
                tl_ttl_mbuf.set_i64(0, "n"_hk, ts.node_id);
                tl_ttl_mbuf.set_i64(0, "exp"_hk, expires_at_us);
            }
            return tl_ttl_mbuf;
        }
        thread_local morphe::Buffer tl_mbuf;
        tl_mbuf.clear();
        tl_mbuf.reserve(160);
        tl_mbuf.init_object();
        tl_mbuf.set_i64(0, "ts"_hk, ts.wall_time);
        tl_mbuf.set_i64(0, "l"_hk, ts.logical);
        tl_mbuf.set_i64(0, "n"_hk, ts.node_id);
        if (tombstone) tl_mbuf.set_bool(0, "tombstone"_hk, true);
        if (expires_at_us > 0) tl_mbuf.set_i64(0, "exp"_hk, expires_at_us);
        return tl_mbuf;
    }

    static std::string encode_wal_patch_i64(std::string_view field, int64_t val) {
        std::string out(13 + field.size(), '\0');
        const int64_t n = morphekv_store_encode_patch_i64(
            as_slice(field), val, as_mut_slice(out.data(), out.size()));
        if (n < 0) throw std::invalid_argument("Patch field name exceeds wire limits");
        out.resize(static_cast<size_t>(n));
        return out;
    }

    static bool decode_wal_patch_i64(std::string_view payload,
                                     std::string_view& field_out,
                                     int64_t& val_out) noexcept {
        const auto d = morphekv_store_decode_patch_i64(as_slice(payload));
        if (!d.ok) return false;
        field_out = payload.substr(static_cast<size_t>(d.field_off),
                                   static_cast<size_t>(d.field_len));
        val_out = d.val;
        return true;
    }

    static std::string encode_wal_patch_str(std::string_view field, std::string_view val) {
        std::string out(5 + field.size() + val.size(), '\0');
        const int64_t n = morphekv_store_encode_patch_str(
            as_slice(field), as_slice(val), as_mut_slice(out.data(), out.size()));
        if (n < 0) throw std::invalid_argument("Patch field/value exceeds wire limits");
        out.resize(static_cast<size_t>(n));
        return out;
    }

    static bool decode_wal_patch_str(std::string_view payload,
                                     std::string_view& field_out,
                                     std::string_view& val_out) noexcept {
        const auto d = morphekv_store_decode_patch_str(as_slice(payload));
        if (!d.ok) return false;
        field_out = payload.substr(static_cast<size_t>(d.field_off),
                                   static_cast<size_t>(d.field_len));
        val_out = payload.substr(static_cast<size_t>(d.val_off),
                                 static_cast<size_t>(d.val_len));
        return true;
    }

    static bool has_complete_routing_tag(std::string_view key) noexcept {
        return morphekv_store_routing_span(as_slice(key)).has_tag;
    }

    static bool is_expired_meta_tombstone(std::string_view key,
                                          std::string_view raw_bytes,
                                          int64_t now_wall_us,
                                          uint64_t tombstone_ttl_ms) noexcept {
        using namespace morphe::literals;
        if (!KeyBuilder::is_meta(key) || raw_bytes.size() < morphe::config::node_size) {
            return false;
        }
        morphe::BufferView mbuf(reinterpret_cast<const uint8_t*>(raw_bytes.data()),
                                raw_bytes.size());
        auto tomb = mbuf.try_get_bool(0, "tombstone"_hk);
        if (!tomb.has_value() || !*tomb) return false;
        int64_t ts_us = 0;
        if (auto ti = mbuf.try_get_i64(0, "ts"_hk)) {
            ts_us = *ti;
        } else if (auto tf = mbuf.try_get_f64(0, "ts"_hk)) {
            ts_us = static_cast<int64_t>(*tf);
        } else {
            return false;
        }
        return morphekv_store_is_tombstone_expired(true, true, ts_us, now_wall_us, tombstone_ttl_ms);
    }

    // Single B+Tree traversal upsert: returns prev_raw to be released outside shard lock.
    uint64_t upsert_blob_locked(Shard& s, std::string_view key, BlobPtr new_blob) noexcept {
        const uint64_t new_h = new_blob ? new_blob->merkle_hash() : 0;
        const uint64_t new_raw = new_blob.detach_raw();
        uint64_t prev_raw = 0;
        const bool inserted = morphekv_btree_put(
            s.index.raw(), as_slice(key), new_raw, true, &prev_raw);
        const uint64_t old_h = (!inserted && prev_raw != 0)
            ? Blob::from_raw(prev_raw)->merkle_hash()
            : 0;
        if (old_h != new_h) {
            merkle_.apply_delta(key, old_h ^ new_h);
        }
        return inserted ? 0 : prev_raw;
    }

    uint64_t apply_patch_int_locked(Shard& s, std::string_view key,
                                    std::string_view field, int64_t val,
                                    Timestamp hlc = {0, 0, 0}, bool has_hlc = false) {
        uint64_t prev_raw = 0;
        const bool found = s.index.find(key, prev_raw);
        Blob* nb = nullptr;
        uint64_t old_h = 0;
        if (found && prev_raw != 0) {
            const Blob* cur = Blob::from_raw(prev_raw);
            old_h = cur->merkle_hash();
            if (cur->buf_.size() > 0 && !cur->is_tombstone_) {
                nb = new Blob(*cur);
            } else {
                nb = new Blob();
            }
        } else {
            nb = new Blob();
        }
        BlobPtr new_blob(nb);
        const bool is_meta = KeyBuilder::is_meta(key);
        if (!nb->set_int(field, val, zstd_manager_.get(), !is_meta)) {
            return 0;
        }
        nb->is_tombstone_ = false;
        if (has_hlc) {
            nb->hlc_ = hlc;
            nb->has_hlc_ = true;
        }
        const uint64_t new_h = nb->merkle_hash();
        uint64_t old_out = 0;
        const bool inserted = morphekv_shard_upsert(
            s.index.raw(), merkle_.raw_handle(), as_slice(key),
            new_blob.detach_raw(), old_h, new_h, &old_out);
        return inserted ? 0 : old_out;
    }

    uint64_t apply_patch_str_locked(Shard& s, std::string_view key,
                                    std::string_view field, std::string_view val,
                                    Timestamp hlc = {0, 0, 0}, bool has_hlc = false) {
        uint64_t prev_raw = 0;
        const bool found = s.index.find(key, prev_raw);
        Blob* nb = nullptr;
        uint64_t old_h = 0;
        if (found && prev_raw != 0) {
            const Blob* cur = Blob::from_raw(prev_raw);
            old_h = cur->merkle_hash();
            if (cur->buf_.size() > 0 && !cur->is_tombstone_) {
                nb = new Blob(*cur);
            } else {
                nb = new Blob();
            }
        } else {
            nb = new Blob();
        }
        BlobPtr new_blob(nb);
        const bool is_meta = KeyBuilder::is_meta(key);
        if (!nb->set_str(field, val, zstd_manager_.get(), !is_meta)) {
            return 0;
        }
        nb->is_tombstone_ = false;
        if (has_hlc) {
            nb->hlc_ = hlc;
            nb->has_hlc_ = true;
        }
        const uint64_t new_h = nb->merkle_hash();
        uint64_t old_out = 0;
        const bool inserted = morphekv_shard_upsert(
            s.index.raw(), merkle_.raw_handle(), as_slice(key),
            new_blob.detach_raw(), old_h, new_h, &old_out);
        return inserted ? 0 : old_out;
    }

    std::pair<bool, uint64_t> apply_del_locked(Shard& s, std::string_view key,
                                               Timestamp hlc = {0, 0, 0},
                                               bool has_hlc = false) {
        uint64_t prev_raw = 0;
        const bool found = s.index.find(key, prev_raw);
        const Blob* prev_b = (found && prev_raw != 0) ? Blob::from_raw(prev_raw) : nullptr;
        const bool existed = (prev_b != nullptr && !prev_b->is_tombstone_ && prev_b->buf_.size() > 0);
        const uint64_t old_h = prev_b ? prev_b->merkle_hash() : 0;

        auto* tb = new Blob();
        tb->is_tombstone_ = true;
        tb->has_hlc_ = has_hlc;
        tb->hlc_ = hlc;
        BlobPtr tomb(tb);

        uint64_t old_out = 0;
        const bool inserted = morphekv_shard_upsert(
            s.index.raw(), merkle_.raw_handle(), as_slice(key),
            tomb.detach_raw(), old_h, 0, &old_out);
        return {existed, inserted ? 0 : old_out};
    }

    void apply_system_hooks(std::string_view key, std::string_view raw_input,
                            const Blob& stored_blob) {
        using namespace morphe::literals;
        if (key.starts_with("sys:u:")) {
            std::string_view uid_sv = key.substr(6);
            uint32_t uid = 0;
            auto [ptr, ec] = std::from_chars(uid_sv.data(), uid_sv.data() + uid_sv.size(), uid);
            if (ec == std::errc{} && ptr == uid_sv.data() + uid_sv.size()) {
                std::vector<uint8_t> decomp;
                morphe::BufferView view_buf;
                if (stored_blob.compressed_) {
                    decomp.resize(stored_blob.original_size_);
                    if (zstd_manager_->decompress_into(stored_blob.buf_.data(),
                                                       stored_blob.buf_.size(),
                                                       decomp.data(), decomp.size())) {
                        view_buf = morphe::BufferView(decomp.data(), decomp.size());
                    }
                } else if (stored_blob.buf_.size() >= morphe::config::node_size) {
                    view_buf = stored_blob.buf_.view();
                }
                if (view_buf.size() >= morphe::config::node_size) {
                    auto uname = view_buf.try_get_str(0, "name"_hk);
                    auto pubkey = view_buf.try_get_str(0, "public_key"_hk);
                    if (uname && !uname->empty() && pubkey && !pubkey->empty()) {
                        credentials_->register_user(uid, std::string(*uname),
                                                    std::string(*pubkey));
                    }
                }
            }
        } else if (key.starts_with("sys:acl:")) {
            std::string_view sub = key.substr(8);
            const size_t colon = sub.find(':');
            if (colon != std::string_view::npos) {
                std::string_view uid_sv = sub.substr(0, colon);
                uint32_t uid = 0;
                auto [ptr, ec] = std::from_chars(uid_sv.data(), uid_sv.data() + uid_sv.size(), uid);
                if (ec == std::errc{} && ptr == uid_sv.data() + uid_sv.size()) {
                    std::string prefix(sub.substr(colon + 1));
                    const uint32_t flags = morphekv_creds_parse_perm_flags(as_slice(raw_input));
                    credentials_->set_acl(uid, prefix, static_cast<Permission>(flags));
                }
            }
        }
    }

public:
    explicit Engine(std::string wal_path, uint32_t node_id = 1) : clock_(node_id) {
        wal_ = std::make_unique<WriteAheadLog>(std::move(wal_path));
        zstd_manager_ = std::make_unique<ZstdManager>();
        credentials_ = std::make_unique<CredentialManager>(this);
        credentials_->register_user(ADMIN_UID, "admin", "admin-key");
        credentials_->set_acl(ADMIN_UID, "*", Permission::ADMIN);
        credentials_->register_user(INTERNAL_UID, "internal", "internal-key");
        credentials_->set_acl(INTERNAL_UID, "*", Permission::ADMIN);

        shards_.reserve(SHARDS);
        for (size_t i = 0; i < SHARDS; ++i) {
            shards_.push_back(std::make_unique<Shard>());
        }

        // Recover WAL
        wal_->recover([this](WalOp op, std::string_view key, std::string_view payload) {
            try {
                if (op == WalOp::PUT) {
                    apply_put(key, payload);
                } else if (op == WalOp::PATCH_I64) {
                    std::string_view field;
                    int64_t val = 0;
                    if (decode_wal_patch_i64(payload, field, val)) {
                        apply_patch_int(key, field, val);
                    }
                } else if (op == WalOp::PATCH_STR) {
                    std::string_view field;
                    std::string_view val;
                    if (decode_wal_patch_str(payload, field, val)) {
                        apply_patch_str(key, field, val);
                    }
                } else if (op == WalOp::DELETE_) {
                    apply_del(key);
                }
            } catch (const std::exception& e) {
                std::cerr << "[MorpheKV WAL Recovery Skip] " << e.what() << "\n";
            }
        });

        // Prune empty non-tombstone entries & auto-compact oversized WALs
        {
            size_t total_live_keys = 0;
            for (size_t i = 0; i < SHARDS; ++i) {
                auto& s = *shards_[i];
                std::vector<std::pair<std::string, uint64_t>> to_erase;
                MorphekvBTreeCursor cur{};
                if (s.index.cursor_begin(cur)) {
                    do {
                        std::string_view k;
                        uint64_t raw = 0;
                        if (!s.index.cursor_read(cur, k, raw)) continue;
                        const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
                        if (!b || (!b->is_tombstone_ && b->buf_.size() == 0)) {
                            to_erase.emplace_back(std::string(k), b ? b->merkle_hash() : 0);
                        } else {
                            ++total_live_keys;
                        }
                    } while (s.index.cursor_next(cur));
                }
                for (const auto& [k, h] : to_erase) {
                    auto er = morphekv_shard_erase(s.index.raw(), merkle_.raw_handle(), as_slice(k), h);
                    if (er.erased && er.old_handle) Blob::release_raw(er.old_handle);
                }
            }
            const uint64_t wal_bytes = wal_ ? wal_->file_size() : 0;
            const size_t rec_ops = wal_ ? wal_->last_recovered_ops() : 0;
            if (wal_ &&
                ((wal_bytes > 32ULL * 1024 * 1024 && rec_ops > total_live_keys * 2) ||
                 (wal_bytes > 256ULL * 1024 * 1024 && rec_ops > total_live_keys + 50000))) {
                compact_wal_unlocked();
            }
            trace_wal_dirty_.store(false, std::memory_order_relaxed);
#ifdef MORPHEKV_HAS_TRACE_SINK
            if (rec_ops > 0 && specular_trace_active()) [[unlikely]] {
                const auto snap = specular_snapshot_any_key();
                const Timestamp clk_now = clock_.peek();
                specular_emit_node_action(
                    "CrashAndRecover", snap.val, snap.tomb, snap.has_hlc,
                    snap.hlc, clk_now, false);
            }
#endif
        }

        // Launch per-shard async worker threads
        for (size_t i = 0; i < SHARDS; ++i) {
            shards_[i]->core_thread = std::thread([this, i]() {
                auto& s = *shards_[i];
                for (;;) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lk(s.q_mu);
                        s.q_cv.wait(lk, [&]() {
                            return s.stop_flag.load(std::memory_order_acquire) || !s.q.empty();
                        });
                        if (s.q.empty()) {
                            if (s.stop_flag.load(std::memory_order_acquire)) break;
                            continue;
                        }
                        task = std::move(s.q.front());
                        s.q.pop();
                    }
                    if (task) {
                        try { task(); } catch (...) {}
                        async_enqueued_.fetch_sub(1, std::memory_order_release);
                    }
                }
            });
        }
    }

    ~Engine() {
        for (size_t i = 0; i < SHARDS; ++i) {
            shards_[i]->stop_flag.store(true, std::memory_order_release);
            shards_[i]->q_cv.notify_all();
            if (shards_[i]->core_thread.joinable()) {
                shards_[i]->core_thread.join();
            }
        }
        if (wal_) {
            for (size_t i = 0; i < SHARDS; ++i) {
                try {
                    std::lock_guard<std::mutex> wlk(shards_[i]->write_mu);
                    flush_shard_wal_locked(*shards_[i]);
                } catch (...) {}
            }
        }
    }

    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    static constexpr size_t shard_count() noexcept { return SHARDS; }

    CredentialManager& credentials() noexcept { return *credentials_; }
    HybridLogicalClock& get_clock() noexcept { return clock_; }
    ZstdManager* get_zstd_manager() const noexcept { return zstd_manager_.get(); }
    MerkleTree& merkle() noexcept { return merkle_; }
#ifdef MORPHEKV_HAS_TRACE_SINK
    static void reload_specular_trace() noexcept {
        SpecularTraceConfig::instance().reload();
    }
    bool specular_is_wal_dirty() const noexcept {
        return trace_wal_dirty_.load(std::memory_order_relaxed);
    }
    int specular_val_tag_for_blob(const Blob* b) const {
        return specular_val_tag_blob(b);
    }
    static bool specular_is_trace_active() noexcept {
        return specular_trace_active();
    }
    static int64_t specular_relative_wall(int64_t wall_us) noexcept {
        return specular_rel_wall(wall_us);
    }
#endif

    // Atomic immutable snapshot helpers for anti-entropy replication (no TOCTOU across meta/val).
    morphe::Buffer encode_meta_for_blob(const Blob& b) const {
        if (!b.has_hlc_) return {};
        using namespace morphe::literals;
        morphe::Buffer out;
        out.reserve(160);
        out.init_object();
        out.set_i64(0, "ts"_hk, b.hlc_.wall_time);
        out.set_i64(0, "l"_hk, b.hlc_.logical);
        out.set_i64(0, "n"_hk, b.hlc_.node_id);
        if (b.is_tombstone_) out.set_bool(0, "tombstone"_hk, true);
        if (b.expires_at_us_ > 0 && !b.is_tombstone_) out.set_i64(0, "exp"_hk, b.expires_at_us_);
        return out;
    }

    std::optional<morphe::Buffer> materialize_blob_value(const Blob& b) const {
        if (b.is_tombstone_ || b.buf_.size() == 0) return morphe::Buffer{};
        if (!b.compressed_) return b.buf_;
        if (!zstd_manager_) return std::nullopt;
        std::vector<uint8_t> raw(b.original_size_);
        if (!zstd_manager_->decompress_into(b.buf_.data(), b.buf_.size(), raw.data(), raw.size())) {
            return std::nullopt;
        }
        return morphe::Buffer(std::move(raw));
    }

    // Flush the single shard WAL owning `key` to disk before outbound replication.
    void flush_key_shard(std::string_view key) {
        if (!wal_) return;
        auto& s = *shards_[get_routing_shard(key)];
        bool flushed_any = false;
        {
            std::lock_guard<std::mutex> wlk(s.write_mu);
            if (s.swal.wal_buf.len > 0) {
                flush_shard_wal_locked(s);
                flushed_any = true;
            }
        }
        if (flushed_any) {
            wal_->flush();
        }
    }

    void set_cdc_sink(std::function<void(CdcRecord&&)> sink) {
        cdc_sink_ = std::move(sink);
        cdc_enabled_.store(static_cast<bool>(cdc_sink_) || (cdc_bus_ && cdc_bus_->is_running()),
                           std::memory_order_release);
    }

    bool enable_cdc(const std::string& endpoint, size_t max_queue_size = 65536, int sndhwm = 10000) {
        if (!cdc_bus_) {
            cdc_bus_ = std::make_unique<CdcBus>(max_queue_size, sndhwm);
        }
        const bool ok = cdc_bus_->start(endpoint);
        cdc_enabled_.store(ok, std::memory_order_release);
        return ok;
    }

    void disable_cdc() {
        cdc_enabled_.store(static_cast<bool>(cdc_sink_), std::memory_order_release);
        if (cdc_bus_) {
            cdc_bus_->stop();
        }
    }

    CdcBus* cdc_bus() const noexcept { return cdc_bus_.get(); }
    [[nodiscard]] bool is_cdc_enabled() const noexcept {
        return cdc_enabled_.load(std::memory_order_relaxed);
    }

    size_t get_routing_shard(std::string_view key) const noexcept {
        return static_cast<size_t>(morphekv_store_routing_shard(as_slice(key), SHARDS));
    }

    std::optional<size_t> routing_shard_for_prefix(std::string_view prefix) const noexcept {
        if (has_complete_routing_tag(prefix)) {
            return get_routing_shard(prefix);
        }
        return std::nullopt;
    }

    template <typename Func>
    std::future<typename std::invoke_result_t<Func>>
    submit_to_shard_idx(size_t h, Func&& f) {
        using ReturnType = typename std::invoke_result_t<Func>;
        auto& s = *shards_[h];
        auto p = std::make_shared<std::promise<ReturnType>>();
        auto fut = p->get_future();
        async_enqueued_.fetch_add(1, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lk(s.q_mu);
            s.q.push([p, fn = std::forward<Func>(f)]() mutable {
                try {
                    if constexpr (std::is_void_v<ReturnType>) {
                        fn();
                        p->set_value();
                    } else {
                        p->set_value(fn());
                    }
                } catch (...) {
                    p->set_exception(std::current_exception());
                }
            });
        }
        s.q_cv.notify_one();
        return fut;
    }

    void wait_all_shards() {
        if (async_enqueued_.load(std::memory_order_acquire) == 0) return;
        std::vector<std::future<void>> futs;
        futs.reserve(SHARDS);
        for (size_t i = 0; i < SHARDS; ++i) {
            futs.push_back(submit_to_shard_idx(i, []() {}));
        }
        for (auto& f : futs) f.get();
    }

    // ---- WAL Recovery / Internal Apply Helpers ----
    void apply_put(std::string_view key, std::string_view body) {
        const bool is_meta = KeyBuilder::is_meta(key);
        const bool is_sys = key.starts_with("sys:");
        if (is_meta && key.size() > 5) {
            using namespace morphe::literals;
            if (body.size() < morphe::config::node_size) {
                return;
            }
            morphe::BufferView view_buf(reinterpret_cast<const uint8_t*>(body.data()), body.size());
            int64_t recovered_exp = 0;
            if (auto exp = view_buf.try_get_i64(0, "exp"_hk); exp && *exp > 0) {
                recovered_exp = *exp;
            }
            bool tomb = false;
            if (auto tb = view_buf.try_get_bool(0, "tombstone"_hk)) tomb = *tb;
            Timestamp ts{0, 0, 0};
            bool has_ts = false;
            if (auto wi = view_buf.try_get_i64(0, "ts"_hk)) {
                ts.wall_time = *wi;
                has_ts = true;
            } else if (auto wf = view_buf.try_get_f64(0, "ts"_hk)) {
                ts.wall_time = static_cast<int64_t>(*wf);
                has_ts = true;
            }
            if (auto li = view_buf.try_get_i64(0, "l"_hk)) ts.logical = static_cast<uint32_t>(*li);
            if (auto ni = view_buf.try_get_i64(0, "n"_hk)) ts.node_id = static_cast<uint32_t>(*ni);

            // Bug S2-B fix: advance HLC clock past every recovered WAL :meta timestamp
            if (has_ts) {
                clock_.update(ts);
                clock_epoch_.fetch_add(1, std::memory_order_release);
            }

            std::string_view base = KeyBuilder::strip_meta(key);
            auto& bs = *shards_[get_routing_shard(base)];
            uint64_t old_to_release = 0;
            {
                std::unique_lock<std::shared_mutex> lock(bs.read_mu);
                uint64_t cur_raw = 0;
                if (bs.index.find(base, cur_raw) && cur_raw != 0) {
                    auto* updated = new Blob(*Blob::from_raw(cur_raw));
                    if (recovered_exp > 0) updated->expires_at_us_ = recovered_exp;
                    if (has_ts) { updated->hlc_ = ts; updated->has_hlc_ = true; }
                    // Bug S2-A fix: clearing live payload & stale TTL on :meta tombstone preserves Merkle delta
                    if (tomb) {
                        updated->buf_ = morphe::Buffer();
                        updated->compressed_ = false;
                        updated->original_size_ = 0;
                        updated->content_hash_ = 0;
                        updated->expires_at_us_ = 0;
                        updated->is_tombstone_ = true;
                    }
                    old_to_release = upsert_blob_locked(bs, base, BlobPtr(updated));
                } else if (tomb) {
                    auto* tb = new Blob();
                    tb->is_tombstone_ = true;
                    tb->hlc_ = ts;
                    tb->has_hlc_ = has_ts;
                    old_to_release = upsert_blob_locked(bs, base, BlobPtr(tb));
                }
            }
            if (old_to_release) Blob::release_raw(old_to_release);
            return;
        }

        BlobPtr new_blob(new Blob(body, zstd_manager_.get(), true));
        BlobPtr sys_ref = is_sys ? new_blob : BlobPtr{};
        auto& s = *shards_[get_routing_shard(key)];
        uint64_t old_to_release = 0;
        {
            std::unique_lock<std::shared_mutex> lock(s.read_mu);
            old_to_release = upsert_blob_locked(s, key, std::move(new_blob));
        }
        if (old_to_release) Blob::release_raw(old_to_release);
        if (is_sys && sys_ref) apply_system_hooks(key, body, *sys_ref);
    }

    void apply_patch_int(std::string_view key, std::string_view field, int64_t val) {
        auto& s = *shards_[get_routing_shard(key)];
        uint64_t old_raw = 0;
        {
            std::unique_lock<std::shared_mutex> lock(s.read_mu);
            old_raw = apply_patch_int_locked(s, key, field, val);
        }
        if (old_raw) Blob::release_raw(old_raw);
    }

    void apply_patch_str(std::string_view key, std::string_view field, std::string_view val) {
        auto& s = *shards_[get_routing_shard(key)];
        uint64_t old_raw = 0;
        {
            std::unique_lock<std::shared_mutex> lock(s.read_mu);
            old_raw = apply_patch_str_locked(s, key, field, val);
        }
        if (old_raw) Blob::release_raw(old_raw);
    }

    bool apply_del(std::string_view key) {
        auto& s = *shards_[get_routing_shard(key)];
        std::pair<bool, uint64_t> res{false, 0};
        {
            std::unique_lock<std::shared_mutex> lock(s.read_mu);
            res = apply_del_locked(s, key);
        }
        if (res.second) Blob::release_raw(res.second);
        return res.first;
    }

    // ---- Read APIs ----
    BlobPtr get_view(std::string_view key) {
        const size_t h = get_routing_shard(key);
        auto& s = *shards_[h];
        {
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            uint64_t raw = 0;
            if (s.index.find(key, raw) && raw != 0) {
                const Blob* b = Blob::from_raw(raw);
                if (b->expires_at_us_ != 0 && b->is_expired(now_epoch_us())) [[unlikely]] return nullptr;
                return BlobPtr(b, true);
            }
        }
        if (key.size() > 5 && KeyBuilder::is_meta(key)) {
            std::string_view base = KeyBuilder::strip_meta(key);
            auto& bs = *shards_[get_routing_shard(base)];
            std::shared_lock<std::shared_mutex> lock(bs.read_mu);
            uint64_t raw = 0;
            if (bs.index.find(base, raw) && raw != 0) {
                const Blob* b = Blob::from_raw(raw);
                if (b->has_hlc_ || b->is_tombstone_ || b->buf_.size() > 0) {
                    auto& mbuf = format_meta_tl(b->hlc_, b->is_tombstone_, b->expires_at_us_);
                    auto* out = new Blob();
                    out->buf_ = mbuf;
                    out->original_size_ = static_cast<uint32_t>(out->buf_.size());
                    out->content_hash_ = Blob::non_zero_hash(out->buf_.data(), out->buf_.size());
                    return BlobPtr(out);
                }
            }
        }
        return nullptr;
    }

    BlobPtr get_blob(std::string_view key, uint32_t principal_id = INTERNAL_UID) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::READ) && !(perm & Permission::ADMIN)) return nullptr;
        }
        auto view = get_view(key);
        if (!view || view->buf_.size() == 0) return nullptr;
        if (!view->compressed_) return view;

        std::vector<uint8_t> raw(view->original_size_);
        if (!zstd_manager_->decompress_into(view->buf_.data(), view->buf_.size(),
                                            raw.data(), raw.size())) {
            return nullptr;
        }
        auto* out = new Blob();
        out->buf_ = morphe::Buffer(std::move(raw));
        out->compressed_ = false;
        out->original_size_ = static_cast<uint32_t>(out->buf_.size());
        out->content_hash_ = view->content_hash_;
        return BlobPtr(out);
    }

    morphe::Buffer get(std::string_view key, uint32_t principal_id = ADMIN_UID) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::READ) && !(perm & Permission::ADMIN)) return {};
        }
        auto view = get_view(key);
        if (!view || view->buf_.size() == 0) return {};
        if (view->compressed_) {
            std::vector<uint8_t> raw(view->original_size_);
            if (!zstd_manager_->decompress_into(view->buf_.data(), view->buf_.size(),
                                                raw.data(), raw.size())) {
                return {};
            }
            return morphe::Buffer(std::move(raw));
        }
        return view->buf_;
    }

    // ---- Write APIs ----
    void put(std::string key, std::string json_body,
             uint32_t principal_id = ADMIN_UID, int64_t ttl_ms = 0) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) {
                throw std::runtime_error("Unauthorized: Access Denied for key " + key);
            }
        }
        const bool is_meta = KeyBuilder::is_meta(key);
        validate_wal_key_size(key, is_meta);
        const bool is_sys = key.starts_with("sys:");
        auto* nb = new Blob(json_body, zstd_manager_.get(), !is_meta);
        const int64_t expires_at_us = (ttl_ms > 0) ? (now_epoch_us() + ttl_ms * 1000LL) : 0;
        nb->expires_at_us_ = expires_at_us;
        BlobPtr new_blob(nb);
        BlobPtr sys_ref = is_sys ? new_blob : BlobPtr{};

        const size_t k_idx = get_routing_shard(key);
        const bool want_cdc = cdc_enabled_.load(std::memory_order_relaxed) && !is_meta;
#ifdef MORPHEKV_HAS_TRACE_SINK
        const bool want_trace = !is_meta && specular_trace_active();
        const int trace_val_tag = want_trace ? specular_val_tag_blob(nb) : 0;
#endif
        Timestamp commit_hlc{0, 0, 0};
        uint64_t old_to_release = 0;

        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);

            commit_hlc = next_timestamp();
            nb->hlc_ = commit_hlc;
            nb->has_hlc_ = true;
            nb->is_tombstone_ = false;

            append_wal_shard_locked(s, WalOp::PUT, key, json_body);
            if (!is_meta) {
                append_meta_wal_shard_locked(s, key, commit_hlc, false, expires_at_us);
            }
            old_to_release = upsert_blob_locked(s, key, std::move(new_blob));
        }

        if (old_to_release) Blob::release_raw(old_to_release);
        if (is_sys && sys_ref) apply_system_hooks(key, json_body, *sys_ref);
#ifdef MORPHEKV_HAS_TRACE_SINK
        if (want_trace) [[unlikely]] {
            specular_emit_node_action(
                "LocalPut", trace_val_tag, false, true, commit_hlc, commit_hlc, true);
        }
#endif
        if (want_cdc) [[unlikely]] {
            CdcEvent ev;
            ev.op = CdcOp::PUT;
            ev.hlc = commit_hlc;
            ev.key = std::move(key);
            ev.payload = std::move(json_body);
            emit_cdc(std::move(ev));
        }
    }

    CasResult cas_put(std::string key, std::string payload, uint64_t expected_hash,
                      uint32_t principal_id = ADMIN_UID, int64_t ttl_ms = 0) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) {
                throw std::runtime_error("Unauthorized: Access Denied for key " + key);
            }
        }
        const bool is_meta = KeyBuilder::is_meta(key);
        validate_wal_key_size(key, is_meta);
        const bool is_sys = key.starts_with("sys:");
        auto* nb = new Blob(payload, zstd_manager_.get(), !is_meta);
        const int64_t now_us = now_epoch_us();
        const int64_t expires_at_us = (ttl_ms > 0) ? (now_us + ttl_ms * 1000LL) : 0;
        nb->expires_at_us_ = expires_at_us;
        const uint64_t new_hash = nb->content_hash();
        BlobPtr new_blob(nb);
        BlobPtr sys_ref = is_sys ? new_blob : BlobPtr{};

        const size_t k_idx = get_routing_shard(key);
#ifdef MORPHEKV_HAS_TRACE_SINK
        const bool want_trace = !is_meta && specular_trace_active();
        const int trace_val_tag = want_trace ? specular_val_tag_blob(nb) : 0;
#endif
        Timestamp commit_hlc{0, 0, 0};
        uint64_t old_to_release = 0;

        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);

            uint64_t actual = 0;
            uint64_t cur_raw = 0;
            if (s.index.find(key, cur_raw) && cur_raw != 0) {
                const Blob* cur = Blob::from_raw(cur_raw);
                if (cur->buf_.size() > 0 && !cur->is_tombstone_ && !cur->is_expired(now_us)) {
                    actual = cur->content_hash();
                }
            }
            if (actual != expected_hash) {
                return {false, 0, actual};
            }

            commit_hlc = next_timestamp();
            nb->hlc_ = commit_hlc;
            nb->has_hlc_ = true;
            nb->is_tombstone_ = false;

            // Buffer BOTH data and :meta WAL entries while new_blob remains RAII-owned,
            // then commit to B+Tree/Merkle atomically once WAL buffering succeeds.
            append_wal_shard_locked(s, WalOp::PUT, key, payload);
            if (!is_meta) {
                append_meta_wal_shard_locked(s, key, commit_hlc, false, expires_at_us);
            }
            old_to_release = upsert_blob_locked(s, key, std::move(new_blob));
        }

        if (old_to_release) Blob::release_raw(old_to_release);
        if (is_sys && sys_ref) apply_system_hooks(key, payload, *sys_ref);
#ifdef MORPHEKV_HAS_TRACE_SINK
        if (want_trace) [[unlikely]] {
            specular_emit_node_action(
                "LocalPut", trace_val_tag, false, true, commit_hlc, commit_hlc, true);
        }
#endif
        if (cdc_enabled_.load(std::memory_order_relaxed) && !is_meta) [[unlikely]] {
            CdcEvent ev;
            ev.op = CdcOp::PUT;
            ev.hlc = commit_hlc;
            ev.key = std::move(key);
            ev.payload = std::move(payload);
            emit_cdc(std::move(ev));
        }
        return {true, new_hash, expected_hash};
    }

    void patch_int(std::string key, std::string field, int64_t val,
                   uint32_t principal_id = ADMIN_UID) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) {
                throw std::runtime_error("Unauthorized: Access Denied for key " + key);
            }
        }
        validate_wal_key_size(key, KeyBuilder::is_meta(key));
        std::string wal_patch = encode_wal_patch_i64(field, val);
        const size_t k_idx = get_routing_shard(key);
        Timestamp commit_hlc{0, 0, 0};
        uint64_t old_raw = 0;
        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);
            commit_hlc = next_timestamp();
            append_wal_shard_locked(s, WalOp::PATCH_I64, key, wal_patch);
            append_meta_wal_shard_locked(s, key, commit_hlc, false, 0);
            old_raw = apply_patch_int_locked(s, key, field, val, commit_hlc, true);
        }
        if (old_raw) Blob::release_raw(old_raw);
        if (cdc_enabled_.load(std::memory_order_relaxed)) [[unlikely]] {
            CdcEvent ev;
            ev.op = CdcOp::PATCH_I64;
            ev.hlc = commit_hlc;
            ev.key = std::move(key);
            ev.field = std::move(field);
            ev.val_i64 = val;
            emit_cdc(std::move(ev));
        }
    }

    void patch_str(std::string key, std::string field, std::string val,
                   uint32_t principal_id = ADMIN_UID) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) {
                throw std::runtime_error("Unauthorized: Access Denied for key " + key);
            }
        }
        validate_wal_key_size(key, KeyBuilder::is_meta(key));
        std::string wal_patch = encode_wal_patch_str(field, val);
        const size_t k_idx = get_routing_shard(key);
        Timestamp commit_hlc{0, 0, 0};
        uint64_t old_raw = 0;
        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);
            commit_hlc = next_timestamp();
            append_wal_shard_locked(s, WalOp::PATCH_STR, key, wal_patch);
            append_meta_wal_shard_locked(s, key, commit_hlc, false, 0);
            old_raw = apply_patch_str_locked(s, key, field, val, commit_hlc, true);
        }
        if (old_raw) Blob::release_raw(old_raw);
        if (cdc_enabled_.load(std::memory_order_relaxed)) [[unlikely]] {
            CdcEvent ev;
            ev.op = CdcOp::PATCH_STR;
            ev.hlc = commit_hlc;
            ev.key = std::move(key);
            ev.field = std::move(field);
            ev.payload = std::move(val);
            emit_cdc(std::move(ev));
        }
    }

    bool del(const std::string& key, uint32_t principal_id = ADMIN_UID) {
        if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
            auto perm = credentials_->check_permission(principal_id, key);
            if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) return false;
        }
        validate_wal_key_size(key, KeyBuilder::is_meta(key));
        const size_t k_idx = get_routing_shard(key);
        Timestamp commit_hlc{0, 0, 0};
        std::pair<bool, uint64_t> res{false, 0};
        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);
            commit_hlc = next_timestamp();
            append_wal_shard_locked(s, WalOp::DELETE_, key, "");
            append_meta_wal_shard_locked(s, key, commit_hlc, true, 0);
            res = apply_del_locked(s, key, commit_hlc, true);
        }
        if (res.second) Blob::release_raw(res.second);
#ifdef MORPHEKV_HAS_TRACE_SINK
        if (!KeyBuilder::is_meta(key) && specular_trace_active()) [[unlikely]] {
            specular_emit_node_action(
                "LocalDelete", 0, true, true, commit_hlc, commit_hlc, true);
        }
#endif
        if (cdc_enabled_.load(std::memory_order_relaxed)) [[unlikely]] {
            CdcEvent ev;
            ev.op = CdcOp::DEL;
            ev.hlc = commit_hlc;
            ev.key = key;
            emit_cdc(std::move(ev));
        }
        return res.first;
    }

    void batch_put(const morphe::Buffer& batch, uint32_t principal_id = ADMIN_UID) {
        if (batch.size() < morphe::config::node_size) return;
        struct PreparedPut {
            std::string_view key;
            std::string_view val;
            Blob* raw_blob;
            BlobPtr blob;
            size_t k_shard;
        };
        std::vector<PreparedPut> prepared;
        std::array<bool, SHARDS> touched{};
        const auto bv = batch.view();
        const uint8_t* base_ptr = bv.data();
        const size_t bound = bv.size();
        for (auto it = bv.begin(0), end = bv.end(0); it != end; ++it) {
            std::string_view key_sv = it->key;
            if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
                auto perm = credentials_->check_permission(principal_id, key_sv);
                if (!(perm & Permission::WRITE) && !(perm & Permission::ADMIN)) {
                    throw std::runtime_error("Unauthorized: Access Denied for key " + std::string(key_sv));
                }
            }
            if (it->value_type != morphe::Type::String && it->value_type != morphe::Type::Bytes) continue;
            const size_t payload_hdr = it->value_offset + 1;
            if (payload_hdr > bound || bound - payload_hdr < sizeof(uint32_t)) continue;
            uint32_t vlen = 0;
            std::memcpy(&vlen, base_ptr + payload_hdr, sizeof(uint32_t));
            const size_t payload_start = payload_hdr + sizeof(uint32_t);
            if (vlen > bound - payload_start) continue;
            std::string_view val_sv(reinterpret_cast<const char*>(base_ptr + payload_start), vlen);

            const bool is_meta = KeyBuilder::is_meta(key_sv);
            validate_wal_key_size(key_sv, is_meta);
            auto* vb = new Blob(val_sv, zstd_manager_.get(), !is_meta);
            const size_t k_idx = get_routing_shard(key_sv);
            touched[k_idx] = true;
            prepared.push_back({key_sv, val_sv, vb, BlobPtr(vb), k_idx});
        }
        if (prepared.empty()) return;

        struct PendingSys { std::string_view key; std::string_view val; BlobPtr blob; };
        std::vector<PendingSys> sys_hooks;
        std::vector<uint64_t> old_handles;
        old_handles.reserve(prepared.size());
        {
            std::vector<std::unique_lock<std::mutex>> wlocks;
            std::vector<std::unique_lock<std::shared_mutex>> slocks;
            for (size_t i = 0; i < SHARDS; ++i) if (touched[i]) wlocks.emplace_back(shards_[i]->write_mu);
            for (size_t i = 0; i < SHARDS; ++i) if (touched[i]) slocks.emplace_back(shards_[i]->read_mu);

            std::vector<BatchOp> wal_batch;
            wal_batch.reserve(prepared.size() * 2);
            std::vector<std::string> owned_meta_bufs;
            owned_meta_bufs.reserve(prepared.size() * 2);
            const bool want_cdc = cdc_enabled_.load(std::memory_order_relaxed);
            std::vector<CdcEvent> cdc_batch;
            if (want_cdc) [[unlikely]] cdc_batch.reserve(prepared.size());
            for (auto& item : prepared) {
                auto now = next_timestamp();
                item.raw_blob->hlc_ = now;
                item.raw_blob->has_hlc_ = true;
                item.raw_blob->is_tombstone_ = false;
                wal_batch.push_back({WalOp::PUT, item.key, item.val});
                if (!KeyBuilder::is_meta(item.key)) {
                    auto& mbuf = format_meta_tl(now, false, 0);
                    owned_meta_bufs.emplace_back(KeyBuilder::meta_key(item.key));
                    std::string_view mkey_sv = owned_meta_bufs.back();
                    owned_meta_bufs.emplace_back(
                        reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
                    std::string_view mval_sv = owned_meta_bufs.back();
                    wal_batch.push_back({WalOp::PUT, mkey_sv, mval_sv});
                }
                if (want_cdc && !KeyBuilder::is_meta(item.key)) [[unlikely]] {
                    CdcEvent ev;
                    ev.op = CdcOp::PUT;
                    ev.hlc = now;
                    ev.key.assign(item.key.data(), item.key.size());
                    ev.payload.assign(item.val.data(), item.val.size());
                    cdc_batch.push_back(std::move(ev));
                }
            }
            for (size_t i = 0; i < SHARDS; ++i) if (touched[i]) flush_shard_wal_locked(*shards_[i]);
            wal_->append_batch(wal_batch);
            trace_wal_dirty_.store(true, std::memory_order_relaxed);

            for (auto& item : prepared) {
                if (item.key.starts_with("sys:")) sys_hooks.push_back({item.key, item.val, item.blob});
                uint64_t prev = upsert_blob_locked(*shards_[item.k_shard], item.key, std::move(item.blob));
                if (prev) old_handles.push_back(prev);
            }
            slocks.clear();
            wlocks.clear();
            if (want_cdc) [[unlikely]] {
                for (auto& ev : cdc_batch) emit_cdc(std::move(ev));
            }
        }
        for (uint64_t h : old_handles) Blob::release_raw(h);
        for (const auto& sh : sys_hooks) if (sh.blob) apply_system_hooks(sh.key, sh.val, *sh.blob);
    }

    morphe::Buffer batch_get(const std::vector<std::string>& keys,
                             uint32_t principal_id = ADMIN_UID) {
        morphe::Buffer res;
        res.reserve(std::max<size_t>(256, keys.size() * 64));
        res.init_object();
        for (const auto& k : keys) {
            if (principal_id != INTERNAL_UID && principal_id != ADMIN_UID) {
                auto perm = credentials_->check_permission(principal_id, k);
                if (!(perm & Permission::READ) && !(perm & Permission::ADMIN)) continue;
            }
            auto view = get_view(k);
            if (!view || view->buf_.size() == 0) continue;
            morphe::HashedKey hk(k);
            if (view->compressed_) {
                if (!zstd_manager_ || !zstd_manager_->get_dict()) continue;
                auto slot = res.set_bytes_uninitialized(0, hk, view->original_size_);
                if (!slot.empty()) {
                    if (!zstd_manager_->decompress_into(view->buf_.data(), view->buf_.size(),
                                                        reinterpret_cast<char*>(slot.data()), slot.size())) {
                        std::memset(slot.data(), 0, slot.size());
                    }
                }
            } else {
                auto v = view->view();
                auto slot = res.set_bytes_uninitialized(0, hk, v.size());
                if (!slot.empty()) std::memcpy(slot.data(), v.data(), v.size());
            }
        }
        return res;
    }

    // ---- LWW Replicated Mutation (Z3-verified morphekv_store_lww_check_and_clock) ----
    bool apply_mutation(const Mutation& m, bool emit_trace = true) {
        validate_wal_key_size(m.key, KeyBuilder::is_meta(m.key));
        const MorphekvTimestamp inc_ts{m.timestamp.wall_time, m.timestamp.logical, m.timestamp.node_id};
        std::string_view val_sv;
        Blob* raw_prebuilt = nullptr;
        BlobPtr prebuilt_val;
        if (!m.is_delete) {
            val_sv = std::string_view(reinterpret_cast<const char*>(m.value.data()), m.value.size());
            const bool is_meta = KeyBuilder::is_meta(m.key);
            raw_prebuilt = new Blob(val_sv, zstd_manager_.get(), !is_meta);
            prebuilt_val = BlobPtr(raw_prebuilt);
        }

        const size_t k_idx = get_routing_shard(m.key);
        const bool is_sys = (!m.is_delete && m.key.starts_with("sys:"));
        BlobPtr sys_ref = is_sys ? prebuilt_val : BlobPtr{};
        uint64_t old_to_release = 0;
        bool applied = false;
#ifdef MORPHEKV_HAS_TRACE_SINK
        const bool want_trace = emit_trace && !KeyBuilder::is_meta(m.key) && specular_trace_active();
        const int msg_val_tag = want_trace ? (m.is_delete ? 0 : specular_val_tag_blob(raw_prebuilt)) : 0;
        int post_val_tag = 0;
        bool post_tomb = false;
        bool post_has_hlc = false;
        Timestamp post_hlc{0, 0, 0};
        Timestamp post_clk{0, 0, 0};
        bool post_dirty = false;
#else
        (void)emit_trace;
#endif

        {
            auto& s = *shards_[k_idx];
            std::lock_guard<std::mutex> wlk(s.write_mu);
            std::unique_lock<std::shared_mutex> slk(s.read_mu);

            MorphekvTimestamp local_ts{0, 0, 0};
            bool has_local = false;
            const Blob* cur_blob = nullptr;
            uint64_t cur_raw = 0;
            if (s.index.find(m.key, cur_raw) && cur_raw != 0) {
                cur_blob = Blob::from_raw(cur_raw);
                if (cur_blob->has_hlc_) {
                    local_ts = MorphekvTimestamp{cur_blob->hlc_.wall_time, cur_blob->hlc_.logical, cur_blob->hlc_.node_id};
                    has_local = true;
                }
            }
            applied = morphekv_store_lww_check_and_clock(
                clock_.raw_state(), &inc_ts, &local_ts, has_local, now_epoch_us());
            clock_epoch_.fetch_add(1, std::memory_order_release);
            if (applied) {
                if (m.is_delete) {
                    append_wal_shard_locked(s, WalOp::DELETE_, m.key, "");
                    append_meta_wal_shard_locked(s, m.key, m.timestamp, true, 0);
                    auto r = apply_del_locked(s, m.key, m.timestamp, true);
                    old_to_release = r.second;
                } else {
                    raw_prebuilt->hlc_ = m.timestamp;
                    raw_prebuilt->has_hlc_ = true;
                    raw_prebuilt->is_tombstone_ = false;
                    append_wal_shard_locked(s, WalOp::PUT, m.key, val_sv);
                    append_meta_wal_shard_locked(s, m.key, m.timestamp, false, 0);
                    old_to_release = upsert_blob_locked(s, m.key, std::move(prebuilt_val));
                }
#ifdef MORPHEKV_HAS_TRACE_SINK
                if (want_trace) [[unlikely]] {
                    post_val_tag = msg_val_tag;
                    post_tomb = m.is_delete;
                    post_has_hlc = true;
                    post_hlc = m.timestamp;
                    post_clk = clock_.peek();
                    post_dirty = true;
                }
#endif
            }
#ifdef MORPHEKV_HAS_TRACE_SINK
            else if (want_trace) [[unlikely]] {
                if (cur_blob) {
                    post_val_tag = specular_val_tag_blob(cur_blob);
                    post_tomb = cur_blob->is_tombstone_;
                    post_has_hlc = cur_blob->has_hlc_;
                    post_hlc = cur_blob->hlc_;
                }
                post_clk = clock_.peek();
                post_dirty = trace_wal_dirty_.load(std::memory_order_relaxed);
            }
#endif
        }

        if (old_to_release) Blob::release_raw(old_to_release);
        if (applied && is_sys && sys_ref) apply_system_hooks(m.key, val_sv, *sys_ref);
#ifdef MORPHEKV_HAS_TRACE_SINK
        if (want_trace) [[unlikely]] {
            const uint32_t dst_id = clock_.get_node_id();
            std::string actor = "node" + std::to_string(dst_id);
            std::string json;
            json.reserve(256);
            json += "{\"dst\":";
            json += std::to_string(dst_id);
            json += ",\"src\":";
            json += std::to_string(m.timestamp.node_id);
            json += ",\"applied\":";
            json += applied ? "true" : "false";
            json += ",\"val\":";
            json += std::to_string(post_val_tag);
            json += ",\"tomb\":";
            json += post_tomb ? "true" : "false";
            json += ",\"hasHlc\":";
            json += post_has_hlc ? "true" : "false";
            json += ",\"keyWall\":";
            json += std::to_string(post_has_hlc ? specular_rel_wall(post_hlc.wall_time) : 0);
            json += ",\"keyLog\":";
            json += std::to_string(post_has_hlc ? post_hlc.logical : 0u);
            json += ",\"keyNode\":";
            json += std::to_string(post_has_hlc ? post_hlc.node_id : 0u);
            json += ",\"msgVal\":";
            json += std::to_string(msg_val_tag);
            json += ",\"msgTomb\":";
            json += m.is_delete ? "true" : "false";
            json += ",\"msgWall\":";
            json += std::to_string(specular_rel_wall(m.timestamp.wall_time));
            json += ",\"msgLog\":";
            json += std::to_string(m.timestamp.logical);
            json += ",\"msgNode\":";
            json += std::to_string(m.timestamp.node_id);
            json += ",\"clkWall\":";
            json += std::to_string(specular_rel_wall(post_clk.wall_time));
            json += ",\"clkLog\":";
            json += std::to_string(post_clk.logical);
            json += ",\"walDirty\":";
            json += post_dirty ? "true" : "false";
            json += "}";
            dendron::trace::TraceSink::instance().emit("MorphekvSyncWal", actor, "RecvSync", json);
        }
#endif
        return applied;
    }

    // ---- Flush & Compaction ----
    void flush() {
        if (!wal_) return;
        for (size_t i = 0; i < SHARDS; ++i) {
            std::lock_guard<std::mutex> wlk(shards_[i]->write_mu);
            flush_shard_wal_locked(*shards_[i]);
        }
        wal_->flush();
        trace_wal_dirty_.store(false, std::memory_order_relaxed);
#ifdef MORPHEKV_HAS_TRACE_SINK
        if (specular_trace_active()) [[unlikely]] {
            const auto snap = specular_snapshot_any_key();
            const Timestamp clk_now = clock_.peek();
            specular_emit_node_action(
                "FlushWal", snap.val, snap.tomb, snap.has_hlc,
                snap.hlc, clk_now, false);
        }
#endif
    }

    bool compact_wal_unlocked(
        uint64_t tombstone_ttl_ms = 24ULL * 3600ULL * 1000ULL,
        std::vector<std::shared_lock<std::shared_mutex>>* active_read_locks = nullptr) {
        if (!wal_) return false;
        const int64_t now_wall_us = clock_.now().wall_time;

        struct DeferredErasure { size_t shard; std::string key; uint64_t hash; };
        std::vector<DeferredErasure> deferred;

        size_t shard_idx = 0;
        MorphekvBTreeCursor cur{};
        bool has_cur = shards_[0]->index.cursor_begin(cur);

        bool ok = wal_->compact_streaming(
            [&](std::vector<std::pair<std::string, std::string>>& out_chunk) -> bool {
                out_chunk.clear();
                size_t chunk_bytes = 0;
                while (shard_idx < SHARDS) {
                    auto& s = *shards_[shard_idx];
                    while (has_cur) {
                        std::string_view ksv;
                        uint64_t raw = 0;
                        const bool read_ok = s.index.cursor_read(cur, ksv, raw);
                        has_cur = s.index.cursor_next(cur);
                        if (!read_ok) continue;
                        const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
                        if (!b) {
                            deferred.push_back({shard_idx, std::string(ksv), 0});
                            continue;
                        }
                        if (b->is_tombstone_) {
                            if (b->is_tombstone_expired(now_wall_us, tombstone_ttl_ms)) {
                                deferred.push_back({shard_idx, std::string(ksv), b->merkle_hash()});
                            } else if (!KeyBuilder::is_meta(ksv) && b->has_hlc_) {
                                auto& mbuf = format_meta_tl(b->hlc_, true, 0);
                                std::string mkey = std::string(ksv) + ":meta";
                                std::string mval(reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
                                chunk_bytes += mkey.size() + mval.size() + 16;
                                out_chunk.emplace_back(std::move(mkey), std::move(mval));
                                if (out_chunk.size() >= 5000 || chunk_bytes >= 16ULL * 1024 * 1024) return true;
                            }
                            continue;
                        }
                        if (b->buf_.size() == 0) {
                            deferred.push_back({shard_idx, std::string(ksv), b->merkle_hash()});
                            continue;
                        }
                        std::string val_str;
                        if (b->compressed_) {
                            val_str.resize(b->original_size_);
                            if (!zstd_manager_->decompress_into(b->buf_.data(), b->buf_.size(),
                                                                val_str.data(), val_str.size())) {
                                return false;
                            }
                        } else {
                            val_str.assign(reinterpret_cast<const char*>(b->buf_.data()), b->buf_.size());
                        }
                        if (is_expired_meta_tombstone(ksv, val_str, now_wall_us, tombstone_ttl_ms)) {
                            std::string_view base_key = KeyBuilder::strip_meta(ksv);
                            auto& base_s = *shards_[get_routing_shard(base_key)];
                            uint64_t braw = 0;
                            const bool base_live = (base_s.index.find(base_key, braw) && braw != 0 &&
                                                    Blob::from_raw(braw)->buf_.size() > 0);
                            if (!base_live) {
                                deferred.push_back({shard_idx, std::string(ksv), b->merkle_hash()});
                                continue;
                            }
                        }
                        chunk_bytes += ksv.size() + val_str.size() + 16;
                        out_chunk.emplace_back(std::string(ksv), std::move(val_str));
                        if ((b->has_hlc_ || b->expires_at_us_ > 0) && !KeyBuilder::is_meta(ksv)) {
                            auto& mbuf = format_meta_tl(b->hlc_, false, b->expires_at_us_);
                            std::string mkey = std::string(ksv) + ":meta";
                            std::string mval(reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
                            chunk_bytes += mkey.size() + mval.size() + 16;
                            out_chunk.emplace_back(std::move(mkey), std::move(mval));
                        }
                        if (out_chunk.size() >= 5000 || chunk_bytes >= 16ULL * 1024 * 1024) return true;
                    }
                    ++shard_idx;
                    if (shard_idx < SHARDS) {
                        has_cur = shards_[shard_idx]->index.cursor_begin(cur);
                    }
                }
                return !out_chunk.empty();
            });

        if (ok && !deferred.empty()) {
            std::vector<std::unique_lock<std::shared_mutex>> write_locks;
            if (active_read_locks != nullptr) {
                active_read_locks->clear();
                write_locks.reserve(SHARDS);
                for (size_t i = 0; i < SHARDS; ++i) write_locks.emplace_back(shards_[i]->read_mu);
            }
            std::vector<uint64_t> old_handles;
            for (const auto& de : deferred) {
                auto er = morphekv_shard_erase(
                    shards_[de.shard]->index.raw(), merkle_.raw_handle(),
                    as_slice(de.key), de.hash);
                if (er.erased && er.old_handle) old_handles.push_back(er.old_handle);
            }
            write_locks.clear();
            for (uint64_t h : old_handles) Blob::release_raw(h);
        }
        return ok;
    }

    bool compact_wal(uint64_t tombstone_ttl_ms = 24ULL * 3600ULL * 1000ULL) {
        if (!wal_) return false;
        std::vector<std::unique_lock<std::mutex>> wlocks;
        wlocks.reserve(SHARDS);
        for (size_t i = 0; i < SHARDS; ++i) {
            wlocks.emplace_back(shards_[i]->write_mu);
            flush_shard_wal_locked(*shards_[i]);
        }
        wait_all_shards();
        std::vector<std::shared_lock<std::shared_mutex>> rlocks;
        rlocks.reserve(SHARDS);
        for (size_t i = 0; i < SHARDS; ++i) rlocks.emplace_back(shards_[i]->read_mu);
        const bool ok = compact_wal_unlocked(tombstone_ttl_ms, &rlocks);
        rlocks.clear();
        wlocks.clear();
        if (ok) {
            trace_wal_dirty_.store(false, std::memory_order_relaxed);
#ifdef MORPHEKV_HAS_TRACE_SINK
            if (specular_trace_active()) [[unlikely]] {
                const auto snap = specular_snapshot_any_key();
                const Timestamp clk_now = clock_.peek();
                specular_emit_node_action(
                    "CompactWal", snap.val, snap.tomb, snap.has_hlc,
                    snap.hlc, clk_now, false);
            }
#endif
        }
        return ok;
    }

    WalStats get_wal_stats() const noexcept { return wal_->stats(); }
    uint64_t get_merkle_root_hash() noexcept { return merkle_.get_root_hash(); }
    uint64_t get_merkle_node(int level, int index) const noexcept {
        return merkle_.get_node_hash(level, static_cast<size_t>(index));
    }

    // ---- Merkle Bucket & Prefix Range Scans ----
    std::vector<std::pair<std::string, uint64_t>> get_bucket_keys(int bucket_idx) {
        std::vector<std::pair<std::string, uint64_t>> result;
        if (bucket_idx < 0 || bucket_idx >= 65536) return result;
        const uint32_t bkt = static_cast<uint32_t>(bucket_idx);
        const int64_t now_us = now_epoch_us();
        for (size_t i = 0; i < SHARDS; ++i) {
            auto& s = *shards_[i];
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            MorphekvBTreeCursor cur{};
            if (!s.index.cursor_begin(cur)) continue;
            do {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw) || raw == 0) continue;
                const Blob* b = Blob::from_raw(raw);
                if (!b->is_tombstone_ && (b->buf_.size() == 0 || b->is_expired(now_us))) continue;
                if (morphekv_sync_key_in_bucket(as_slice(k), bkt)) {
                    result.emplace_back(std::string(k), b->merkle_hash());
                }
            } while (s.index.cursor_next(cur));
        }
        return result;
    }

    std::string get_max_key_with_prefix(const std::string& prefix) {
        std::string upper(prefix.size(), '\0');
        const auto ub = morphekv_store_prefix_upper_bound(
            as_slice(prefix), as_mut_slice(upper.data(), upper.size()));
        if (ub.has_upper && ub.out_len > 0) {
            upper.resize(static_cast<size_t>(ub.out_len));
        } else {
            upper.clear();
        }

        std::string max_key;
        bool found = false;
        const int64_t now_us = now_epoch_us();

        auto scan_shard = [&](Shard& s) {
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            MorphekvBTreeCursor cur{};
            bool ok = false;
            if (ub.has_upper) {
                if (s.index.lower_bound(upper, cur)) {
                    ok = s.index.cursor_prev(cur);
                } else {
                    ok = s.index.cursor_last(cur);
                }
            } else {
                ok = s.index.cursor_last(cur);
            }
            while (ok) {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw)) break;
                if (!k.starts_with(prefix)) break;
                const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
                if (!KeyBuilder::is_meta(k) && b && !b->is_tombstone_ &&
                    b->buf_.size() > 0 && !b->is_expired(now_us)) {
                    if (!found || k > max_key) {
                        max_key.assign(k.data(), k.size());
                        found = true;
                    }
                    break;
                }
                ok = s.index.cursor_prev(cur);
            }
        };

        if (has_complete_routing_tag(prefix)) {
            scan_shard(*shards_[get_routing_shard(prefix)]);
        } else {
            for (size_t i = 0; i < SHARDS; ++i) scan_shard(*shards_[i]);
        }
        return max_key;
    }

    std::vector<std::pair<std::string, morphe::Buffer>>
    scan_prefix_kv(const std::string& prefix, const std::string& start_key,
                   size_t limit, uint32_t principal_id = ADMIN_UID) {
        if (limit == 0) return {};
        const int64_t now_us = now_epoch_us();
        const bool check_acl = (principal_id != INTERNAL_UID && principal_id != ADMIN_UID);

        auto scan_shard = [&](size_t shard_idx,
                              std::vector<std::pair<std::string, morphe::Buffer>>& out) {
            auto& s = *shards_[shard_idx];
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            MorphekvBTreeCursor cur{};
            bool ok = false;
            if (!start_key.empty() && start_key >= prefix) {
                ok = s.index.lower_bound(start_key, cur);
                if (ok) {
                    std::string_view k;
                    uint64_t r = 0;
                    if (s.index.cursor_read(cur, k, r) && k == start_key) {
                        ok = s.index.cursor_next(cur);
                    }
                }
            } else {
                ok = prefix.empty() ? s.index.cursor_begin(cur)
                                    : s.index.lower_bound(prefix, cur);
            }
            size_t added = 0;
            while (ok) {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw)) break;
                if (!k.starts_with(prefix)) break;
                const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
                if (b && !b->is_tombstone_ && b->buf_.size() > 0 &&
                    !b->is_expired(now_us) && !KeyBuilder::is_meta(k)) {
                    bool allowed = true;
                    if (check_acl) {
                        auto perm = credentials_->check_permission(principal_id, k);
                        allowed = (perm & Permission::READ) || (perm & Permission::ADMIN);
                    }
                    if (allowed) {
                        if (b->compressed_) {
                            std::vector<uint8_t> dec(b->original_size_);
                            if (zstd_manager_->decompress_into(b->buf_.data(), b->buf_.size(),
                                                               dec.data(), dec.size())) {
                                out.emplace_back(std::string(k), morphe::Buffer(std::move(dec)));
                                if (++added >= limit) break;
                            }
                        } else {
                            out.emplace_back(std::string(k), b->buf_);
                            if (++added >= limit) break;
                        }
                    }
                }
                ok = s.index.cursor_next(cur);
            }
        };

        std::vector<std::pair<std::string, morphe::Buffer>> out;
        out.reserve(std::min<size_t>(limit, 256));
        if (has_complete_routing_tag(prefix)) {
            scan_shard(get_routing_shard(prefix), out);
            return out;
        }
        for (size_t i = 0; i < SHARDS; ++i) scan_shard(i, out);
        std::sort(out.begin(), out.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        if (out.size() > limit) out.resize(limit);
        return out;
    }

    [[nodiscard]] std::vector<std::string>
    get_prefix_keys_all_shards(const std::string& prefix,
                               const std::string& start_key,
                               size_t limit = 100000,
                               uint32_t principal_id = ADMIN_UID) {
        if (limit == 0) return {};
        const int64_t now_us = now_epoch_us();
        const bool check_acl = (principal_id != INTERNAL_UID && principal_id != ADMIN_UID);

        auto scan_shard = [&](size_t shard_idx, std::vector<std::string>& out) {
            auto& s = *shards_[shard_idx];
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            MorphekvBTreeCursor cur{};
            bool ok = false;
            if (!start_key.empty() && start_key >= prefix) {
                ok = s.index.lower_bound(start_key, cur);
                if (ok) {
                    std::string_view k;
                    uint64_t r = 0;
                    if (s.index.cursor_read(cur, k, r) && k == start_key) {
                        ok = s.index.cursor_next(cur);
                    }
                }
            } else {
                ok = prefix.empty() ? s.index.cursor_begin(cur)
                                    : s.index.lower_bound(prefix, cur);
            }
            size_t added = 0;
            while (ok) {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw)) break;
                if (!k.starts_with(prefix)) break;
                const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
                if (b && !b->is_tombstone_ && b->buf_.size() > 0 &&
                    !b->is_expired(now_us) && !KeyBuilder::is_meta(k)) {
                    bool allowed = true;
                    if (check_acl) {
                        auto perm = credentials_->check_permission(principal_id, k);
                        allowed = (perm & Permission::READ) || (perm & Permission::ADMIN);
                    }
                    if (allowed) {
                        out.emplace_back(k);
                        if (++added >= limit) break;
                    }
                }
                ok = s.index.cursor_next(cur);
            }
        };

        std::vector<std::string> out;
        out.reserve(std::min<size_t>(limit, 256));
        if (has_complete_routing_tag(prefix)) {
            scan_shard(get_routing_shard(prefix), out);
            return out;
        }
        for (size_t i = 0; i < SHARDS; ++i) scan_shard(i, out);
        std::sort(out.begin(), out.end());
        if (out.size() > limit) out.resize(limit);
        return out;
    }

    [[nodiscard]] std::vector<std::string>
    get_prefix_keys_all_shards(const std::string& prefix,
                               size_t limit = 100000,
                               uint32_t principal_id = ADMIN_UID) {
        return get_prefix_keys_all_shards(prefix, "", limit, principal_id);
    }

    [[nodiscard]] std::vector<std::pair<std::string, std::string>>
    get_prefix_chunk(const std::string& prefix,
                     size_t shard_idx,
                     const std::string& start_key,
                     size_t limit = 5000,
                     uint32_t principal_id = ADMIN_UID) {
        if (limit == 0 || shard_idx >= SHARDS) return {};
        const int64_t now_us = now_epoch_us();
        const bool check_acl = (principal_id != INTERNAL_UID && principal_id != ADMIN_UID);
        std::vector<std::pair<std::string, std::string>> out;
        out.reserve(std::min<size_t>(limit, 256));

        auto& s = *shards_[shard_idx];
        std::shared_lock<std::shared_mutex> lock(s.read_mu);
        MorphekvBTreeCursor cur{};
        bool ok = false;
        if (!start_key.empty() && start_key >= prefix) {
            ok = s.index.lower_bound(start_key, cur);
        } else {
            ok = prefix.empty() ? s.index.cursor_begin(cur)
                                : s.index.lower_bound(prefix, cur);
        }
        while (ok && out.size() < limit) {
            std::string_view k;
            uint64_t raw = 0;
            if (!s.index.cursor_read(cur, k, raw)) break;
            if (!k.starts_with(prefix)) break;
            const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
            if (b && !b->is_tombstone_ && b->buf_.size() > 0 &&
                !b->is_expired(now_us) && !KeyBuilder::is_meta(k)) {
                bool allowed = true;
                if (check_acl) {
                    auto perm = credentials_->check_permission(principal_id, k);
                    allowed = (perm & Permission::READ) || (perm & Permission::ADMIN);
                }
                if (allowed) {
                    if (b->compressed_) {
                        std::string dec(b->original_size_, '\0');
                        if (zstd_manager_->decompress_into(b->buf_.data(), b->buf_.size(),
                                                           dec.data(), dec.size())) {
                            out.emplace_back(std::string(k), std::move(dec));
                        }
                    } else {
                        out.emplace_back(
                            std::string(k),
                            std::string(reinterpret_cast<const char*>(b->buf_.data()), b->buf_.size()));
                    }
                }
            }
            ok = s.index.cursor_next(cur);
        }
        return out;
    }

    [[nodiscard]] std::vector<std::string>
    get_prefix_keys(const std::string& prefix,
                    size_t shard_idx,
                    const std::string& start_key,
                    size_t limit = 100000,
                    uint32_t principal_id = ADMIN_UID) {
        if (limit == 0 || shard_idx >= SHARDS) return {};
        const int64_t now_us = now_epoch_us();
        const bool check_acl = (principal_id != INTERNAL_UID && principal_id != ADMIN_UID);
        std::vector<std::string> out;
        out.reserve(std::min<size_t>(limit, 256));

        auto& s = *shards_[shard_idx];
        std::shared_lock<std::shared_mutex> lock(s.read_mu);
        MorphekvBTreeCursor cur{};
        bool ok = false;
        if (!start_key.empty() && start_key >= prefix) {
            ok = s.index.lower_bound(start_key, cur);
        } else {
            ok = prefix.empty() ? s.index.cursor_begin(cur)
                                : s.index.lower_bound(prefix, cur);
        }
        while (ok && out.size() < limit) {
            std::string_view k;
            uint64_t raw = 0;
            if (!s.index.cursor_read(cur, k, raw)) break;
            if (!k.starts_with(prefix)) break;
            const Blob* b = raw ? Blob::from_raw(raw) : nullptr;
            if (b && !b->is_tombstone_ && b->buf_.size() > 0 &&
                !b->is_expired(now_us) && !KeyBuilder::is_meta(k)) {
                bool allowed = true;
                if (check_acl) {
                    auto perm = credentials_->check_permission(principal_id, k);
                    allowed = (perm & Permission::READ) || (perm & Permission::ADMIN);
                }
                if (allowed) {
                    out.emplace_back(k);
                }
            }
            ok = s.index.cursor_next(cur);
        }
        return out;
    }

    void apply_batch_mutations(const std::vector<BatchOp>& wal_batch,
                               std::map<size_t, ShardMutation> shard_works) {
        if (wal_batch.empty() && shard_works.empty()) return;
        std::vector<uint64_t> old_handles;
        {
            std::vector<std::unique_lock<std::mutex>> wlocks;
            std::vector<std::unique_lock<std::shared_mutex>> slocks;
            for (const auto& [sidx, _] : shard_works) {
                if (sidx < SHARDS) wlocks.emplace_back(shards_[sidx]->write_mu);
            }
            for (const auto& [sidx, _] : shard_works) {
                if (sidx < SHARDS) slocks.emplace_back(shards_[sidx]->read_mu);
            }
            for (const auto& [sidx, _] : shard_works) {
                if (sidx < SHARDS) flush_shard_wal_locked(*shards_[sidx]);
            }

            size_t total_ops = 0;
            for (const auto& [sidx, work] : shard_works) {
                if (sidx >= SHARDS) continue;
                for (const auto& [k, _v] : work.puts) validate_wal_key_size(k, KeyBuilder::is_meta(k));
                for (const auto& k : work.dels) validate_wal_key_size(k, KeyBuilder::is_meta(k));
                total_ops += work.puts.size() + work.dels.size();
            }

            std::vector<Timestamp> assigned_ts;
            assigned_ts.reserve(total_ops);
            std::vector<BatchOp> combined_wal_batch;
            combined_wal_batch.reserve(wal_batch.size() + total_ops);
            combined_wal_batch.insert(combined_wal_batch.end(), wal_batch.begin(), wal_batch.end());
            std::vector<std::string> owned_meta_bufs;
            owned_meta_bufs.reserve(total_ops * 2);

            for (const auto& [sidx, work] : shard_works) {
                if (sidx >= SHARDS) continue;
                for (const auto& [k, _v] : work.puts) {
                    const Timestamp ts = next_timestamp();
                    assigned_ts.push_back(ts);
                    if (!KeyBuilder::is_meta(k)) {
                        auto& mbuf = format_meta_tl(ts, false, 0);
                        owned_meta_bufs.emplace_back(KeyBuilder::meta_key(k));
                        std::string_view mkey_sv = owned_meta_bufs.back();
                        owned_meta_bufs.emplace_back(
                            reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
                        std::string_view mval_sv = owned_meta_bufs.back();
                        combined_wal_batch.push_back({WalOp::PUT, mkey_sv, mval_sv});
                    }
                }
                for (const auto& k : work.dels) {
                    const Timestamp ts = next_timestamp();
                    assigned_ts.push_back(ts);
                    if (!KeyBuilder::is_meta(k)) {
                        auto& mbuf = format_meta_tl(ts, true, 0);
                        owned_meta_bufs.emplace_back(KeyBuilder::meta_key(k));
                        std::string_view mkey_sv = owned_meta_bufs.back();
                        owned_meta_bufs.emplace_back(
                            reinterpret_cast<const char*>(mbuf.data()), mbuf.size());
                        std::string_view mval_sv = owned_meta_bufs.back();
                        combined_wal_batch.push_back({WalOp::PUT, mkey_sv, mval_sv});
                    }
                }
            }

            if (wal_ && !combined_wal_batch.empty()) {
                wal_->append_batch(combined_wal_batch);
                trace_wal_dirty_.store(true, std::memory_order_relaxed);
            }

            size_t ts_idx = 0;
            for (auto& [sidx, work] : shard_works) {
                if (sidx >= SHARDS) continue;
                auto& s = *shards_[sidx];
                for (const auto& [k, v] : work.puts) {
                    const bool is_meta = KeyBuilder::is_meta(k);
                    auto* nb = new Blob(v, zstd_manager_.get(), !is_meta);
                    nb->hlc_ = assigned_ts[ts_idx++];
                    nb->has_hlc_ = true;
                    nb->is_tombstone_ = false;
                    uint64_t prev = upsert_blob_locked(s, k, BlobPtr(nb));
                    if (prev) old_handles.push_back(prev);
                }
                for (const auto& k : work.dels) {
                    auto [_, prev] = apply_del_locked(s, k, assigned_ts[ts_idx++], true);
                    if (prev) old_handles.push_back(prev);
                }
            }
        }
        for (uint64_t h : old_handles) Blob::release_raw(h);
    }

    size_t sweep_expired_keys(size_t max_per_shard = 256) {
        const int64_t now_us = now_epoch_us();
        std::vector<std::string> candidates;
        for (size_t i = 0; i < SHARDS; ++i) {
            auto& s = *shards_[i];
            std::shared_lock<std::shared_mutex> lock(s.read_mu);
            MorphekvBTreeCursor cur{};
            if (!s.index.cursor_begin(cur)) continue;
            size_t count = 0;
            do {
                std::string_view k;
                uint64_t raw = 0;
                if (!s.index.cursor_read(cur, k, raw) || raw == 0) continue;
                const Blob* b = Blob::from_raw(raw);
                if (!b->is_tombstone_ && b->buf_.size() > 0 &&
                    !KeyBuilder::is_meta(k) && b->is_expired(now_us)) {
                    candidates.emplace_back(k);
                    if (++count >= max_per_shard) break;
                }
            } while (s.index.cursor_next(cur));
        }

        size_t swept = 0;
        for (const auto& key : candidates) {
            auto& ks = *shards_[get_routing_shard(key)];
            uint64_t old_to_release = 0;
            {
                std::lock_guard<std::mutex> wlk(ks.write_mu);
                std::unique_lock<std::shared_mutex> slk(ks.read_mu);
                uint64_t cur_raw = 0;
                if (!ks.index.find(key, cur_raw) || cur_raw == 0) continue;
                const Blob* cur = Blob::from_raw(cur_raw);
                if (cur->is_tombstone_ || cur->buf_.size() == 0 || !cur->is_expired(now_us)) {
                    continue;
                }
                auto now = next_timestamp();
                append_wal_shard_locked(ks, WalOp::DELETE_, key, "");
                append_meta_wal_shard_locked(ks, key, now, true, 0);
                auto r = apply_del_locked(ks, key, now, true);
                old_to_release = r.second;
                ++swept;
            }
            if (old_to_release) Blob::release_raw(old_to_release);
        }
        return swept;
    }
};

} // namespace morphekv
