#pragma once

#include "morphekv/store.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <vector>

namespace morphekv {

using NodeID = uint32_t;

enum class Lane : uint8_t {
    Control  = 0,
    Express  = 1,
    Standard = 2,
    Heavy    = 3,
};

class IMesh {
public:
    virtual ~IMesh() = default;
    virtual void send(NodeID target, Lane lane, morphe::Buffer payload) = 0;
    virtual std::vector<NodeID> get_active_peers() = 0;
};

// ============================================================================
// Wave 3.2: Anti-Entropy Merkle SyncManager (backed by Z3-verified morphekv_sync)
// ============================================================================
class SyncManager {
    IMesh& mesh_;
    Engine& engine_;
    std::atomic<bool> running_{false};
    std::thread bg_thread_;
    NodeID node_id_{1};

    enum MsgType : uint32_t {
        SYNC_INIT       = 0x01,
        SYNC_REQ_NODE   = 0x02,
        SYNC_REP_NODE   = 0x03,
        SYNC_REQ_BUCKET = 0x04,
        SYNC_REP_BUCKET = 0x05,
        SYNC_GET_VAL    = 0x06,
        SYNC_PUT_VAL    = 0x07,
    };

public:
    SyncManager(IMesh& mesh, Engine& engine, NodeID node_id) noexcept
        : mesh_(mesh), engine_(engine), node_id_(node_id) {}

    ~SyncManager() { stop(); }

    void start(std::chrono::milliseconds interval = std::chrono::milliseconds(2000)) {
        if (running_.exchange(true, std::memory_order_acq_rel)) return;
        bg_thread_ = std::thread([this, interval]() {
            while (running_.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(interval);
                if (!running_.load(std::memory_order_acquire)) break;
                trigger_gossip();
            }
        });
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (bg_thread_.joinable()) bg_thread_.join();
    }

    void trigger_gossip() {
        auto peers = mesh_.get_active_peers();
        if (peers.empty()) return;
        thread_local std::mt19937 rng(std::random_device{}());
        std::uniform_int_distribution<size_t> dist(0, peers.size() - 1);
        send_sync_init(peers[dist(rng)]);
    }

    void send_sync_init(NodeID target) {
        const uint64_t root = engine_.get_merkle_root_hash();
        std::vector<uint8_t> pay(13);
        const int64_t n = morphekv_sync_encode_init(
            node_id_, root, as_mut_slice(pay.data(), pay.size()));
        if (n == 13) {
            mesh_.send(target, Lane::Control, morphe::Buffer(std::move(pay)));
        }
    }

    void handle_message(NodeID /*transport_from*/, const morphe::Buffer& payload_buf) {
        const telos_slice_u8 s = as_slice(payload_buf.data(), payload_buf.size());
        const auto hdr = morphekv_sync_parse_header(s);
        if (!hdr.valid) return;

        switch (hdr.msg_type) {
            case SYNC_INIT:       on_sync_init(s); break;
            case SYNC_REQ_NODE:   on_req_node(s); break;
            case SYNC_REP_NODE:   on_rep_node(s); break;
            case SYNC_REQ_BUCKET: on_req_bucket(s); break;
            case SYNC_REP_BUCKET: on_rep_bucket(s); break;
            case SYNC_GET_VAL:    on_get_val(s); break;
            case SYNC_PUT_VAL:    on_put_val(s); break;
            default: break;
        }
    }

private:
    void on_sync_init(telos_slice_u8 s) {
        const auto msg = morphekv_sync_decode_init(s);
        if (!msg.valid) return;
        if (engine_.get_merkle_root_hash() == msg.root_hash) return;
        send_req_node(msg.sender_id, 1, 0);
    }

    void send_req_node(NodeID to, uint32_t level, uint32_t parent_idx) {
        std::vector<uint8_t> pay(10);
        const int64_t n = morphekv_sync_encode_req_node(
            node_id_, level, parent_idx, as_mut_slice(pay.data(), pay.size()));
        if (n == 10) {
            mesh_.send(to, Lane::Control, morphe::Buffer(std::move(pay)));
        }
    }

    void on_req_node(telos_slice_u8 s) {
        const auto req = morphekv_sync_decode_req_node(s);
        if (!req.valid) return;
        // Refresh lazy Merkle tree before exporting node hashes
        (void)engine_.get_merkle_root_hash();
        std::vector<uint8_t> rep(141);
        const int64_t n = morphekv_sync_encode_rep_node(
            node_id_, req.level, req.parent_idx,
            engine_.merkle().raw_handle(),
            as_mut_slice(rep.data(), rep.size()));
        if (n == 141) {
            mesh_.send(req.sender_id, Lane::Control, morphe::Buffer(std::move(rep)));
        }
    }

    void on_rep_node(telos_slice_u8 s) {
        (void)engine_.get_merkle_root_hash();
        const auto diff = morphekv_sync_diff_rep_node(s, engine_.merkle().raw_handle());
        if (!diff.valid || diff.mismatch_mask == 0) return;

        for (uint32_t i = 0; i < 16; ++i) {
            if ((diff.mismatch_mask & (1u << i)) == 0) continue;
            const uint32_t child_idx = diff.parent_idx * 16u + i;
            if (diff.level == 4) {
                send_req_bucket(diff.sender_id, child_idx);
            } else {
                send_req_node(diff.sender_id, diff.level + 1u, child_idx);
            }
        }
    }

    void send_req_bucket(NodeID to, uint32_t bucket_idx) {
        std::vector<uint8_t> pay(9);
        const int64_t n = morphekv_sync_encode_req_bucket(
            node_id_, bucket_idx, as_mut_slice(pay.data(), pay.size()));
        if (n == 9) {
            mesh_.send(to, Lane::Control, morphe::Buffer(std::move(pay)));
        }
    }

    void on_req_bucket(telos_slice_u8 s) {
        const auto req = morphekv_sync_decode_req_bucket(s);
        if (!req.valid) return;
        auto keys = engine_.get_bucket_keys(static_cast<int>(req.bucket_idx));

        size_t total_bytes = 13;
        for (const auto& [k, _] : keys) total_bytes += 10 + k.size();

        std::vector<uint8_t> pay(total_bytes);
        int64_t pos = morphekv_sync_encode_rep_bucket_header(
            node_id_, req.bucket_idx, static_cast<uint32_t>(keys.size()),
            as_mut_slice(pay.data(), pay.size()));
        if (pos != 13) return;

        for (const auto& [k, h] : keys) {
            const int64_t wrote = morphekv_sync_encode_bucket_entry(
                as_slice(k), h,
                as_mut_slice(pay.data() + pos, pay.size() - static_cast<size_t>(pos)));
            if (wrote < 0) return;
            pos += wrote;
        }
        pay.resize(static_cast<size_t>(pos));
        mesh_.send(req.sender_id, Lane::Heavy, morphe::Buffer(std::move(pay)));
    }

    void on_rep_bucket(telos_slice_u8 s) {
        const auto hdr = morphekv_sync_decode_rep_bucket_header(s);
        if (!hdr.valid) return;

        std::unordered_set<std::string> remote_keys;
        const size_t max_possible = (s.len > 13) ? static_cast<size_t>((s.len - 13) / 10) : 0;
        remote_keys.reserve(std::min<size_t>(hdr.count, max_possible));

        int64_t pos = 13;
        for (uint32_t i = 0; i < hdr.count; ++i) {
            const auto ent = morphekv_sync_decode_bucket_entry(s, pos);
            if (!ent.valid) break;
            pos = ent.next_pos;

            std::string_view key(
                reinterpret_cast<const char*>(s.data + ent.key_off),
                static_cast<size_t>(ent.key_len));
            remote_keys.emplace(key);
            auto local_blob = engine_.get_view(key);
            const uint64_t my_h = local_blob ? local_blob->merkle_hash() : 0;
            if (my_h != ent.val_hash || (local_blob == nullptr && ent.val_hash == 0)) {
                send_get_val(hdr.sender_id, key);
            }
        }

        // Bidirectional anti-entropy: push any local live key in this bucket missing on the peer
        if (hdr.sender_id != node_id_) {
            auto local_keys = engine_.get_bucket_keys(static_cast<int>(hdr.bucket_idx));
            for (const auto& [lk, lh] : local_keys) {
                if (lh != 0 && remote_keys.find(lk) == remote_keys.end()) {
                    send_put_val(hdr.sender_id, lk);
                }
            }
        }
    }

    void send_get_val(NodeID to, std::string_view key) {
        std::vector<uint8_t> pay(5 + key.size());
        const int64_t n = morphekv_sync_encode_get_val(
            node_id_, as_slice(key), as_mut_slice(pay.data(), pay.size()));
        if (n > 0) {
            pay.resize(static_cast<size_t>(n));
            mesh_.send(to, Lane::Heavy, morphe::Buffer(std::move(pay)));
        }
    }

    void send_put_val(NodeID target, std::string_view key_sv) {
        if (key_sv.empty() || KeyBuilder::is_meta(key_sv)) return;

        // Single atomic immutable snapshot prevents TOCTOU and TTL-expired empty-payload corruption.
        auto bview = engine_.get_view(key_sv);
        if (!bview || !bview->has_hlc_) return;
        if (!bview->is_tombstone_ && bview->buf_.size() == 0) return;

        // WAL durability-before-replicate: ensure the key's shard WAL is flushed before leaving node.
        engine_.flush_key_shard(key_sv);

        auto meta = engine_.encode_meta_for_blob(*bview);
        if (meta.size() < morphe::config::node_size) return;
        auto val_opt = engine_.materialize_blob_value(*bview);
        if (!val_opt) return;
        const morphe::Buffer& val = *val_opt;

        std::vector<uint8_t> pay(9 + key_sv.size() + meta.size() + val.size());
        const int64_t n = morphekv_sync_encode_put_val(
            node_id_,
            as_slice(key_sv),
            as_slice(meta.data(), meta.size()),
            as_slice(val.data(), val.size()),
            as_mut_slice(pay.data(), pay.size()));
        if (n > 0) {
            pay.resize(static_cast<size_t>(n));
#ifdef MORPHEKV_HAS_TRACE_SINK
            if (Engine::specular_is_trace_active()) [[unlikely]] {
                try {
                    const int vtag = bview->is_tombstone_ ? 0 : engine_.specular_val_tag_for_blob(bview.get());
                    std::string actor = "node" + std::to_string(node_id_);
                    std::string json;
                    json.reserve(160);
                    json += "{\"src\":";
                    json += std::to_string(node_id_);
                    json += ",\"dst\":";
                    json += std::to_string(target);
                    json += ",\"val\":";
                    json += std::to_string(vtag);
                    json += ",\"tomb\":";
                    json += bview->is_tombstone_ ? "true" : "false";
                    json += ",\"msgWall\":";
                    json += std::to_string(Engine::specular_relative_wall(bview->hlc_.wall_time));
                    json += ",\"msgLog\":";
                    json += std::to_string(bview->hlc_.logical);
                    json += ",\"msgNode\":";
                    json += std::to_string(bview->hlc_.node_id);
                    json += "}";
                    dendron::trace::TraceSink::instance().emit("MorphekvSyncWal", actor, "SendSync", json);
                } catch (...) {
                }
            }
#endif
            mesh_.send(target, Lane::Heavy, morphe::Buffer(std::move(pay)));
        }
    }

    void on_get_val(telos_slice_u8 s) {
        if (s.len <= 5) return;
        const auto hdr = morphekv_sync_parse_header(s);
        if (!hdr.valid) return;

        std::string_view key(reinterpret_cast<const char*>(s.data + 5), static_cast<size_t>(s.len - 5));
        send_put_val(hdr.sender_id, key);
    }

    void on_put_val(telos_slice_u8 s) {
        const auto pv = morphekv_sync_decode_put_val(s);
        if (!pv.valid) return;

        std::string_view key_sv(reinterpret_cast<const char*>(s.data + pv.key_off),
                                static_cast<size_t>(pv.key_len));
        if (key_sv.empty() || KeyBuilder::is_meta(key_sv)) {
            return;
        }

        // Bug S2-C fix: fail-closed when :meta header is missing or truncated
        if (pv.meta_len < static_cast<int64_t>(morphe::config::node_size)) {
            return;
        }

        using namespace morphe::literals;
        morphe::BufferView mbuf(s.data + pv.meta_off, static_cast<size_t>(pv.meta_len));
        Timestamp ts{0, 0, 0};
        bool has_ts = false;
        if (auto wi = mbuf.try_get_i64(0, "ts"_hk)) {
            ts.wall_time = *wi;
            has_ts = true;
        } else if (auto wf = mbuf.try_get_f64(0, "ts"_hk)) {
            ts.wall_time = static_cast<int64_t>(*wf);
            has_ts = true;
        }
        // Bug S2-C fix: fail-closed when HLC "ts" field is absent
        if (!has_ts) {
            return;
        }
        if (auto li = mbuf.try_get_i64(0, "l"_hk)) {
            ts.logical = static_cast<uint32_t>(*li);
        }
        if (auto ni = mbuf.try_get_i64(0, "n"_hk)) {
            ts.node_id = static_cast<uint32_t>(*ni);
        }
        bool is_delete = false;
        if (auto tb = mbuf.try_get_bool(0, "tombstone"_hk)) {
            is_delete = *tb;
        }

        Mutation m;
        m.timestamp = ts;
        m.is_delete = is_delete;
        m.key.assign(key_sv.data(), key_sv.size());
        if (pv.val_len > 0) {
            m.value.assign(s.data + pv.val_off, s.data + pv.val_off + pv.val_len);
        }

        const bool applied = engine_.apply_mutation(m, /*emit_trace=*/false);
        auto local_blob = engine_.get_view(m.key);

#ifdef MORPHEKV_HAS_TRACE_SINK
        if (Engine::specular_is_trace_active()) [[unlikely]] {
            try {
                int msg_vtag = 0;
                if (!m.is_delete && !m.value.empty()) {
                    if (m.value.size() >= morphe::config::node_size) {
                        morphe::BufferView vb(m.value.data(), m.value.size());
                        if (auto v = vb.try_get_i64(0, "v"_hk); v && (*v == 1 || *v == 2)) {
                            msg_vtag = static_cast<int>(*v);
                        }
                    }
                    if (msg_vtag == 0) {
                        msg_vtag = static_cast<int>((Blob::non_zero_hash(m.value.data(), m.value.size()) % 2u) + 1u);
                    }
                }
                const int post_vtag = local_blob ? engine_.specular_val_tag_for_blob(local_blob.get()) : 0;
                const bool post_tomb = local_blob ? local_blob->is_tombstone_ : false;
                const bool post_has_hlc = local_blob ? local_blob->has_hlc_ : false;
                const Timestamp post_hlc = local_blob ? local_blob->hlc_ : Timestamp{0, 0, 0};
                const Timestamp post_clk = engine_.get_clock().peek();
                const bool post_dirty = engine_.specular_is_wal_dirty();

                std::string actor = "node" + std::to_string(node_id_);
                std::string json;
                json.reserve(256);
                json += "{\"dst\":";
                json += std::to_string(node_id_);
                json += ",\"src\":";
                json += std::to_string(pv.sender_id);
                json += ",\"applied\":";
                json += applied ? "true" : "false";
                json += ",\"val\":";
                json += std::to_string(post_vtag);
                json += ",\"tomb\":";
                json += post_tomb ? "true" : "false";
                json += ",\"hasHlc\":";
                json += post_has_hlc ? "true" : "false";
                json += ",\"keyWall\":";
                json += std::to_string(post_has_hlc ? Engine::specular_relative_wall(post_hlc.wall_time) : 0);
                json += ",\"keyLog\":";
                json += std::to_string(post_has_hlc ? post_hlc.logical : 0u);
                json += ",\"keyNode\":";
                json += std::to_string(post_has_hlc ? post_hlc.node_id : 0u);
                json += ",\"msgVal\":";
                json += std::to_string(msg_vtag);
                json += ",\"msgTomb\":";
                json += m.is_delete ? "true" : "false";
                json += ",\"msgWall\":";
                json += std::to_string(Engine::specular_relative_wall(m.timestamp.wall_time));
                json += ",\"msgLog\":";
                json += std::to_string(m.timestamp.logical);
                json += ",\"msgNode\":";
                json += std::to_string(m.timestamp.node_id);
                json += ",\"clkWall\":";
                json += std::to_string(Engine::specular_relative_wall(post_clk.wall_time));
                json += ",\"clkLog\":";
                json += std::to_string(post_clk.logical);
                json += ",\"walDirty\":";
                json += post_dirty ? "true" : "false";
                json += "}";
                dendron::trace::TraceSink::instance().emit("MorphekvSyncWal", actor, "RecvSync", json);
            } catch (...) {
            }
        }
#endif

        // Bidirectional tombstone/LWW propagation: if a peer sent a strictly stale mutation,
        // push back our strictly newer local version (live or tombstone) so both converge in 1 round.
        if (!applied && pv.sender_id != node_id_ &&
            local_blob && local_blob->has_hlc_ && local_blob->hlc_ > m.timestamp) {
            send_put_val(pv.sender_id, m.key);
        }
    }
};

} // namespace morphekv
