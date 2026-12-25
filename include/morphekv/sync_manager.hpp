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

        int64_t pos = 13;
        for (uint32_t i = 0; i < hdr.count; ++i) {
            const auto ent = morphekv_sync_decode_bucket_entry(s, pos);
            if (!ent.valid) break;
            pos = ent.next_pos;

            std::string_view key(
                reinterpret_cast<const char*>(s.data + ent.key_off),
                static_cast<size_t>(ent.key_len));
            auto local_blob = engine_.get_view(key);
            const uint64_t my_h = local_blob ? local_blob->merkle_hash() : 0;
            if (my_h != ent.val_hash || (local_blob == nullptr && ent.val_hash == 0)) {
                send_get_val(hdr.sender_id, key);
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

    void on_get_val(telos_slice_u8 s) {
        if (s.len <= 5) return;
        const auto hdr = morphekv_sync_parse_header(s);
        if (!hdr.valid) return;

        std::string key(reinterpret_cast<const char*>(s.data + 5), static_cast<size_t>(s.len - 5));
        auto meta = engine_.get(key + ":meta");
        if (meta.size() == 0) return;
        auto val = engine_.get(key);

        std::vector<uint8_t> pay(9 + key.size() + meta.size() + val.size());
        const int64_t n = morphekv_sync_encode_put_val(
            node_id_,
            as_slice(key),
            as_slice(meta.data(), meta.size()),
            as_slice(val.data(), val.size()),
            as_mut_slice(pay.data(), pay.size()));
        if (n > 0) {
            pay.resize(static_cast<size_t>(n));
            mesh_.send(hdr.sender_id, Lane::Heavy, morphe::Buffer(std::move(pay)));
        }
    }

    void on_put_val(telos_slice_u8 s) {
        const auto pv = morphekv_sync_decode_put_val(s);
        if (!pv.valid) return;

        Mutation m;
        m.key.assign(reinterpret_cast<const char*>(s.data + pv.key_off),
                     static_cast<size_t>(pv.key_len));
        if (pv.val_len > 0) {
            m.value.assign(s.data + pv.val_off, s.data + pv.val_off + pv.val_len);
        }

        if (pv.meta_len >= static_cast<int64_t>(morphe::config::node_size)) {
            using namespace morphe::literals;
            morphe::BufferView mbuf(s.data + pv.meta_off, static_cast<size_t>(pv.meta_len));
            if (auto wi = mbuf.try_get_i64(0, "ts"_hk)) {
                m.timestamp.wall_time = *wi;
            } else if (auto wf = mbuf.try_get_f64(0, "ts"_hk)) {
                m.timestamp.wall_time = static_cast<int64_t>(*wf);
            }
            if (auto li = mbuf.try_get_i64(0, "l"_hk)) {
                m.timestamp.logical = static_cast<uint32_t>(*li);
            }
            if (auto ni = mbuf.try_get_i64(0, "n"_hk)) {
                m.timestamp.node_id = static_cast<uint32_t>(*ni);
            }
            if (auto tb = mbuf.try_get_bool(0, "tombstone"_hk)) {
                m.is_delete = *tb;
            }
        }
        engine_.apply_mutation(m);
    }
};

} // namespace morphekv
