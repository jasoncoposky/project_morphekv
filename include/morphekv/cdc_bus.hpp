#pragma once

#include "morphekv/morphekv.hpp"

#include <morphe/morphe.hpp>
#include <zmq.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace morphekv {

enum class CdcOp : uint8_t {
    PUT       = 1,
    PATCH_I64 = 2,
    PATCH_STR = 3,
    DEL       = 4,
};

struct CdcEvent {
    CdcOp op{CdcOp::PUT};
    uint64_t seq{0};
    Timestamp hlc{0, 0, 0};
    std::string key;
    std::string field;
    int64_t val_i64{0};
    std::string payload;
};

// ============================================================================
// Wave 4.2: Lock-Free Backpressure ZeroMQ PUB CDC Bus (morphekv_cdc.telos)
// ============================================================================
class CdcBus {
public:
    using LocalListener = std::function<void(std::string_view topic, const CdcEvent& ev)>;

    explicit CdcBus(size_t max_queue_size = 65536, int sndhwm = 10000)
        : sndhwm_(sndhwm) {
        morphekv_cdc_counters_init(&counters_, static_cast<uint64_t>(max_queue_size));
    }

    ~CdcBus() { stop(); }

    CdcBus(const CdcBus&) = delete;
    CdcBus& operator=(const CdcBus&) = delete;

    static constexpr std::string_view op_name(CdcOp op) noexcept {
        switch (op) {
            case CdcOp::PUT:       return "put";
            case CdcOp::PATCH_I64: return "patch_i64";
            case CdcOp::PATCH_STR: return "patch_str";
            case CdcOp::DEL:       return "del";
        }
        return "put";
    }

    static std::string format_topic(const CdcEvent& ev) {
        const int64_t need = morphekv_cdc_topic_len(
            static_cast<uint32_t>(ev.op), static_cast<int64_t>(ev.key.size()));
        std::string topic(static_cast<size_t>(need > 0 ? need : 0), '\0');
        const int64_t wrote = morphekv_cdc_format_topic(
            static_cast<uint32_t>(ev.op),
            as_slice(ev.key),
            as_mut_slice(topic.data(), topic.size()));
        if (wrote > 0) topic.resize(static_cast<size_t>(wrote));
        return topic;
    }

    static void encode_envelope(const CdcEvent& ev, std::string_view topic, morphe::Buffer& out) {
        using namespace morphe::literals;
        out.init_object();
        out.set_i64(0, "v"_hk, 1);
        out.set_i64(0, "seq"_hk, static_cast<int64_t>(ev.seq));
        out.set_str(0, "op"_hk, op_name(ev.op));
        out.set_str(0, "topic"_hk, topic);
        out.set_str(0, "key"_hk, ev.key);
        out.set_i64(0, "hlc_wall"_hk, ev.hlc.wall_time);
        out.set_i64(0, "hlc_logical"_hk, static_cast<int64_t>(ev.hlc.logical));
        out.set_i64(0, "hlc_node"_hk, static_cast<int64_t>(ev.hlc.node_id));

        if (ev.op == CdcOp::PUT && !ev.payload.empty()) {
            out.set_bytes(0, "payload"_hk,
                          std::span<const std::byte>(
                              reinterpret_cast<const std::byte*>(ev.payload.data()),
                              ev.payload.size()));
        } else if (ev.op == CdcOp::PATCH_I64) {
            out.set_str(0, "field"_hk, ev.field);
            out.set_i64(0, "val_i64"_hk, ev.val_i64);
        } else if (ev.op == CdcOp::PATCH_STR) {
            out.set_str(0, "field"_hk, ev.field);
            out.set_str(0, "val_str"_hk, ev.payload);
        }
    }

    bool start(const std::string& endpoint) {
        if (is_running()) return true;
        stop_requested_.store(false, std::memory_order_release);

        std::promise<std::pair<bool, std::string>> ready_p;
        auto ready_f = ready_p.get_future();

        pub_thread_ = std::thread([this, endpoint, p = std::move(ready_p)]() mutable {
            publisher_loop(endpoint, [&p](bool ok, std::string resolved) {
                p.set_value({ok, std::move(resolved)});
            });
        });

        auto [ok, resolved] = ready_f.get();
        if (!ok) {
            if (pub_thread_.joinable()) pub_thread_.join();
            return false;
        }
        {
            std::lock_guard<std::mutex> lk(endpoint_mu_);
            bound_endpoint_ = std::move(resolved);
        }
        return true;
    }

    void stop() {
        if (!pub_thread_.joinable()) {
            morphekv_cdc_set_running(&counters_, false);
            return;
        }
        stop_requested_.store(true, std::memory_order_release);
        q_cv_.notify_all();
        pub_thread_.join();
        morphekv_cdc_set_running(&counters_, false);
    }

    void publish(CdcEvent ev) {
        if (!morphekv_cdc_should_emit(as_slice(ev.key))) return;
        const uint64_t seq = morphekv_cdc_try_reserve(&counters_);
        if (seq == 0) return;
        ev.seq = seq;
        {
            std::lock_guard<std::mutex> lk(q_mu_);
            queue_.push_back(std::move(ev));
        }
        q_cv_.notify_one();
    }

    void add_local_listener(LocalListener listener) {
        std::lock_guard<std::mutex> lk(listeners_mu_);
        listeners_.push_back(std::move(listener));
    }

    [[nodiscard]] bool is_running() const noexcept {
        return __atomic_load_n(&counters_.running, __ATOMIC_ACQUIRE) != 0;
    }

    [[nodiscard]] std::string bound_endpoint() const {
        std::lock_guard<std::mutex> lk(endpoint_mu_);
        return bound_endpoint_;
    }

    [[nodiscard]] uint64_t published_count() const noexcept {
        return __atomic_load_n(&counters_.published, __ATOMIC_RELAXED);
    }

    [[nodiscard]] uint64_t dropped_count() const noexcept {
        return __atomic_load_n(&counters_.dropped, __ATOMIC_RELAXED);
    }

    [[nodiscard]] uint64_t last_seq() const noexcept {
        return __atomic_load_n(&counters_.seq, __ATOMIC_RELAXED);
    }

private:
    void emit_one(zmq::socket_t& sock, const CdcEvent& ev, morphe::Buffer& scratch) {
        const std::string topic = format_topic(ev);
        {
            std::lock_guard<std::mutex> lk(listeners_mu_);
            for (const auto& fn : listeners_) {
                if (fn) fn(topic, ev);
            }
        }
        encode_envelope(ev, topic, scratch);
        bool sent = false;
        try {
            zmq::message_t topic_msg(topic.data(), topic.size());
            zmq::message_t body_msg(scratch.data(), scratch.size());
            auto r1 = sock.send(topic_msg, zmq::send_flags::sndmore | zmq::send_flags::dontwait);
            if (r1.has_value()) {
                auto r2 = sock.send(body_msg, zmq::send_flags::dontwait);
                sent = r2.has_value();
            }
        } catch (...) {
            sent = false;
        }
        morphekv_cdc_mark_done(&counters_, sent);
    }

    void publisher_loop(const std::string& endpoint,
                        std::function<void(bool, std::string)> on_bound) {
        zmq::context_t ctx(1);
        bool connect_mode = false;
        std::string target = endpoint;
        if (target.starts_with("connect:")) {
            connect_mode = true;
            target.erase(0, 8);
        } else if (target.starts_with(">")) {
            connect_mode = true;
            target.erase(0, 1);
        }

        zmq::socket_t pub(ctx, connect_mode ? zmq::socket_type::xpub : zmq::socket_type::pub);
        try {
            pub.set(zmq::sockopt::sndhwm, sndhwm_);
            pub.set(zmq::sockopt::linger, connect_mode ? 250 : 0);
            if (connect_mode) {
                pub.connect(target);
                zmq::pollitem_t item{pub.handle(), 0, ZMQ_POLLIN, 0};
                if (zmq::poll(&item, 1, std::chrono::milliseconds(200)) > 0 &&
                    (item.revents & ZMQ_POLLIN)) {
                    zmq::message_t sub_frame;
                    (void)pub.recv(sub_frame, zmq::recv_flags::dontwait);
                }
                morphekv_cdc_set_running(&counters_, true);
                on_bound(true, target);
            } else {
                pub.bind(target);
                std::string resolved = pub.get(zmq::sockopt::last_endpoint);
                morphekv_cdc_set_running(&counters_, true);
                on_bound(true, std::move(resolved));
            }
        } catch (const std::exception& e) {
            std::cerr << "[MorpheKV CdcBus] Failed to " << (connect_mode ? "connect" : "bind")
                      << " '" << endpoint << "': " << e.what() << "\n";
            on_bound(false, {});
            return;
        }

        morphe::Buffer scratch(4096);
        std::deque<CdcEvent> local_batch;
        while (!stop_requested_.load(std::memory_order_acquire)) {
            {
                std::unique_lock<std::mutex> lk(q_mu_);
                q_cv_.wait_for(lk, std::chrono::milliseconds(20), [&]() {
                    return stop_requested_.load(std::memory_order_acquire) || !queue_.empty();
                });
                local_batch.swap(queue_);
            }
            for (auto& ev : local_batch) {
                emit_one(pub, ev, scratch);
            }
            local_batch.clear();
        }

        // Final drain on shutdown
        {
            std::lock_guard<std::mutex> lk(q_mu_);
            local_batch.swap(queue_);
        }
        for (auto& ev : local_batch) {
            emit_one(pub, ev, scratch);
        }
    }

    int sndhwm_{10000};
    MorphekvCdcCounters counters_{};
    std::atomic<bool> stop_requested_{false};

    mutable std::mutex endpoint_mu_;
    std::string bound_endpoint_;

    mutable std::mutex listeners_mu_;
    std::vector<LocalListener> listeners_;

    std::mutex q_mu_;
    std::condition_variable q_cv_;
    std::deque<CdcEvent> queue_;
    std::thread pub_thread_;
};

} // namespace morphekv
