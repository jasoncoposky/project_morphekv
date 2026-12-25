#pragma once

#include "morphekv/store.hpp"

#include <zmq.hpp>
#include <zmq_addon.hpp>

#include <atomic>
#include <charconv>
#include <cstdint>
#include <future>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace morphekv {

// ============================================================================
// Wave 4.4: ZMQ ROUTER Server (Z3-verified auth, principal & framing dispatch)
// Protocol: [Identity, Delimiter, EffectiveUID(4B LE), OpCode(1B), Args...]
// ============================================================================
class ZmqServer {
public:
    ZmqServer(Engine* engine, std::string address, uint16_t port)
        : engine_(engine), address_(std::move(address)), port_(port) {}

    ~ZmqServer() { stop(); }

    void set_secret(std::string secret) { server_secret_ = std::move(secret); }

    std::string bound_endpoint() const {
        std::lock_guard<std::mutex> lk(ep_mu_);
        return bound_endpoint_;
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (server_thread_.joinable()) {
            server_thread_.join();
        }
    }

    bool start_background() {
        if (running_.load(std::memory_order_acquire)) return true;
        std::promise<bool> bound_p;
        auto bound_f = bound_p.get_future();
        server_thread_ = std::thread([this, p = std::move(bound_p)]() mutable {
            run_internal([&p](bool ok) { p.set_value(ok); });
        });
        return bound_f.get();
    }

    void run() {
        run_internal(nullptr);
    }

private:
    static void reply(zmq::socket_t& sock, zmq::message_t& id, const void* data, size_t len) {
        sock.send(id, zmq::send_flags::sndmore);
        sock.send(zmq::message_t(), zmq::send_flags::sndmore);
        sock.send(zmq::message_t(data, len), zmq::send_flags::none);
    }

    static void reply_str(zmq::socket_t& sock, zmq::message_t& id, std::string_view s) {
        reply(sock, id, s.data(), s.size());
    }

    void run_internal(std::function<void(bool)> on_bound) {
        zmq::context_t ctx(1);
        zmq::socket_t sock(ctx, zmq::socket_type::router);
        sock.set(zmq::sockopt::sndhwm, 5000);
        sock.set(zmq::sockopt::rcvhwm, 5000);
        sock.set(zmq::sockopt::rcvtimeo, 25);
        sock.set(zmq::sockopt::linger, 0);

        const std::string ep = "tcp://" + address_ + ":" + std::to_string(port_);
        try {
            sock.bind(ep);
            {
                std::lock_guard<std::mutex> lk(ep_mu_);
                bound_endpoint_ = sock.get(zmq::sockopt::last_endpoint);
            }
            running_.store(true, std::memory_order_release);
            if (on_bound) on_bound(true);
        } catch (const std::exception& e) {
            std::cerr << "[MorpheKV ZmqServer] Bind failed on " << ep << ": " << e.what() << "\n";
            if (on_bound) on_bound(false);
            return;
        }

        std::vector<zmq::message_t> msgs;
        msgs.reserve(8);
        const bool has_secret = !server_secret_.empty();

        while (running_.load(std::memory_order_acquire)) {
            msgs.clear();
            auto res = zmq::recv_multipart(sock, std::back_inserter(msgs));
            if (!res || msgs.size() < 4) continue;

            auto& id = msgs[0];
            const std::string id_str(static_cast<const char*>(id.data()), id.size());
            auto sess_it = session_identities_.find(id_str);
            const bool is_authed = (sess_it != session_identities_.end());
            const uint32_t session_uid = is_authed ? sess_it->second : 0u;

            const auto req = morphekv_server_validate_request(
                static_cast<uint32_t>(msgs.size()),
                as_slice(msgs[2].data(), msgs[2].size()),
                as_slice(msgs[3].data(), msgs[3].size()),
                is_authed,
                session_uid,
                has_secret);

            if (req.needs_auth_err) {
                reply_str(sock, id, "ERR_UNAUTH");
                continue;
            }
            if (!req.valid) {
                reply_str(sock, id, "ERR_MALFORMED");
                continue;
            }

            // AUTH ('A'): [id, delim, uid, 'A', auth_uid_str, secret]
            if (req.opcode == 'A') {
                std::string_view uid_sv(static_cast<const char*>(msgs[4].data()), msgs[4].size());
                uint32_t auth_uid = 0;
                auto [ptr, ec] = std::from_chars(uid_sv.data(), uid_sv.data() + uid_sv.size(), auth_uid);
                const bool secret_ok = morphekv_server_check_secret(
                    as_slice(msgs[5].data(), msgs[5].size()),
                    as_slice(server_secret_));
                if (ec == std::errc{} && ptr == uid_sv.data() + uid_sv.size() && secret_ok) {
                    session_identities_[id_str] = auth_uid;
                    reply_str(sock, id, "OK");
                } else {
                    reply_str(sock, id, "ERR_AUTH");
                }
                continue;
            }

            if (!is_authed && !has_secret) {
                session_identities_[id_str] = 0u;
            }
            const uint32_t current_uid = req.effective_uid;

            if (req.opcode == 'G') {
                std::string_view key(static_cast<const char*>(msgs[4].data()), msgs[4].size());
                morphe::Buffer val = engine_->get(key, current_uid);
                reply(sock, id, val.data(), val.size());
            } else if (req.opcode == 'P') {
                std::string key(static_cast<const char*>(msgs[4].data()), msgs[4].size());
                std::string val(static_cast<const char*>(msgs[5].data()), msgs[5].size());
                try {
                    engine_->put(std::move(key), std::move(val), current_uid);
                    reply_str(sock, id, "OK");
                } catch (...) {
                    reply_str(sock, id, "ERR_FORBIDDEN");
                }
            } else if (req.opcode == 'D') {
                std::string key(static_cast<const char*>(msgs[4].data()), msgs[4].size());
                const bool ok = engine_->del(key, current_uid);
                reply_str(sock, id, ok ? "OK" : "ERR_FORBIDDEN");
            } else if (req.opcode == 'M') {
                std::vector<std::string> keys;
                keys.reserve(msgs.size() - 4);
                for (size_t i = 4; i < msgs.size(); ++i) {
                    keys.emplace_back(static_cast<const char*>(msgs[i].data()), msgs[i].size());
                }
                morphe::Buffer out = engine_->batch_get(keys, current_uid);
                reply(sock, id, out.data(), out.size());
            } else if (req.opcode == 'B') {
                morphe::Buffer batch(
                    static_cast<const uint8_t*>(msgs[4].data()), msgs[4].size());
                try {
                    engine_->batch_put(batch, current_uid);
                    reply_str(sock, id, "OK");
                } catch (...) {
                    reply_str(sock, id, "ERR_FORBIDDEN");
                }
            } else if (req.opcode == 'S') {
                std::string prefix(static_cast<const char*>(msgs[4].data()), msgs[4].size());
                std::string_view lim_sv(static_cast<const char*>(msgs[5].data()), msgs[5].size());
                size_t limit = 100;
                std::from_chars(lim_sv.data(), lim_sv.data() + lim_sv.size(), limit);
                auto rows = engine_->scan_prefix_kv(prefix, "", limit, current_uid);
                morphe::Buffer out;
                out.init_object();
                for (const auto& [k, buf] : rows) {
                    out.set_bytes(0, morphe::HashedKey(k),
                                  std::span<const std::byte>(
                                      reinterpret_cast<const std::byte*>(buf.data()), buf.size()));
                }
                reply(sock, id, out.data(), out.size());
            }
        }
    }

    Engine* engine_{nullptr};
    std::string address_;
    uint16_t port_{0};
    std::atomic<bool> running_{false};
    std::string server_secret_;
    mutable std::mutex ep_mu_;
    std::string bound_endpoint_;
    std::unordered_map<std::string, uint32_t> session_identities_;
    std::thread server_thread_;
};

} // namespace morphekv
