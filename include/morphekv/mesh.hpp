#pragma once

#include "morphekv/sync_manager.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace morphekv {

// ============================================================================
// Wave 4.3: Standalone Multi-Lane POSIX TCP Peer Mesh (morphekv_mesh.telos)
// Zero Boost.Asio dependency; Z3-verified 4B handshake + 8B frame headers.
// ============================================================================
class TcpMesh : public IMesh {
public:
    using MessageCallback = std::function<void(NodeID, Lane, const morphe::Buffer&)>;

    TcpMesh(NodeID my_id, uint16_t port) : my_id_(my_id), port_(port) {}

    ~TcpMesh() override { stop(); }

    TcpMesh(const TcpMesh&) = delete;
    TcpMesh& operator=(const TcpMesh&) = delete;

    void set_on_message(MessageCallback cb) {
        std::lock_guard<std::mutex> lk(cb_mu_);
        on_message_ = std::move(cb);
    }

    uint16_t bound_port() const noexcept { return bound_port_.load(std::memory_order_acquire); }

    void listen() {
        if (running_.exchange(true, std::memory_order_acq_rel)) return;
        int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) throw std::runtime_error("TcpMesh: socket() failed");

        int one = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port_);
        if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            ::close(fd);
            running_.store(false, std::memory_order_release);
            throw std::runtime_error("TcpMesh: bind() failed on port " + std::to_string(port_));
        }
        if (::listen(fd, 64) != 0) {
            ::close(fd);
            running_.store(false, std::memory_order_release);
            throw std::runtime_error("TcpMesh: listen() failed");
        }

        socklen_t alen = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &alen) == 0) {
            bound_port_.store(ntohs(addr.sin_port), std::memory_order_release);
        }
        listen_fd_.store(fd, std::memory_order_release);

        accept_thread_ = std::thread([this]() { accept_loop(); });
    }

    void connect(NodeID peer_id, const std::string& host, uint16_t port) {
        addrinfo hints{};
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        const std::string port_str = std::to_string(port);
        if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
            throw std::runtime_error("TcpMesh: getaddrinfo failed for " + host);
        }
        int fd = -1;
        for (addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
            fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
            if (fd < 0) continue;
            if (::connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) break;
            ::close(fd);
            fd = -1;
        }
        ::freeaddrinfo(res);
        if (fd < 0) {
            throw std::runtime_error("TcpMesh: connect failed to " + host + ":" + port_str);
        }
        int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        // Send Z3-verified 4-byte LE handshake
        uint8_t hs[4];
        morphekv_mesh_encode_handshake(my_id_, as_mut_slice(hs, 4));
        if (!write_all(fd, hs, 4)) {
            ::close(fd);
            throw std::runtime_error("TcpMesh: handshake write failed");
        }

        auto conn = std::make_shared<PeerConn>(fd, peer_id);
        {
            std::lock_guard<std::mutex> lk(peers_mu_);
            peers_[peer_id] = conn;
            all_conns_.push_back(conn);
        }
        start_conn_threads(conn);
    }

    void send(NodeID target, Lane lane, morphe::Buffer payload) override {
        std::shared_ptr<PeerConn> conn;
        {
            std::lock_guard<std::mutex> lk(peers_mu_);
            auto it = peers_.find(target);
            if (it == peers_.end()) return;
            conn = it->second;
        }
        if (!conn || conn->closed.load(std::memory_order_acquire)) return;

        std::vector<uint8_t> frame(8 + payload.size());
        const int64_t hlen = morphekv_mesh_encode_frame_header(
            static_cast<uint32_t>(lane),
            static_cast<uint32_t>(payload.size()),
            as_mut_slice(frame.data(), 8));
        if (hlen != 8) return;
        if (payload.size() > 0) {
            std::memcpy(frame.data() + 8, payload.data(), payload.size());
        }
        {
            std::lock_guard<std::mutex> lk(conn->out_mu);
            conn->outbox.push_back(std::move(frame));
        }
        conn->out_cv.notify_one();
    }

    std::vector<NodeID> get_active_peers() override {
        std::lock_guard<std::mutex> lk(peers_mu_);
        std::vector<NodeID> out;
        out.reserve(peers_.size());
        for (const auto& [id, conn] : peers_) {
            if (conn && !conn->closed.load(std::memory_order_acquire)) {
                out.push_back(id);
            }
        }
        return out;
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        const int lfd = listen_fd_.exchange(-1, std::memory_order_acq_rel);
        if (lfd >= 0) {
            ::shutdown(lfd, SHUT_RDWR);
            ::close(lfd);
        }
        if (accept_thread_.joinable()) accept_thread_.join();

        std::vector<std::shared_ptr<PeerConn>> conns;
        {
            std::lock_guard<std::mutex> lk(peers_mu_);
            conns.swap(all_conns_);
            peers_.clear();
        }
        for (auto& c : conns) {
            c->close_fd();
        }
        for (auto& c : conns) {
            if (c->reader.joinable()) c->reader.join();
            if (c->writer.joinable()) c->writer.join();
        }
    }

private:
    struct PeerConn {
        std::atomic<int> fd{-1};
        std::atomic<bool> closed{false};
        NodeID peer_id{0};
        std::mutex out_mu;
        std::condition_variable out_cv;
        std::deque<std::vector<uint8_t>> outbox;
        std::thread reader;
        std::thread writer;

        PeerConn(int f, NodeID pid) : fd(f), peer_id(pid) {}

        void close_fd() noexcept {
            closed.store(true, std::memory_order_release);
            const int f = fd.exchange(-1, std::memory_order_acq_rel);
            if (f >= 0) {
                ::shutdown(f, SHUT_RDWR);
                ::close(f);
            }
            out_cv.notify_all();
        }
    };

    static bool read_all(int fd, uint8_t* dst, size_t n) noexcept {
        size_t off = 0;
        while (off < n) {
            ssize_t r = ::recv(fd, dst + off, n - off, 0);
            if (r > 0) {
                off += static_cast<size_t>(r);
            } else if (r < 0 && errno == EINTR) {
                continue;
            } else {
                return false;
            }
        }
        return true;
    }

    static bool write_all(int fd, const uint8_t* src, size_t n) noexcept {
        size_t off = 0;
        while (off < n) {
            ssize_t w = ::send(fd, src + off, n - off, MSG_NOSIGNAL);
            if (w > 0) {
                off += static_cast<size_t>(w);
            } else if (w < 0 && errno == EINTR) {
                continue;
            } else {
                return false;
            }
        }
        return true;
    }

    void accept_loop() {
        while (running_.load(std::memory_order_acquire)) {
            const int lfd = listen_fd_.load(std::memory_order_acquire);
            if (lfd < 0) break;
            sockaddr_in cli{};
            socklen_t clen = sizeof(cli);
            int cfd = ::accept(lfd, reinterpret_cast<sockaddr*>(&cli), &clen);
            if (cfd < 0) {
                if (!running_.load(std::memory_order_acquire)) break;
                continue;
            }
            int one = 1;
            ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

            uint8_t hs[4];
            uint32_t peer_id = 0;
            if (!read_all(cfd, hs, 4) ||
                !morphekv_mesh_decode_handshake(as_slice(hs, 4), &peer_id)) {
                ::close(cfd);
                continue;
            }
            auto conn = std::make_shared<PeerConn>(cfd, peer_id);
            {
                std::lock_guard<std::mutex> lk(peers_mu_);
                peers_[peer_id] = conn;
                all_conns_.push_back(conn);
            }
            start_conn_threads(conn);
        }
    }

    void start_conn_threads(const std::shared_ptr<PeerConn>& conn) {
        conn->writer = std::thread([conn]() {
            for (;;) {
                std::vector<uint8_t> frame;
                {
                    std::unique_lock<std::mutex> lk(conn->out_mu);
                    conn->out_cv.wait(lk, [&]() {
                        return conn->closed.load(std::memory_order_acquire) || !conn->outbox.empty();
                    });
                    if (conn->outbox.empty()) {
                        if (conn->closed.load(std::memory_order_acquire)) break;
                        continue;
                    }
                    frame = std::move(conn->outbox.front());
                    conn->outbox.pop_front();
                }
                const int f = conn->fd.load(std::memory_order_acquire);
                if (f < 0 || !write_all(f, frame.data(), frame.size())) {
                    conn->close_fd();
                    break;
                }
            }
        });

        conn->reader = std::thread([this, conn]() {
            uint8_t hdr_buf[8];
            while (!conn->closed.load(std::memory_order_acquire)) {
                const int f = conn->fd.load(std::memory_order_acquire);
                if (f < 0 || !read_all(f, hdr_buf, 8)) break;
                const auto hdr = morphekv_mesh_decode_frame_header(as_slice(hdr_buf, 8));
                if (!hdr.valid) break;
                std::vector<uint8_t> body(hdr.payload_len);
                if (hdr.payload_len > 0 && !read_all(f, body.data(), hdr.payload_len)) break;

                MessageCallback cb;
                {
                    std::lock_guard<std::mutex> lk(cb_mu_);
                    cb = on_message_;
                }
                if (cb) {
                    morphe::Buffer buf(std::move(body));
                    cb(conn->peer_id, static_cast<Lane>(hdr.lane), buf);
                }
            }
            conn->close_fd();
        });
    }

    NodeID my_id_{1};
    uint16_t port_{0};
    std::atomic<uint16_t> bound_port_{0};
    std::atomic<int> listen_fd_{-1};
    std::atomic<bool> running_{false};
    std::thread accept_thread_;

    std::mutex cb_mu_;
    MessageCallback on_message_;

    std::mutex peers_mu_;
    std::map<NodeID, std::shared_ptr<PeerConn>> peers_;
    std::vector<std::shared_ptr<PeerConn>> all_conns_;
};

} // namespace morphekv
