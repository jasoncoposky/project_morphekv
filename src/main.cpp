#include "morphekv/cdc_bus.hpp"
#include "morphekv/mesh.hpp"
#include "morphekv/store.hpp"
#include "morphekv/sync_manager.hpp"
#include "morphekv/zmq_server.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>

namespace {
std::atomic<morphekv::ZmqServer*> g_server{nullptr};

void handle_signal(int) {
    if (auto* srv = g_server.load(std::memory_order_acquire)) {
        srv->stop();
    }
}
} // namespace

int main(int argc, char* argv[]) {
    std::string address = "127.0.0.1";
    uint16_t port = 5555;
    uint16_t mesh_port = 9090;
    uint32_t node_id = 1;
    std::string wal_path = "morphekv.wal";
    std::string cdc_pub_endpoint;
    std::string server_secret;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--address" && i + 1 < argc) address = argv[++i];
        else if (arg == "--port" && i + 1 < argc) port = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--mesh-port" && i + 1 < argc) mesh_port = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--node-id" && i + 1 < argc) node_id = static_cast<uint32_t>(std::stoul(argv[++i]));
        else if (arg == "--wal" && i + 1 < argc) wal_path = argv[++i];
        else if (arg == "--cdc-pub" && i + 1 < argc) cdc_pub_endpoint = argv[++i];
        else if (arg == "--secret" && i + 1 < argc) server_secret = argv[++i];
        else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: morphekv_server [--address 127.0.0.1] [--port 5555] "
                         "[--mesh-port 9090] [--node-id 1] [--wal morphekv.wal] "
                         "[--cdc-pub tcp://127.0.0.1:5557] [--secret <token>]\n";
            return 0;
        }
    }

    try {
        morphekv::Engine engine(wal_path, node_id);
        if (!cdc_pub_endpoint.empty()) {
            if (engine.enable_cdc(cdc_pub_endpoint)) {
                std::cout << "[MorpheKV] CDC PUB bound on " << engine.cdc_bus()->bound_endpoint() << "\n";
            } else {
                std::cerr << "[MorpheKV] Failed to start CDC PUB on " << cdc_pub_endpoint << "\n";
            }
        }

        morphekv::TcpMesh mesh(node_id, mesh_port);
        morphekv::SyncManager sync(mesh, engine, node_id);
        mesh.set_on_message([&](morphekv::NodeID from, morphekv::Lane /*lane*/,
                                const morphe::Buffer& payload) {
            if (morphekv_mesh_is_sync_payload(morphekv::as_slice(payload.data(), payload.size()))) {
                sync.handle_message(from, payload);
            }
        });
        mesh.listen();
        sync.start();

        morphekv::ZmqServer server(&engine, address, port);
        if (!server_secret.empty()) server.set_secret(server_secret);
        g_server.store(&server, std::memory_order_release);
        std::signal(SIGINT, handle_signal);
        std::signal(SIGTERM, handle_signal);

        std::cout << "[MorpheKV] ZMQ Server listening on tcp://" << address << ":" << port
                  << " (node=" << node_id << ", mesh=" << mesh.bound_port() << ")\n";
        server.run();

        g_server.store(nullptr, std::memory_order_release);
        sync.stop();
        mesh.stop();
        engine.flush();
    } catch (const std::exception& e) {
        std::cerr << "[MorpheKV] Fatal error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
