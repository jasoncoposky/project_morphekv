#include "morphekv/store.hpp"
#include "morphekv/sync_manager.hpp"

#ifdef MORPHEKV_HAS_TRACE_SINK
#include <dendron/trace_sink.hpp>
#endif

#include <gtest/gtest.h>

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <queue>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace morphekv;

namespace {

struct TempDirGuard {
    std::filesystem::path path;

    TempDirGuard() {
        std::string tmpl = "/tmp/morphekv_specular_XXXXXX";
        char* dir = ::mkdtemp(tmpl.data());
        if (dir != nullptr) {
            path = dir;
        }
    }

    ~TempDirGuard() {
        if (!path.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    }

    TempDirGuard(const TempDirGuard&) = delete;
    TempDirGuard& operator=(const TempDirGuard&) = delete;
};

struct SpecularEnvGuard {
    bool had_file = false;
    bool had_proto = false;
    std::string prev_file;
    std::string prev_proto;

    SpecularEnvGuard() {
        if (const char* v = std::getenv("SPECULAR_TRACE_FILE")) {
            had_file = true;
            prev_file = v;
        }
        if (const char* p = std::getenv("SPECULAR_TRACE_PROTOCOL")) {
            had_proto = true;
            prev_proto = p;
        }
    }

    void enable(const std::string& trace_path, const std::string& protocol) const {
        if (protocol.empty()) {
            ::unsetenv("SPECULAR_TRACE_PROTOCOL");
        } else {
            ::setenv("SPECULAR_TRACE_PROTOCOL", protocol.c_str(), 1);
        }
        ::setenv("SPECULAR_TRACE_FILE", trace_path.c_str(), 1);
#ifdef MORPHEKV_HAS_TRACE_SINK
        Engine::reload_specular_trace();
#endif
    }

    void disable() const {
        ::unsetenv("SPECULAR_TRACE_FILE");
        ::unsetenv("SPECULAR_TRACE_PROTOCOL");
#ifdef MORPHEKV_HAS_TRACE_SINK
        Engine::reload_specular_trace();
#endif
    }

    ~SpecularEnvGuard() {
        if (had_file) {
            ::setenv("SPECULAR_TRACE_FILE", prev_file.c_str(), 1);
        } else {
            ::unsetenv("SPECULAR_TRACE_FILE");
        }
        if (had_proto) {
            ::setenv("SPECULAR_TRACE_PROTOCOL", prev_proto.c_str(), 1);
        } else {
            ::unsetenv("SPECULAR_TRACE_PROTOCOL");
        }
#ifdef MORPHEKV_HAS_TRACE_SINK
        Engine::reload_specular_trace();
#endif
    }

    SpecularEnvGuard(const SpecularEnvGuard&) = delete;
    SpecularEnvGuard& operator=(const SpecularEnvGuard&) = delete;
};

bool write_text_file(const std::filesystem::path& p, std::string_view content) {
    std::error_code ec;
    std::filesystem::create_directories(p.parent_path(), ec);
    std::FILE* f = std::fopen(p.c_str(), "wb");
    if (f == nullptr) return false;
    const size_t n = std::fwrite(content.data(), 1, content.size(), f);
    std::fclose(f);
    return n == content.size();
}

std::string read_text_file(const std::filesystem::path& p) {
    std::FILE* f = std::fopen(p.c_str(), "rb");
    if (f == nullptr) return {};
    std::string out;
    char buf[4096];
    while (true) {
        const size_t n = std::fread(buf, 1, sizeof(buf), f);
        if (n > 0) out.append(buf, n);
        if (n < sizeof(buf)) break;
    }
    std::fclose(f);
    return out;
}

std::string shell_quote(std::string_view s) {
    std::string out = "'";
    for (char c : s) {
        if (c == '\'') {
            out += "'\\''";
        } else {
            out.push_back(c);
        }
    }
    out.push_back('\'');
    return out;
}

struct CmdResult {
    int exit_code = -1;
    std::string output;
};

CmdResult run_cmd(const std::string& cmd) {
    CmdResult res;
    std::string full = cmd + " 2>&1";
    std::FILE* pipe = ::popen(full.c_str(), "r");
    if (pipe == nullptr) return res;
    char buf[4096];
    while (true) {
        const size_t n = std::fread(buf, 1, sizeof(buf), pipe);
        if (n > 0) res.output.append(buf, n);
        if (n < sizeof(buf)) break;
    }
    const int status = ::pclose(pipe);
    if (WIFEXITED(status)) {
        res.exit_code = WEXITSTATUS(status);
    }
    return res;
}

bool extract_json_int(std::string_view json, std::string_view key, int64_t& out) {
    const std::string needle = "\"" + std::string(key) + "\":";
    const size_t pos = json.find(needle);
    if (pos == std::string_view::npos) return false;
    size_t i = pos + needle.size();
    while (i < json.size() && (json[i] == ' ' || json[i] == '\t')) ++i;
    bool neg = false;
    if (i < json.size() && json[i] == '-') {
        neg = true;
        ++i;
    }
    if (i >= json.size() || json[i] < '0' || json[i] > '9') return false;
    int64_t val = 0;
    while (i < json.size() && json[i] >= '0' && json[i] <= '9') {
        val = val * 10 + (json[i] - '0');
        ++i;
    }
    out = neg ? -val : val;
    return true;
}

bool extract_json_string(std::string_view json, std::string_view key, std::string& out) {
    const std::string needle = "\"" + std::string(key) + "\":";
    const size_t pos = json.find(needle);
    if (pos == std::string_view::npos) return false;
    size_t i = pos + needle.size();
    while (i < json.size() && (json[i] == ' ' || json[i] == '\t')) ++i;
    if (i >= json.size() || json[i] != '"') return false;
    ++i;
    out.clear();
    while (i < json.size()) {
        char c = json[i++];
        if (c == '"') return true;
        if (c == '\\' && i < json.size()) {
            char esc = json[i++];
            switch (esc) {
                case '"': out.push_back('"'); break;
                case '\\': out.push_back('\\'); break;
                case 'n': out.push_back('\n'); break;
                case 'r': out.push_back('\r'); break;
                case 't': out.push_back('\t'); break;
                default: out.push_back(esc); break;
            }
        } else {
            out.push_back(c);
        }
    }
    return false;
}

class InMemoryMeshBus {
public:
    struct Envelope {
        NodeID from;
        NodeID to;
        Lane lane;
        morphe::Buffer payload;
    };

    class Endpoint : public IMesh {
        InMemoryMeshBus& bus_;
        NodeID self_;
    public:
        Endpoint(InMemoryMeshBus& bus, NodeID self) : bus_(bus), self_(self) {}
        void send(NodeID target, Lane lane, morphe::Buffer payload) override {
            bus_.enqueue({self_, target, lane, std::move(payload)});
        }
        std::vector<NodeID> get_active_peers() override {
            return bus_.peers_of(self_);
        }
    };

    void attach(NodeID id, SyncManager* mgr) { managers_[id] = mgr; }
    void detach(NodeID id) { managers_.erase(id); }
    void enqueue(Envelope env) { queue_.push(std::move(env)); }

    std::vector<NodeID> peers_of(NodeID self) const {
        std::vector<NodeID> out;
        for (const auto& [id, _] : managers_) {
            if (id != self) out.push_back(id);
        }
        return out;
    }

    size_t drain() {
        size_t delivered = 0;
        while (!queue_.empty()) {
            auto env = std::move(queue_.front());
            queue_.pop();
            auto it = managers_.find(env.to);
            if (it != managers_.end() && it->second) {
                it->second->handle_message(env.from, env.payload);
                ++delivered;
            }
        }
        return delivered;
    }

private:
    std::unordered_map<NodeID, SyncManager*> managers_;
    std::queue<Envelope> queue_;
};

// Buggy pre-fix Bug S2-A TLA+ model: CrashAndRecoverN1 drops :meta HLC (has_hlc = FALSE),
// allowing a stale SYNC_PUT_VAL from Node 2 to resurrect a durably deleted key!
constexpr const char* kBuggyS2ASpecTla = R"TLA(---- MODULE MorphekvSyncWalBuggyS2A ----
EXTENDS Naturals, Integers

VARIABLES
    n1Val, n1Tomb, n1HasHlc, n1Packed, n1Node, n1Clk,
    walVal, walTomb, walHasHlc, walPacked, walNode,
    n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
    durableTomb, durableTombPacked, durableTombNode

vars == <<
    n1Val, n1Tomb, n1HasHlc, n1Packed, n1Node, n1Clk,
    walVal, walTomb, walHasHlc, walPacked, walNode,
    n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
    durableTomb, durableTombPacked, durableTombNode
>>

Init ==
    /\ n1Val = 0 /\ n1Tomb = FALSE /\ n1HasHlc = FALSE /\ n1Packed = 0 /\ n1Node = 0 /\ n1Clk = 4096
    /\ walVal = 0 /\ walTomb = FALSE /\ walHasHlc = FALSE /\ walPacked = 0 /\ walNode = 0
    /\ n2Val = 0 /\ n2Tomb = FALSE /\ n2HasHlc = FALSE /\ n2Packed = 0 /\ n2Node = 0
    /\ durableTomb = FALSE /\ durableTombPacked = 0 /\ durableTombNode = 0

LocalPutN1 ==
    /\ n1Val = 0 /\ ~n1Tomb /\ ~n1HasHlc
    /\ n1Clk' = n1Clk + 1
    /\ n1Val' = 1
    /\ n1Tomb' = FALSE
    /\ n1HasHlc' = TRUE
    /\ n1Packed' = n1Clk + 1
    /\ n1Node' = 1
    /\ UNCHANGED <<walVal, walTomb, walHasHlc, walPacked, walNode,
                   n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
                   durableTomb, durableTombPacked, durableTombNode>>

SyncN1ToN2 ==
    /\ n1HasHlc /\ ~n1Tomb /\ ~n2HasHlc
    /\ n2Val' = n1Val
    /\ n2Tomb' = n1Tomb
    /\ n2HasHlc' = TRUE
    /\ n2Packed' = n1Packed
    /\ n2Node' = n1Node
    /\ UNCHANGED <<n1Val, n1Tomb, n1HasHlc, n1Packed, n1Node, n1Clk,
                   walVal, walTomb, walHasHlc, walPacked, walNode,
                   durableTomb, durableTombPacked, durableTombNode>>

LocalDeleteN1 ==
    /\ n1HasHlc /\ ~n1Tomb /\ n2HasHlc
    /\ n1Clk' = n1Clk + 1
    /\ n1Val' = 0
    /\ n1Tomb' = TRUE
    /\ n1HasHlc' = TRUE
    /\ n1Packed' = n1Clk + 1
    /\ n1Node' = 1
    /\ UNCHANGED <<walVal, walTomb, walHasHlc, walPacked, walNode,
                   n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
                   durableTomb, durableTombPacked, durableTombNode>>

FlushWalN1 ==
    /\ n1HasHlc /\ n1Tomb /\ ~durableTomb
    /\ walVal' = n1Val
    /\ walTomb' = n1Tomb
    /\ walHasHlc' = TRUE
    /\ walPacked' = n1Packed
    /\ walNode' = n1Node
    /\ durableTomb' = TRUE
    /\ durableTombPacked' = n1Packed
    /\ durableTombNode' = n1Node
    /\ UNCHANGED <<n1Val, n1Tomb, n1HasHlc, n1Packed, n1Node, n1Clk,
                   n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node>>

\* BUG S2-A: WAL crash recovery drops :meta HLC (n1HasHlc' = FALSE, n1Packed' = 0)!
CrashAndRecoverN1 ==
    /\ durableTomb /\ n1HasHlc
    /\ n1Val' = walVal
    /\ n1Tomb' = walTomb
    /\ n1HasHlc' = FALSE
    /\ n1Packed' = 0
    /\ n1Node' = 0
    /\ UNCHANGED <<n1Clk, walVal, walTomb, walHasHlc, walPacked, walNode,
                   n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
                   durableTomb, durableTombPacked, durableTombNode>>

RecvStaleSyncN1 ==
    /\ n2HasHlc /\ ~n2Tomb
    /\ (~n1HasHlc \/ (n2Packed > n1Packed))
    /\ n1Val' = n2Val
    /\ n1Tomb' = n2Tomb
    /\ n1HasHlc' = TRUE
    /\ n1Packed' = n2Packed
    /\ n1Node' = n2Node
    /\ UNCHANGED <<n1Clk, walVal, walTomb, walHasHlc, walPacked, walNode,
                   n2Val, n2Tomb, n2HasHlc, n2Packed, n2Node,
                   durableTomb, durableTombPacked, durableTombNode>>

Next ==
    \/ LocalPutN1
    \/ SyncN1ToN2
    \/ LocalDeleteN1
    \/ FlushWalN1
    \/ CrashAndRecoverN1
    \/ RecvStaleSyncN1

Spec == Init /\ [][Next]_vars

\* Once a tombstone is durably committed on Node 1, no older PUT can resurrect it!
NoTombstoneResurrection ==
    durableTomb => (~(n1Val # 0 /\ ~n1Tomb /\ n1Packed < durableTombPacked))

====
)TLA";

constexpr const char* kBuggyS2ACfg = R"CFG(SPECIFICATION Spec
INVARIANT NoTombstoneResurrection
CHECK_DEADLOCK FALSE
)CFG";

// Telos replay binding lowering the TLC Bug S2-A counterexample directly into a
// Telos IR v7 AST `@test` module invoking `morphekv_store_codec::fn:wal_lww_apply_step`.
constexpr const char* kReplayBindingJson = R"JSON({
  "module_name": "replay_morphekv_bug_s2a",
  "target_module_import": "(import \"morphekv_store_codec\" (as \"sc\"))",
  "effects": "pure",
  "state_init_telos": "(let n1_has_hlc bool (bool false))\n(let n1_packed u64 (u64 0))\n(let n1_node u32 (u32 0))\n(let n1_tomb bool (bool false))\n(let n1_clk u64 (u64 4096))\n(let wal_has_hlc bool (bool false))\n(let wal_packed u64 (u64 0))\n(let wal_node u32 (u32 0))\n(let wal_tomb bool (bool false))\n(let n2_packed u64 (u64 0))\n(let n2_node u32 (u32 0))\n(let n2_tomb bool (bool false))\n(let durable_tomb bool (bool false))\n(let durable_tomb_packed u64 (u64 0))\n(let resurrected i32 (i32 0))",
  "action_rules": [
    {
      "action_name": "LocalPutN1",
      "telos_expr_template": "(set n1_has_hlc (bool true))\n(set n1_packed (u64 {{n1Packed}}))\n(set n1_node (u32 {{n1Node}}))\n(set n1_tomb (bool false))\n(set n1_clk (u64 {{n1Clk}}))"
    },
    {
      "action_name": "SyncN1ToN2",
      "telos_expr_template": "(set n2_packed (u64 {{n2Packed}}))\n(set n2_node (u32 {{n2Node}}))\n(set n2_tomb (bool false))"
    },
    {
      "action_name": "LocalDeleteN1",
      "telos_expr_template": "(set n1_has_hlc (bool true))\n(set n1_packed (u64 {{n1Packed}}))\n(set n1_node (u32 {{n1Node}}))\n(set n1_tomb (bool true))\n(set n1_clk (u64 {{n1Clk}}))"
    },
    {
      "action_name": "FlushWalN1",
      "telos_expr_template": "(set wal_has_hlc (bool true))\n(set wal_packed (u64 {{walPacked}}))\n(set wal_node (u32 {{walNode}}))\n(set wal_tomb (bool true))\n(set durable_tomb (bool true))\n(set durable_tomb_packed (u64 {{durableTombPacked}}))"
    },
    {
      "action_name": "CrashAndRecoverN1",
      "telos_expr_template": "(let rec_{{step}} (struct \"sc::MorphekvLwwDecision\")\n  (call \"sc::fn:wal_lww_apply_step\"\n    (var wal_packed) (var wal_node) (var wal_tomb)\n    (bool false) (u64 0) (u32 0) (bool false)))\n(set n1_has_hlc (field (var rec_{{step}}) next_has_hlc))\n(set n1_packed (field (var rec_{{step}}) next_packed_hlc))\n(set n1_node (field (var rec_{{step}}) next_node_id))\n(set n1_tomb (field (var rec_{{step}}) next_is_tombstone))\n(set n1_clk (call \"sc::fn:hlc_recover_merge\" (u64 0) (var wal_packed) (i64 1)))"
    },
    {
      "action_name": "RecvStaleSyncN1",
      "telos_expr_template": "(let dec_{{step}} (struct \"sc::MorphekvLwwDecision\")\n  (call \"sc::fn:wal_lww_apply_step\"\n    (var n2_packed) (var n2_node) (var n2_tomb)\n    (var n1_has_hlc) (var n1_packed) (var n1_node) (var n1_tomb)))\n(set n1_has_hlc (field (var dec_{{step}}) next_has_hlc))\n(set n1_packed (field (var dec_{{step}}) next_packed_hlc))\n(set n1_node (field (var dec_{{step}}) next_node_id))\n(set n1_tomb (field (var dec_{{step}}) next_is_tombstone))\n(if (and (var durable_tomb) (and (not (var n1_tomb)) (lt (var n1_packed) (var durable_tomb_packed))))\n  (then (set resurrected (i32 {{step}})))\n  (else))"
    }
  ],
  "invariant_check_telos": "(if (neq (var resurrected) (i32 0))\n  (then (ret (var resurrected)))\n  (else))"
})JSON";

// Minimal pre-fix buggy Telos module simulating Bug S2-A (WAL recovery drops has_hlc -> false).
constexpr const char* kBuggyStoreCodecTelos = R"TELOS((module "morphekv_store_codec"
  (ir_version 10)

  (struct "MorphekvLwwDecision" (vis public)
    (field apply bool)
    (field next_is_tombstone bool)
    (field next_has_hlc bool)
    (field next_packed_hlc u64)
    (field next_node_id u32))

  (fn "fn:hlc_recover_merge" (name "morphekv_store_hlc_recover_merge") (export_c true) (vis public)
    (params (local_clk u64) (recovered_ts u64) (phys_now i64))
    (ret u64)
    (effects pure)
    (body
      (ret (<< (cast u64 (var phys_now)) (u64 12)))))

  ;; BUG S2-A: when loc_has_hlc is false (WAL recovery), fails to preserve HLC metadata!
  (fn "fn:wal_lww_apply_step" (name "morphekv_store_wal_lww_apply_step") (export_c true) (vis public)
    (params (inc_packed u64) (inc_node u32) (inc_is_tomb bool)
            (loc_has_hlc bool) (loc_packed u64) (loc_node u32) (loc_is_tomb bool))
    (ret (struct "MorphekvLwwDecision"))
    (effects pure)
    (body
      (if (not (var loc_has_hlc))
        (then
          (if (var inc_is_tomb)
            (then (ret (struct_init "MorphekvLwwDecision" (bool true) (bool true) (bool false) (u64 0) (u32 0))))
            (else (ret (struct_init "MorphekvLwwDecision" (bool true) (bool false) (bool true) (var inc_packed) (var inc_node))))))
        (else
          (let gt_p bool (or (gt (var inc_packed) (var loc_packed))
                             (and (eq (var inc_packed) (var loc_packed))
                                  (gt (var inc_node) (var loc_node)))))
          (if (var gt_p)
            (then (ret (struct_init "MorphekvLwwDecision" (bool true) (var inc_is_tomb) (bool true) (var inc_packed) (var inc_node))))
            (else (ret (struct_init "MorphekvLwwDecision" (bool false) (var loc_is_tomb) (bool true) (var loc_packed) (var loc_node)))))))))
)
)TELOS";

constexpr const char* kBuggyReplayWorkspaceJson = R"JSON({
  "schema_version": 1,
  "workspace_name": "morphekv_replay_buggy",
  "default_format": "sexpr",
  "modules": [
    {
      "name": "morphekv_store_codec",
      "path": "modules/morphekv_store_codec.telos"
    },
    {
      "name": "replay_morphekv_bug_s2a",
      "path": "modules/replay_morphekv_bug_s2a.telos"
    }
  ]
}
)JSON";

constexpr const char* kFixedReplayWorkspaceJson = R"JSON({
  "schema_version": 1,
  "workspace_name": "morphekv_replay_fixed",
  "default_format": "sexpr",
  "modules": [
    {
      "name": "morphekv_key",
      "path": "modules/morphekv_key.telos"
    },
    {
      "name": "morphekv_clock",
      "path": "modules/morphekv_clock.telos"
    },
    {
      "name": "morphekv_merkle",
      "path": "modules/morphekv_merkle.telos"
    },
    {
      "name": "morphekv_store_codec",
      "path": "modules/morphekv_store_codec.telos"
    },
    {
      "name": "replay_morphekv_bug_s2a",
      "path": "modules/replay_morphekv_bug_s2a.telos"
    }
  ]
}
)JSON";

} // namespace

// =============================================================================
// Pillar 1 — Loop B: Exhaustive TLC Model Checking of MorphekvSyncWal.tla
// =============================================================================
TEST(MorphekvSpecularTest, LoopBModelCheckPasses) {
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_SPECULAR_SCRIPT))
        << "Missing specular_run.py at " << MORPHEKV_SPECULAR_SCRIPT;
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_TLA2TOOLS_JAR))
        << "Missing tla2tools.jar at " << MORPHEKV_TLA2TOOLS_JAR;

    TempDirGuard tmp;
    ASSERT_FALSE(tmp.path.empty());

    const std::filesystem::path specs_dir = std::filesystem::path(MORPHEKV_SOURCE_DIR) / "specs" / "tla";
    const auto report_path = tmp.path / "loop_b_report.json";

    const std::string cmd =
        "python3 " + shell_quote(MORPHEKV_SPECULAR_SCRIPT) +
        " --mode check"
        " --spec " + shell_quote((specs_dir / "MorphekvSyncWal.tla").string()) +
        " --cfg " + shell_quote((specs_dir / "MorphekvSyncWal.cfg").string()) +
        " --tla2tools " + shell_quote(MORPHEKV_TLA2TOOLS_JAR) +
        " --workers 4"
        " --timeout 120"
        " --out-json " + shell_quote(report_path.string());

    CmdResult res = run_cmd(cmd);
    const std::string report = read_text_file(report_path);
    ASSERT_EQ(res.exit_code, 0) << res.output << "\nReport:\n" << report;

    std::string verdict;
    ASSERT_TRUE(extract_json_string(report, "verdict", verdict));
    EXPECT_EQ(verdict, "PASS");

    int64_t distinct_states = 0;
    int64_t states_generated = 0;
    ASSERT_TRUE(extract_json_int(report, "distinct_states", distinct_states));
    ASSERT_TRUE(extract_json_int(report, "states_generated", states_generated));
    EXPECT_GT(distinct_states, 100);
    EXPECT_GT(states_generated, distinct_states);
    std::printf("[morphekv-specular] Pillar 1 Loop B PASS: states_generated=%lld distinct_states=%lld\n",
                static_cast<long long>(states_generated),
                static_cast<long long>(distinct_states));
}

// =============================================================================
// Pillar 2 — Bug S2-A Counterexample -> Telos IR v7 AST `@test` Replay
// =============================================================================
TEST(MorphekvSpecularTest, BuggySpecCounterexampleReplaysToTelosAst) {
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_SPECULAR_SCRIPT));
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_TLA2TOOLS_JAR));
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_TELOS_BIN))
        << "Missing telos binary at " << MORPHEKV_TELOS_BIN;

    TempDirGuard tmp;
    ASSERT_FALSE(tmp.path.empty());

    const auto buggy_spec = tmp.path / "MorphekvSyncWalBuggyS2A.tla";
    const auto buggy_cfg = tmp.path / "MorphekvSyncWalBuggyS2A.cfg";
    const auto report_path = tmp.path / "buggy_s2a_report.json";
    const auto binding_path = tmp.path / "replay_binding.json";
    const auto replay_telos_path = tmp.path / "replay_morphekv_bug_s2a.telos";

    ASSERT_TRUE(write_text_file(buggy_spec, kBuggyS2ASpecTla));
    ASSERT_TRUE(write_text_file(buggy_cfg, kBuggyS2ACfg));
    ASSERT_TRUE(write_text_file(binding_path, kReplayBindingJson));

    // 1. Run TLC on the buggy Bug S2-A model -> MUST find NoTombstoneResurrection counterexample!
    const std::string check_cmd =
        "python3 " + shell_quote(MORPHEKV_SPECULAR_SCRIPT) +
        " --mode check"
        " --spec " + shell_quote(buggy_spec.string()) +
        " --cfg " + shell_quote(buggy_cfg.string()) +
        " --tla2tools " + shell_quote(MORPHEKV_TLA2TOOLS_JAR) +
        " --workers 2"
        " --timeout 60"
        " --out-json " + shell_quote(report_path.string());

    CmdResult check_res = run_cmd(check_cmd);
    const std::string report = read_text_file(report_path);
    ASSERT_EQ(check_res.exit_code, 2) << check_res.output << "\nReport:\n" << report;

    std::string verdict;
    std::string violated_inv;
    ASSERT_TRUE(extract_json_string(report, "verdict", verdict));
    ASSERT_EQ(verdict, "VIOLATION");
    ASSERT_TRUE(extract_json_string(report, "violated_invariant", violated_inv));
    ASSERT_EQ(violated_inv, "NoTombstoneResurrection");

    // 2. Lower counterexample into a Telos IR v7 AST `.telos` `@test` replay module
    const std::string emit_cmd =
        "python3 " + shell_quote(MORPHEKV_SPECULAR_SCRIPT) +
        " --mode emit-telos-replay"
        " --report " + shell_quote(report_path.string()) +
        " --binding " + shell_quote(binding_path.string()) +
        " --out " + shell_quote(replay_telos_path.string());

    CmdResult emit_res = run_cmd(emit_cmd);
    ASSERT_EQ(emit_res.exit_code, 0) << emit_res.output;
    const std::string replay_src = read_text_file(replay_telos_path);
    ASSERT_NE(replay_src.find("(ir_version 7)"), std::string::npos);
    ASSERT_NE(replay_src.find("test:replay_counterexample"), std::string::npos);

    // 3. Execute generated replay `@test` against pre-fix buggy Telos kernel -> MUST FAIL!
    const auto buggy_ws = tmp.path / "buggy_ws";
    ASSERT_TRUE(write_text_file(buggy_ws / "telos.workspace.json", kBuggyReplayWorkspaceJson));
    ASSERT_TRUE(write_text_file(buggy_ws / "modules" / "morphekv_store_codec.telos", kBuggyStoreCodecTelos));
    ASSERT_TRUE(write_text_file(buggy_ws / "modules" / "replay_morphekv_bug_s2a.telos", replay_src));

    CmdResult buggy_test_res = run_cmd(
        shell_quote(MORPHEKV_TELOS_BIN) + " ws test --no-cache --dir " + shell_quote(buggy_ws.string()));
    EXPECT_NE(buggy_test_res.exit_code, 0)
        << "Pre-fix buggy Telos kernel unexpectedly passed counterexample replay!\n"
        << buggy_test_res.output;
    EXPECT_NE(buggy_test_res.output.find("FAIL test:replay_counterexample"), std::string::npos)
        << "Expected test:replay_counterexample to fail on buggy kernel:\n"
        << buggy_test_res.output;

    // 4. Execute the EXACT SAME generated replay `@test` against our REAL fixed Z3-verified
    //    `morphekv_store_codec.telos` -> MUST PASS with 0 false positives!
    const auto fixed_ws = tmp.path / "fixed_ws";
    const std::filesystem::path telos_mods =
        std::filesystem::path(MORPHEKV_SOURCE_DIR) / "telos" / "modules";
    ASSERT_TRUE(write_text_file(fixed_ws / "telos.workspace.json", kFixedReplayWorkspaceJson));
    for (const char* mod : {"morphekv_key.telos", "morphekv_clock.telos",
                            "morphekv_merkle.telos", "morphekv_store_codec.telos"}) {
        ASSERT_TRUE(write_text_file(
            fixed_ws / "modules" / mod,
            read_text_file(telos_mods / mod)));
    }
    ASSERT_TRUE(write_text_file(fixed_ws / "modules" / "replay_morphekv_bug_s2a.telos", replay_src));

    CmdResult fixed_test_res = run_cmd(
        shell_quote(MORPHEKV_TELOS_BIN) + " ws test --no-cache --dir " + shell_quote(fixed_ws.string()));
    EXPECT_EQ(fixed_test_res.exit_code, 0)
        << "Fixed Telos replay test failed:\n" << fixed_test_res.output
        << "\nGenerated replay:\n" << replay_src;
    EXPECT_NE(fixed_test_res.output.find("PASS test:replay_counterexample"), std::string::npos)
        << "Expected PASS test:replay_counterexample in output:\n"
        << fixed_test_res.output;

    CmdResult fixed_verify_res = run_cmd(
        shell_quote(MORPHEKV_TELOS_BIN) + " ws verify --no-cache --dir " + shell_quote(fixed_ws.string()));
    EXPECT_EQ(fixed_verify_res.exit_code, 0)
        << "Fixed Telos ws verify failed:\n" << fixed_verify_res.output;

    std::printf("[morphekv-specular] Pillar 2 Counterexample -> Telos Replay PASS: "
                "buggy_rc=%d fixed_test_rc=%d fixed_verify_rc=%d\n",
                buggy_test_res.exit_code,
                fixed_test_res.exit_code,
                fixed_verify_res.exit_code);
}

// =============================================================================
// Pillar 3 — Loop A: Real Engine + SyncManager NDJSON Trace Validation
// =============================================================================
TEST(MorphekvSpecularTest, LoopARealEngineTraceValidation) {
#ifndef MORPHEKV_HAS_TRACE_SINK
    FAIL() << "MORPHEKV_HAS_TRACE_SINK must be enabled when project_dendron is present";
#else
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_SPECULAR_SCRIPT));
    ASSERT_TRUE(std::filesystem::exists(MORPHEKV_TLA2TOOLS_JAR));

    TempDirGuard tmp;
    ASSERT_FALSE(tmp.path.empty());
    SpecularEnvGuard env_guard;

    const auto wal1 = tmp.path / "node1.wal";
    const auto wal2 = tmp.path / "node2.wal";
    const auto trace_path = tmp.path / "morphekv_sync_wal.ndjson";

    env_guard.enable(trace_path.string(), "MorphekvSyncWal");
    ASSERT_TRUE(dendron::trace::enabled());

    {
        auto engine1 = std::make_unique<Engine>(wal1.string(), 1);
        auto engine2 = std::make_unique<Engine>(wal2.string(), 2);

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint ep1(bus, 1);
        InMemoryMeshBus::Endpoint ep2(bus, 2);
        auto sync1 = std::make_unique<SyncManager>(ep1, *engine1, 1);
        auto sync2 = std::make_unique<SyncManager>(ep2, *engine2, 2);
        bus.attach(1, sync1.get());
        bus.attach(2, sync2.get());

        // 1. LocalPut on Node 1 + FlushWal
        engine1->put("k", R"({"v":1})");
        engine1->flush();

        // 2. Anti-entropy sync Node 1 -> Node 2 (SendSync + RecvSync) + FlushWal on Node 2
        sync1->send_sync_init(2);
        ASSERT_GT(bus.drain(), 0u);
        ASSERT_EQ(engine2->get("k").get_i64(0, "v"), 1);
        engine2->flush();

        // 3. Partition: LocalDelete on Node 1 + FlushWal + CompactWal
        ASSERT_TRUE(engine1->del("k"));
        engine1->flush();
        ASSERT_TRUE(engine1->compact_wal(24ULL * 3600ULL * 1000ULL));

        // 4. Real WAL Crash & Reopen of Node 1 (CrashAndRecover)
        bus.detach(1);
        sync1.reset();
        engine1.reset();

        engine1 = std::make_unique<Engine>(wal1.string(), 1);
        sync1 = std::make_unique<SyncManager>(ep1, *engine1, 1);
        bus.attach(1, sync1.get());

        // 5. Partition heals: stale Node 2 gossips old ("k", v=1) to recovered Node 1!
        //    Node 1 rejects stale value (no resurrection!) & pushes back tombstone to Node 2.
        sync2->send_sync_init(1);
        ASSERT_GT(bus.drain(), 0u);
        EXPECT_EQ(engine1->get("k").size(), 0u);
        EXPECT_EQ(engine2->get("k").size(), 0u);
        EXPECT_EQ(engine1->get_merkle_root_hash(), engine2->get_merkle_root_hash());

        // 6. FlushWal on Node 2
        engine2->flush();
    }

    dendron::trace::flush();
    dendron::trace::close();
    ASSERT_EQ(dendron::trace::write_errors(), uint64_t{0});
    env_guard.disable();

    const std::filesystem::path specs_dir = std::filesystem::path(MORPHEKV_SOURCE_DIR) / "specs" / "tla";
    const auto report_path = tmp.path / "loop_a_report.json";

    const std::string cmd =
        "python3 " + shell_quote(MORPHEKV_SPECULAR_SCRIPT) +
        " --mode validate-trace"
        " --spec " + shell_quote((specs_dir / "MorphekvSyncWal.tla").string()) +
        " --trace-spec " + shell_quote((specs_dir / "MorphekvSyncWalTrace.tla").string()) +
        " --trace-cfg " + shell_quote((specs_dir / "MorphekvSyncWalTrace.cfg").string()) +
        " --trace " + shell_quote(trace_path.string()) +
        " --expected-actions LocalPut,LocalDelete,FlushWal,CompactWal,CrashAndRecover,SendSync,RecvSync"
        " --tla2tools " + shell_quote(MORPHEKV_TLA2TOOLS_JAR) +
        " --timeout 120"
        " --out-json " + shell_quote(report_path.string());

    CmdResult res = run_cmd(cmd);
    const std::string report = read_text_file(report_path);
    ASSERT_EQ(res.exit_code, 0)
        << "Loop A trace validation failed:\n" << res.output
        << "\nTrace:\n" << read_text_file(trace_path)
        << "\nReport:\n" << report;

    std::string verdict;
    ASSERT_TRUE(extract_json_string(report, "verdict", verdict));
    EXPECT_EQ(verdict, "PASS");

    int64_t trace_len = 0;
    ASSERT_TRUE(extract_json_int(report, "trace_length", trace_len));
    EXPECT_GE(trace_len, 10);

    std::printf("[morphekv-specular] Pillar 3 Loop A Trace Validation PASS: "
                "trace_length=%lld (7/7 actions 100%% coverage)\n",
                static_cast<long long>(trace_len));
#endif
}

// =============================================================================
// Pillar 4 — Direct Regression Tests for Bugs S2-A, S2-B, S2-C + Stress Test
// =============================================================================
TEST(MorphekvSpecularTest, RealRegressionTestsBugsS2A_S2B_S2C) {
    TempDirGuard tmp;
    ASSERT_FALSE(tmp.path.empty());

    // -------------------------------------------------------------------------
    // Bug S2-A (Part 1): Tombstone Non-Resurrection Across WAL Crash Recovery
    // -------------------------------------------------------------------------
    {
        const auto walA = tmp.path / "s2a_crash_a.wal";
        const auto walB = tmp.path / "s2a_crash_b.wal";

        auto engineA = std::make_unique<Engine>(walA.string(), 1);
        auto engineB = std::make_unique<Engine>(walB.string(), 2);

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint epA(bus, 1);
        InMemoryMeshBus::Endpoint epB(bus, 2);
        auto syncA = std::make_unique<SyncManager>(epA, *engineA, 1);
        auto syncB = std::make_unique<SyncManager>(epB, *engineB, 2);
        bus.attach(1, syncA.get());
        bus.attach(2, syncB.get());

        // Node A writes k="v1" and syncs to Node B
        engineA->put("k", R"({"v":"v1"})");
        engineA->flush();
        syncA->send_sync_init(2);
        bus.drain();
        ASSERT_EQ(engineB->get("k").get_str(0, "v"), "v1");

        // Partition: Node A deletes "k" and flushes WAL
        ASSERT_TRUE(engineA->del("k"));
        engineA->flush();
        const uint64_t root_a_before_crash = engineA->get_merkle_root_hash();

        // Destroy & reopen Node A from WAL
        bus.detach(1);
        syncA.reset();
        engineA.reset();

        engineA = std::make_unique<Engine>(walA.string(), 1);
        EXPECT_EQ(engineA->get_merkle_root_hash(), root_a_before_crash);
        auto rec_view = engineA->get_view("k");
        ASSERT_NE(rec_view, nullptr);
        EXPECT_TRUE(rec_view->is_tombstone_);
        EXPECT_TRUE(rec_view->has_hlc_);
        EXPECT_GT(rec_view->hlc_.wall_time, 0);

        syncA = std::make_unique<SyncManager>(epA, *engineA, 1);
        bus.attach(1, syncA.get());

        // Stale Node B gossips ("k", "v1") to recovered Node A
        syncB->send_sync_init(1);
        bus.drain();

        // "k" MUST remain deleted on Node A AND tombstone MUST propagate to Node B!
        EXPECT_EQ(engineA->get("k").size(), 0u);
        EXPECT_EQ(engineB->get("k").size(), 0u);
        EXPECT_EQ(engineA->get_merkle_root_hash(), engineB->get_merkle_root_hash());
    }

    // -------------------------------------------------------------------------
    // Bug S2-A (Part 2): Tombstone & Live Non-TTL Key HLC Preservation Across compact_wal(24h)
    // -------------------------------------------------------------------------
    {
        const auto walA = tmp.path / "s2a_compact_a.wal";
        const auto walB = tmp.path / "s2a_compact_b.wal";

        auto engineA = std::make_unique<Engine>(walA.string(), 1);
        auto engineB = std::make_unique<Engine>(walB.string(), 2);

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint epA(bus, 1);
        InMemoryMeshBus::Endpoint epB(bus, 2);
        auto syncA = std::make_unique<SyncManager>(epA, *engineA, 1);
        auto syncB = std::make_unique<SyncManager>(epB, *engineB, 2);
        bus.attach(1, syncA.get());
        bus.attach(2, syncB.get());

        engineA->put("k_del", R"({"v":"old"})");
        engineA->put("k_live", R"({"v":"v1"})");
        syncA->send_sync_init(2);
        bus.drain();
        ASSERT_EQ(engineB->get("k_del").get_str(0, "v"), "old");
        ASSERT_EQ(engineB->get("k_live").get_str(0, "v"), "v1");

        // Partition: Node A deletes k_del and updates k_live to "v2", then compacts WAL (24h TTL)
        ASSERT_TRUE(engineA->del("k_del"));
        engineA->put("k_live", R"({"v":"v2"})");
        ASSERT_TRUE(engineA->compact_wal(24ULL * 3600ULL * 1000ULL));
        const uint64_t root_a_before_crash = engineA->get_merkle_root_hash();

        // Destroy & reopen Node A from compacted WAL
        bus.detach(1);
        syncA.reset();
        engineA.reset();

        engineA = std::make_unique<Engine>(walA.string(), 1);
        EXPECT_EQ(engineA->get_merkle_root_hash(), root_a_before_crash);
        ASSERT_NE(engineA->get_view("k_live"), nullptr);
        EXPECT_TRUE(engineA->get_view("k_live")->has_hlc_);
        ASSERT_NE(engineA->get_view("k_del"), nullptr);
        EXPECT_TRUE(engineA->get_view("k_del")->is_tombstone_);
        EXPECT_TRUE(engineA->get_view("k_del")->has_hlc_);

        syncA = std::make_unique<SyncManager>(epA, *engineA, 1);
        bus.attach(1, syncA.get());

        // Stale Node B gossips old k_del="old" and k_live="v1" to recovered Node A
        syncB->send_sync_init(1);
        bus.drain();

        EXPECT_EQ(engineA->get("k_del").size(), 0u);
        EXPECT_EQ(engineB->get("k_del").size(), 0u);
        EXPECT_EQ(engineA->get("k_live").get_str(0, "v"), "v2");
        EXPECT_EQ(engineB->get("k_live").get_str(0, "v"), "v2");
        EXPECT_EQ(engineA->get_merkle_root_hash(), engineB->get_merkle_root_hash());
    }

    // -------------------------------------------------------------------------
    // Bug S2-A (Part 3): All 9 Write Paths Persist HLC :meta Across WAL Recovery
    // -------------------------------------------------------------------------
    {
        const auto walP = tmp.path / "s2a_all_paths.wal";
        {
            Engine db(walP.string(), 1);
            db.put("p_put", R"({"v":1})");
            ASSERT_TRUE(db.cas_put("p_cas", R"({"v":2})", 0).ok);
            db.put("p_pi", R"({"cnt":1})");
            db.patch_int("p_pi", "cnt", 42);
            db.put("p_ps", R"({"name":"a"})");
            db.patch_str("p_ps", "name", "b");
            db.put("p_del", R"({"v":9})");
            ASSERT_TRUE(db.del("p_del"));

            morphe::Buffer bp;
            bp.init_object();
            bp.set_str(0, "p_bp", R"({"v":3})");
            db.batch_put(bp);

            // apply_batch_mutations (both puts and dels paths)
            db.put("p_abm_del", R"({"v":99})");
            std::string abm_val = R"({"v":4})";
            std::vector<BatchOp> wops = {
                {WalOp::PUT, "p_abm", abm_val},
                {WalOp::DELETE_, "p_abm_del", ""}
            };
            std::map<size_t, Engine::ShardMutation> sm;
            sm[db.get_routing_shard("p_abm")].puts.emplace_back("p_abm", abm_val);
            sm[db.get_routing_shard("p_abm_del")].dels.emplace_back("p_abm_del");
            db.apply_batch_mutations(wops, std::move(sm));

            // sweep_expired_keys (bounded poll loop — no brittle fixed sleep)
            db.put("p_exp", R"({"v":5})", ADMIN_UID, 10);
            size_t swept_total = 0;
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
            while (swept_total == 0 && std::chrono::steady_clock::now() < deadline) {
                swept_total += db.sweep_expired_keys();
                if (swept_total == 0) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            ASSERT_GE(swept_total, 1u);

            db.flush();
        }
        {
            Engine db(walP.string(), 1);
            for (const char* k : {"p_put", "p_cas", "p_pi", "p_ps", "p_del",
                                  "p_bp", "p_abm", "p_abm_del", "p_exp"}) {
                auto v = db.get_view(k);
                ASSERT_NE(v, nullptr) << "Key missing after WAL recovery: " << k;
                EXPECT_TRUE(v->has_hlc_) << "has_hlc_ lost after WAL recovery for key: " << k;
                EXPECT_GT(v->hlc_.wall_time, 0) << "hlc wall_time zero after WAL recovery for key: " << k;
            }
            EXPECT_TRUE(db.get_view("p_del")->is_tombstone_);
            EXPECT_TRUE(db.get_view("p_abm_del")->is_tombstone_);
            EXPECT_TRUE(db.get_view("p_exp")->is_tombstone_);
            EXPECT_EQ(db.get("p_pi").get_i64(0, "cnt"), 42);
            EXPECT_EQ(db.get("p_ps").get_str(0, "name"), "b");
        }
    }

    // -------------------------------------------------------------------------
    // Bug S2-B: HLC Clock Non-Regression Across WAL Crash Recovery (Future Skew)
    // -------------------------------------------------------------------------
    {
        const auto walB = tmp.path / "s2b_skew.wal";
        const int64_t future_wall = physical_time_us() + 10'000'000LL; // +10 seconds ahead
        const Timestamp future_ts{future_wall, 7, 2};
        {
            Engine db(walB.string(), 1);
            Mutation m;
            m.key = "skew_k";
            std::string body = R"({"v":"from_future"})";
            m.value.assign(body.begin(), body.end());
            m.timestamp = future_ts;
            m.is_delete = false;
            ASSERT_TRUE(db.apply_mutation(m));
            db.flush();
        }
        {
            Engine db(walB.string(), 1);
            db.put("after_recover", R"({"v":"post_crash"})");
            auto after_view = db.get_view("after_recover");
            ASSERT_NE(after_view, nullptr);
            ASSERT_TRUE(after_view->has_hlc_);
            EXPECT_GT(after_view->hlc_, future_ts)
                << "HLC regressed after WAL recovery! recovered=("
                << future_ts.wall_time << "," << future_ts.logical << ") next=("
                << after_view->hlc_.wall_time << "," << after_view->hlc_.logical << ")";
        }
    }

    // -------------------------------------------------------------------------
    // Bug S2-C: Fail-Closed SyncManager::on_put_val Against Malformed :meta
    // -------------------------------------------------------------------------
    {
        const auto walC = tmp.path / "s2c_fail_closed.wal";
        Engine db(walC.string(), 1);
        db.put("protected", R"({"v":"good"})");

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint ep(bus, 1);
        SyncManager sync(ep, db, 1);

        const std::string key = "protected";
        const std::string bad_val = R"({"v":"corrupt"})";

        auto send_raw_put_val = [&](const uint8_t* meta_ptr, size_t meta_len) {
            std::vector<uint8_t> frame(9 + key.size() + meta_len + bad_val.size());
            const int64_t n = morphekv_sync_encode_put_val(
                2,
                as_slice(key),
                as_slice(meta_ptr, meta_len),
                as_slice(bad_val),
                as_mut_slice(frame.data(), frame.size()));
            ASSERT_GT(n, 0);
            frame.resize(static_cast<size_t>(n));
            sync.handle_message(2, morphe::Buffer(std::move(frame)));
        };

        // (a) Empty metadata
        send_raw_put_val(nullptr, 0);
        EXPECT_EQ(db.get("protected").get_str(0, "v"), "good");

        // (b) Truncated metadata (< node_size)
        const uint8_t tiny[4] = {1, 2, 3, 4};
        send_raw_put_val(tiny, sizeof(tiny));
        EXPECT_EQ(db.get("protected").get_str(0, "v"), "good");

        // (c) Valid Morphe object metadata WITHOUT "ts" field (even on absent key!)
        morphe::Buffer no_ts_meta;
        no_ts_meta.init_object();
        no_ts_meta.set_i64(0, "l", 99);
        no_ts_meta.set_i64(0, "n", 2);
        {
            const std::string abs_key = "should_not_exist";
            std::vector<uint8_t> frame(9 + abs_key.size() + no_ts_meta.size() + bad_val.size());
            const int64_t n = morphekv_sync_encode_put_val(
                2,
                as_slice(abs_key),
                as_slice(no_ts_meta.data(), no_ts_meta.size()),
                as_slice(bad_val),
                as_mut_slice(frame.data(), frame.size()));
            ASSERT_GT(n, 0);
            frame.resize(static_cast<size_t>(n));
            sync.handle_message(2, morphe::Buffer(std::move(frame)));
            EXPECT_EQ(db.get(abs_key).size(), 0u);
        }

        // (d) SYNC_PUT_VAL targeting a ":meta" key MUST be rejected fail-closed!
        {
            morphe::Buffer good_meta;
            good_meta.init_object();
            good_meta.set_i64(0, "ts", physical_time_us() + 1'000'000LL);
            good_meta.set_i64(0, "l", 1);
            good_meta.set_i64(0, "n", 2);
            const std::string meta_target = "protected:meta";
            std::vector<uint8_t> frame(9 + meta_target.size() + good_meta.size() + bad_val.size());
            const int64_t n = morphekv_sync_encode_put_val(
                2,
                as_slice(meta_target),
                as_slice(good_meta.data(), good_meta.size()),
                as_slice(bad_val),
                as_mut_slice(frame.data(), frame.size()));
            ASSERT_GT(n, 0);
            frame.resize(static_cast<size_t>(n));
            sync.handle_message(2, morphe::Buffer(std::move(frame)));
            EXPECT_EQ(db.get("protected").get_str(0, "v"), "good");
            // Verify no direct "protected:meta" B+Tree entry corrupted the Merkle tree
            auto meta_view = db.get_view("protected:meta");
            ASSERT_NE(meta_view, nullptr);
            EXPECT_EQ(meta_view->buf_.get_i64(0, "n"), 1);
        }

        // (e) Crafted 13-byte SYNC_REP_BUCKET with count=0xFFFFFFFF MUST NOT OOM or throw!
        {
            std::vector<uint8_t> dos_frame(13, 0);
            const int64_t pos = morphekv_sync_encode_rep_bucket_header(
                2, 0u, 0xFFFFFFFFu, as_mut_slice(dos_frame.data(), dos_frame.size()));
            ASSERT_EQ(pos, 13);
            EXPECT_NO_THROW(sync.handle_message(2, morphe::Buffer(std::move(dos_frame))));
        }
    }

    // -------------------------------------------------------------------------
    // Regression: Expired-but-unswept TTL key MUST NOT replicate empty payload,
    // and :meta tombstone recovery over a live TTL key MUST clear expires_at_us_.
    // -------------------------------------------------------------------------
    {
        const auto walSrc = tmp.path / "ttl_sync_src.wal";
        const auto walDst = tmp.path / "ttl_sync_dst.wal";
        Engine src(walSrc.string(), 1);
        Engine dst(walDst.string(), 2);

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint epS(bus, 1);
        InMemoryMeshBus::Endpoint epD(bus, 2);
        SyncManager syncS(epS, src, 1);
        SyncManager syncD(epD, dst, 2);
        bus.attach(1, &syncS);
        bus.attach(2, &syncD);

        src.put("ephemeral", R"({"v":"short"})", ADMIN_UID, 10);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
        while (src.get_view("ephemeral") != nullptr && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        ASSERT_EQ(src.get_view("ephemeral"), nullptr);

        // Even if peer asks directly via SYNC_GET_VAL for the expired-but-unswept key,
        // src MUST NOT send an empty-payload live SYNC_PUT_VAL!
        std::vector<uint8_t> get_frame(5 + std::string("ephemeral").size());
        const int64_t gn = morphekv_sync_encode_get_val(
            2, as_slice("ephemeral"), as_mut_slice(get_frame.data(), get_frame.size()));
        ASSERT_GT(gn, 0);
        get_frame.resize(static_cast<size_t>(gn));
        syncS.handle_message(2, morphe::Buffer(std::move(get_frame)));
        bus.drain();
        EXPECT_EQ(dst.get_view("ephemeral"), nullptr);

        // :meta tombstone applied directly over an existing live TTL key MUST clear expires_at_us_
        const auto walTombTtl = tmp.path / "tomb_over_ttl.wal";
        Engine tt(walTombTtl.string(), 1);
        tt.put("ttl_key", R"({"v":"live"})", ADMIN_UID, 10);
        auto live_v = tt.get_view("ttl_key");
        ASSERT_NE(live_v, nullptr);
        ASSERT_GT(live_v->expires_at_us_, 0);

        morphe::Buffer tomb_meta;
        tomb_meta.init_object();
        tomb_meta.set_i64(0, "ts", physical_time_us() + 5000LL);
        tomb_meta.set_i64(0, "l", 1);
        tomb_meta.set_i64(0, "n", 1);
        tomb_meta.set_bool(0, "tombstone", true);
        tt.apply_put("ttl_key:meta",
                     std::string_view(reinterpret_cast<const char*>(tomb_meta.data()), tomb_meta.size()));
        auto tomb_v = tt.get_view("ttl_key");
        ASSERT_NE(tomb_v, nullptr);
        EXPECT_TRUE(tomb_v->is_tombstone_);
        EXPECT_EQ(tomb_v->expires_at_us_, 0);
    }

    // -------------------------------------------------------------------------
    // Regression: SPECULAR_TRACE_PROTOCOL isolation (0 events for unset / other protocol)
    // -------------------------------------------------------------------------
#ifdef MORPHEKV_HAS_TRACE_SINK
    {
        SpecularEnvGuard iso_guard;
        const auto iso_wal = tmp.path / "iso.wal";
        const auto iso_trace_unset = tmp.path / "iso_unset.ndjson";
        const auto iso_trace_other = tmp.path / "iso_other.ndjson";

        iso_guard.enable(iso_trace_unset.string(), "");
        {
            Engine db(iso_wal.string(), 1);
            db.put("iso_k", R"({"v":1})");
            db.flush();
        }
        dendron::trace::flush();
        dendron::trace::close();
        EXPECT_TRUE(!std::filesystem::exists(iso_trace_unset) ||
                    std::filesystem::file_size(iso_trace_unset) == 0u);

        iso_guard.enable(iso_trace_other.string(), "OtherProtocol");
        {
            Engine db(iso_wal.string(), 1);
            db.del("iso_k");
            db.flush();
        }
        dendron::trace::flush();
        dendron::trace::close();
        EXPECT_TRUE(!std::filesystem::exists(iso_trace_other) ||
                    std::filesystem::file_size(iso_trace_other) == 0u);
        iso_guard.disable();
    }
#endif

    // -------------------------------------------------------------------------
    // Multi-Threaded / Multi-Round Crash + Sync + Compaction Convergence Stress
    // -------------------------------------------------------------------------
    {
        const auto wal1 = tmp.path / "stress_1.wal";
        const auto wal2 = tmp.path / "stress_2.wal";

        auto e1 = std::make_unique<Engine>(wal1.string(), 1);
        auto e2 = std::make_unique<Engine>(wal2.string(), 2);

        InMemoryMeshBus bus;
        InMemoryMeshBus::Endpoint ep1(bus, 1);
        InMemoryMeshBus::Endpoint ep2(bus, 2);
        auto s1 = std::make_unique<SyncManager>(ep1, *e1, 1);
        auto s2 = std::make_unique<SyncManager>(ep2, *e2, 2);
        bus.attach(1, s1.get());
        bus.attach(2, s2.get());

        constexpr int kKeys = 32;
        for (int round = 0; round < 3; ++round) {
            std::vector<std::thread> threads;
            for (int t = 0; t < 4; ++t) {
                threads.emplace_back([&, t, round]() {
                    Engine* target = (t % 2 == 0) ? e1.get() : e2.get();
                    for (int i = 0; i < 16; ++i) {
                        const int kid = (t * 7 + i + round * 3) % kKeys;
                        const std::string k = "stress:k:" + std::to_string(kid);
                        if ((i + round + t) % 5 == 0) {
                            target->del(k);
                        } else {
                            target->put(k, R"({"r":)" + std::to_string(round) +
                                           R"(,"t":)" + std::to_string(t) +
                                           R"(,"i":)" + std::to_string(i) + "}");
                        }
                    }
                });
            }
            for (auto& th : threads) th.join();

            e1->flush();
            e2->flush();
            if (round == 1) {
                ASSERT_TRUE(e1->compact_wal(24ULL * 3600ULL * 1000ULL));
            }

            // Simulate crash & reopen of Node 1 from WAL before anti-entropy heals partition!
            bus.detach(1);
            s1.reset();
            e1.reset();
            e1 = std::make_unique<Engine>(wal1.string(), 1);
            s1 = std::make_unique<SyncManager>(ep1, *e1, 1);
            bus.attach(1, s1.get());

            // Bidirectional anti-entropy sync
            s1->send_sync_init(2);
            bus.drain();
            s2->send_sync_init(1);
            bus.drain();

            EXPECT_EQ(e1->get_merkle_root_hash(), e2->get_merkle_root_hash())
                << "Merkle roots diverged after round " << round;

            for (int kid = 0; kid < kKeys; ++kid) {
                const std::string k = "stress:k:" + std::to_string(kid);
                auto v1 = e1->get(k);
                auto v2 = e2->get(k);
                EXPECT_EQ(v1.size(), v2.size()) << "Size mismatch for " << k << " round " << round;
                if (v1.size() > 0 && v2.size() > 0) {
                    EXPECT_EQ(std::memcmp(v1.data(), v2.data(), v1.size()), 0)
                        << "Content mismatch for " << k << " round " << round;
                }
            }
        }
    }
}
