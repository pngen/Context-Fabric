#include "test_harness.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include "context_fabric/api/context_fabric.h"
#include "context_fabric/authority/client.h"
#include "context_fabric/authority/coordinator.h"
#include "context_fabric/authority/coordinator_store.h"
#include "context_fabric/core/integrity.h"
#include "context_fabric/core/prng.h"
#include "context_fabric/core/version.h"
#include "context_fabric/runtime/node_runtime.h"

using namespace ctf;

namespace fs = std::filesystem;

namespace {

struct TestCoordinator {
    std::string store_path;
    Telemetry telemetry;
    Coordinator coord;

    explicit TestCoordinator(const std::function<void(Coordinator::Config&)>& adjust = {})
        : store_path(make_store()), coord(adjusted(make_cfg(store_path), adjust), telemetry) {
        telemetry.set_stderr_enabled(false);
        if (!coord.start()) throw CfError(ErrKind::Internal, "coordinator start failed");
    }
    ~TestCoordinator() {
        coord.shutdown();
        std::error_code ec;
        fs::remove(store_path, ec);
    }

    static Coordinator::Config adjusted(Coordinator::Config cfg,
                                        const std::function<void(Coordinator::Config&)>& adjust) {
        if (adjust) adjust(cfg);
        return cfg;
    }
    static std::string make_store() {
        return (fs::temp_directory_path() / ("ctf-coord-" + ObjectId::random().to_hex())).string() + ".store";
    }
    static Coordinator::Config make_cfg(const std::string& store) {
        Coordinator::Config cfg;
        cfg.bind_host = "127.0.0.1";
        cfg.control_port = 0;
        cfg.store_path = store;
        cfg.telemetry_path = "";
        cfg.heartbeat_interval_ms = 500;
        cfg.session_timeout_ms = 3000;
        cfg.lease_default_ms = 2000;
        cfg.op_timeout_ms = 20000;
        cfg.create_timeout_ms = 10000;
        cfg.driver_threads = 4;
        return cfg;
    }
    [[nodiscard]] uint16_t port() const { return coord.bound_port(); }
};

struct TestNode {
    std::string root;
    Telemetry telemetry;
    NodeRuntime node;

    TestNode(const std::string& name, uint16_t coord_port, uint64_t host_cap, bool persistent)
        : root(make_root(name)), node(make_cfg(name, coord_port, host_cap, persistent, root), telemetry) {
        telemetry.set_stderr_enabled(false);
        if (!node.start()) throw CfError(ErrKind::Internal, "node start failed");
    }
    ~TestNode() {
        node.shutdown();
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    static std::string make_root(const std::string& name) {
        auto r = (fs::temp_directory_path() / ("ctf-node-" + name + "-" + ObjectId::random().to_hex())).string();
        fs::create_directories(r);
        return r;
    }
    static NodeConfig make_cfg(const std::string& name, uint16_t coord_port, uint64_t host_cap,
                               bool persistent, const std::string& root) {
        NodeConfig cfg;
        cfg.node_id = NodeId::deterministic(name);
        cfg.label = name;
        cfg.coord_host = "127.0.0.1";
        cfg.coord_port = coord_port;
        cfg.host_capacity = host_cap;
        if (persistent) {
            cfg.store_root = root;
            cfg.persistent_capacity = 256ull * 1024 * 1024;
        }
        cfg.heartbeat_interval_ms = 500;
        cfg.transfer_workers = 4;
        return cfg;
    }
};

ContextMetadata md_with(uint64_t bytes) {
    ContextMetadata md;
    md.namespace_id = "test";
    md.semantic_class = SemanticClass::KvCache;
    md.byte_size = bytes;
    md.logical_size = bytes;
    md.sharing = SharingPolicy::NamespaceShared;
    md.persistence = PersistencePolicy::Persistent;
    md.recompute_seconds = 5.0;
    md.model_id = "test-model";
    md.architecture_namespace = "test";
    md.compatibility_fingerprint = md.compute_compatibility_fingerprint();
    return md;
}

template <typename F>
bool wait_until(F&& f, uint64_t timeout_ms, uint64_t step_ms = 50) {
    uint64_t waited = 0;
    while (waited < timeout_ms) {
        if (f()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
        waited += step_ms;
    }
    return f();
}

// A node the coordinator believes is online but which never completes a
// transfer: its data plane accepts a connection and hangs up without
// acknowledging anything, and it never reports a result. An operation that
// targets it stays in flight until this node's control session closes, which
// makes the coordinator's handling of a disconnect during an in-flight
// operation deterministic to test.
struct SilentNode {
    std::string name;
    Socket data_listener;
    uint16_t data_port = 0;
    std::atomic<bool> accepting{true};
    std::thread acceptor;
    ClientSession control;

    SilentNode(const std::string& node_name, uint16_t coord_port) : name(node_name) {
        if (!data_listener.listen("127.0.0.1", 0, data_port)) {
            throw CfError(ErrKind::Internal, "silent node data listener failed");
        }
        acceptor = std::thread([this] {
            while (accepting.load()) {
                Socket peer = data_listener.accept(50);
                peer.close();
            }
        });
        try {
            if (!control.connect("127.0.0.1", coord_port, 5000)) {
                throw CfError(ErrKind::Internal, "silent node control connect failed");
            }
            control.hello();
            NodeRegisterReq reg;
            reg.node_id = id();
            reg.label = name;
            reg.addr.host = "127.0.0.1";
            reg.addr.port = data_port;
            reg.capabilities = kCapHostMemory;
            reg.max_host_bytes = 64ull * 1024 * 1024;
            Writer w;
            serialize_node_register(w, reg);
            std::vector<uint8_t> payload;
            control.call(kMsgNodeRegister, kMsgNodeRegisterResp, w.data(), payload);
            Reader r(payload.data(), payload.size());
            if (deserialize_node_register_resp(r).result.failed()) {
                throw CfError(ErrKind::Internal, "silent node registration failed");
            }
        } catch (...) {
            stop_acceptor();
            throw;
        }
    }
    ~SilentNode() {
        disconnect();
        stop_acceptor();
    }

    [[nodiscard]] uint64_t id() const { return NodeId::deterministic(name).value(); }
    void disconnect() { control.close(); }
    void stop_acceptor() {
        accepting.store(false);
        if (acceptor.joinable()) acceptor.join();
    }
};

// Runs one blocking replicate request on its own control connection and
// always joins, so a failed check can never leave a joinable thread behind.
struct BlockedReplicate {
    std::atomic<bool> failed{false};
    std::thread thread;

    BlockedReplicate(uint16_t coord_port, const ObjectId& id, uint64_t target) {
        thread = std::thread([this, coord_port, id, target] {
            try {
                ContextFabric blocked;
                if (!blocked.connect("127.0.0.1", coord_port, 5000)) {
                    failed.store(true);
                    return;
                }
                blocked.replicate(id, target);
            } catch (const std::exception&) {
                failed.store(true);
            }
        });
    }
    ~BlockedReplicate() { join(); }
    void join() {
        if (thread.joinable()) thread.join();
    }
};

// A node driven by the test: it registers, acknowledges every data block it
// is sent, and reports a result only when the test says so.
struct ScriptedNode {
    std::string name;
    Socket data_listener;
    uint16_t data_port = 0;
    std::atomic<bool> accepting{true};
    std::thread acceptor;
    Socket control;
    uint64_t next_request = 1;

    ScriptedNode(const std::string& node_name, uint16_t coord_port, uint32_t caps = kCapHostMemory)
        : name(node_name) {
        if (!data_listener.listen("127.0.0.1", 0, data_port)) {
            throw CfError(ErrKind::Internal, "scripted node data listener failed");
        }
        acceptor = std::thread([this] { serve_data(); });
        try {
            if (!control.connect("127.0.0.1", coord_port, 5000)) {
                throw CfError(ErrKind::Internal, "scripted node control connect failed");
            }
            HelloReq hello;
            hello.protocol_version = kProtocolVersion;
            hello.client_name = name;
            Writer h;
            serialize_hello(h, hello);
            send(kMsgHello, h.data());
            (void)expect(kMsgHelloResp, 5000);
            NodeRegisterReq reg;
            reg.node_id = id();
            reg.label = name;
            reg.addr.host = "127.0.0.1";
            reg.addr.port = data_port;
            reg.capabilities = caps;
            reg.max_host_bytes = 64ull * 1024 * 1024;
            reg.max_accelerator_bytes = (caps & kCapAccelerator) != 0 ? 64ull * 1024 * 1024 : 0;
            Writer w;
            serialize_node_register(w, reg);
            send(kMsgNodeRegister, w.data());
            (void)expect(kMsgNodeRegisterResp, 5000);
        } catch (...) {
            stop();
            throw;
        }
    }
    ~ScriptedNode() { stop(); }

    [[nodiscard]] uint64_t id() const { return NodeId::deterministic(name).value(); }
    void send(MessageType type, const std::vector<uint8_t>& payload) {
        send_frame(control, type, next_request++, id(), payload, 5000);
    }
    // The payload of the next frame of the given type; other frames are skipped.
    std::vector<uint8_t> expect(MessageType type, uint64_t timeout_ms) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        for (;;) {
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now());
            if (left.count() <= 0) throw CfError(ErrKind::Timeout, "expected frame did not arrive");
            std::vector<uint8_t> payload;
            if (recv_frame(control, payload, static_cast<uint64_t>(left.count())).type == type) return payload;
        }
    }
    bool receives(MessageType type, const ObjectId& object, uint64_t timeout_ms) {
        try {
            const auto payload = expect(type, timeout_ms);
            Reader r(payload.data(), payload.size());
            return type == kMsgInstructAbort ? deserialize_instruct_abort(r).object_id == object
                                             : deserialize_instruct_dispose(r).object_id == object;
        } catch (const CfError&) {
            return false;
        }
    }
    InstructRecvReq expect_recv(uint64_t timeout_ms = 5000) {
        const auto payload = expect(kMsgInstructRecv, timeout_ms);
        Reader r(payload.data(), payload.size());
        return deserialize_instruct_recv(r);
    }
    InstructVerifyReq expect_verify(uint64_t timeout_ms = 5000) {
        const auto payload = expect(kMsgInstructVerify, timeout_ms);
        Reader r(payload.data(), payload.size());
        return deserialize_instruct_verify(r);
    }
    void answer(const InstructVerifyReq& asked, const RpcResult& result) {
        DataResultMsg msg;
        msg.op_token = asked.op_token;
        msg.object_id = asked.object_id;
        msg.generation = asked.generation;
        msg.result = result;
        if (result.ok) {
            msg.bytes_moved = asked.byte_size;
            msg.crc32c = asked.crc32c;
            msg.sha = asked.sha;
        }
        Writer w;
        serialize_data_result(w, msg);
        send(kMsgDataResult, w.data());
    }
    void report_ok(const InstructRecvReq& instr) {
        DataResultMsg msg;
        msg.op_token = instr.op_token;
        msg.object_id = instr.object_id;
        msg.generation = instr.generation;
        msg.result = RpcResult::success();
        msg.bytes_moved = instr.byte_size;
        msg.crc32c = instr.crc32c;
        msg.sha = instr.sha;
        Writer w;
        serialize_data_result(w, msg);
        send(kMsgDataResult, w.data());
    }
    void serve_data() {
        while (accepting.load()) {
            Socket peer = data_listener.accept(50);
            if (!peer.valid()) continue;
            try {
                for (;;) {
                    std::vector<uint8_t> payload;
                    (void)recv_frame(peer, payload, 5000);
                    Reader r(payload.data(), payload.size());
                    const DataBlockMsg block = deserialize_data_block(r);
                    DataBlockAckMsg ack;
                    ack.op_token = block.op_token;
                    ack.object_id = block.object_id;
                    ack.generation = block.generation;
                    ack.seq = block.seq;
                    ack.result = RpcResult::success();
                    Writer w;
                    serialize_data_block_ack(w, ack);
                    send_frame(peer, kMsgDataBlockAck, 1, id(), w.data(), 5000);
                }
            } catch (const CfError&) {
                // The sender finished or went away.
            }
        }
    }
    void stop() {
        accepting.store(false);
        if (acceptor.joinable()) acceptor.join();
        control.shutdown_both();
        control.close();
    }
};

// The error kind of a call that is expected to fail, or None.
template <typename F>
ErrKind kind_of(F&& call) {
    try {
        call();
        return ErrKind::None;
    } catch (const CfError& e) {
        return e.kind();
    }
}

uint64_t elapsed_ms(std::chrono::steady_clock::time_point since) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - since)
                                     .count());
}

bool lists_node(const std::vector<uint64_t>& nodes, uint64_t node) {
    return std::find(nodes.begin(), nodes.end(), node) != nodes.end();
}

uint32_t lifecycle_of(ContextFabric& cf, const ObjectId& id) {
    return cf.inspect(id).lifecycle;
}

constexpr uint32_t kAvailable = static_cast<uint32_t>(LifecycleState::Available);

}  // namespace

CF_TEST(authority_three_node_fabric_roundtrip) {
    TestCoordinator tc;
    TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("node-b", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nc("node-c", tc.port(), 64ull * 1024 * 1024, true);

    // Wait for all three nodes to register.
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 3; }, 10000));

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));

    uint64_t node_a = NodeId::deterministic("node-a").value();
    uint64_t node_b = NodeId::deterministic("node-b").value();
    uint64_t node_c = NodeId::deterministic("node-c").value();

    // Create an object on node-a and upload real bytes.
    auto md = md_with(1024 * 1024);
    auto content = generate_content(100, 1, 1024 * 1024);
    ObjectId id = cf.create_object(md, node_a, content);
    CF_CHECK(id.valid());

    // Inspect: authoritative on node-a, generation 1, available.
    auto ir = cf.inspect(id);
    CF_CHECK(ir.has == 1);
    CF_CHECK(ir.authoritative_node == node_a);
    CF_CHECK(ir.generation.value() == 1);
    CF_CHECK(ir.lifecycle == static_cast<uint32_t>(LifecycleState::Available));

    // Verify integrity at the authoritative node.
    auto vr = cf.verify(id, node_a, true);
    CF_CHECK(vr.ok);
    CF_CHECK(vr.bytes == content.size());

    // Replicate to node-b.
    auto rep = cf.replicate(id, node_b);
    CF_CHECK(rep.node_id == node_b);
    auto vr2 = cf.verify(id, node_b, true);
    CF_CHECK(vr2.ok);
    auto ir2 = cf.inspect(id);
    CF_CHECK(std::find(ir2.replica_nodes.begin(), ir2.replica_nodes.end(), node_b) != ir2.replica_nodes.end());

    // Duplicate replicate must be rejected (already present).
    CF_CHECK_THROWS(cf.replicate(id, node_b), ErrKind::AlreadyExists);

    // Migrate to node-c (keep source).
    auto mig = cf.migrate(id, node_c, StorageDomain::HostMemory, true);
    CF_CHECK(mig.node_id == node_c);
    auto ir3 = cf.inspect(id);
    CF_CHECK(ir3.authoritative_node == node_c);
    CF_CHECK(std::find(ir3.replica_nodes.begin(), ir3.replica_nodes.end(), node_a) != ir3.replica_nodes.end());
    CF_CHECK(ir3.lease_generation >= ir2.lease_generation + 1);

    // Verify at the new authoritative node.
    auto vr3 = cf.verify(id, node_c, true);
    CF_CHECK(vr3.ok);

    // Persist on node-c (node-c has persistent storage).
    uint64_t pnode = cf.persist(id, node_c);
    CF_CHECK(pnode == node_c);
    auto ir4 = cf.inspect(id);
    CF_CHECK(std::find(ir4.persistent_nodes.begin(), ir4.persistent_nodes.end(), node_c) !=
             ir4.persistent_nodes.end());

    // Restore to node-a.
    auto res = cf.restore(id, node_a);
    CF_CHECK(res.node_id == node_a);
    auto ir5 = cf.inspect(id);
    CF_CHECK(ir5.authoritative_node == node_a);
    CF_CHECK(ir5.lifecycle == static_cast<uint32_t>(LifecycleState::Available));

    // Lineage survives movement.
    auto lin = cf.lineage(id);
    CF_CHECK(!lin.lineage.empty());
    CF_CHECK(lin.lineage[0].object == id);
    CF_CHECK(lin.lineage[0].generation == Generation::first());

    // Delete.
    cf.remove(id);
    auto ir_after = cf.inspect(id);
    CF_CHECK(ir_after.has == 0);
    CF_CHECK(wait_until([&] {
        return !na.node.objects().has_copy(id, Generation::first()) &&
               !nb.node.objects().has_copy(id, Generation::first()) &&
               !nc.node.objects().has_copy(id, Generation::first());
    }, 5000));
    CF_CHECK(!nc.node.persistent()->contains(id, Generation::first()));
}

CF_TEST(authority_leases_conflict_and_stale) {
    TestCoordinator tc;
    TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("node-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    uint64_t node_a = NodeId::deterministic("node-a").value();
    uint64_t node_b = NodeId::deterministic("node-b").value();

    auto md = md_with(4096);
    ObjectId id = cf.create_object(md, node_a, generate_content(1, 1, 4096));
    CF_REQUIRE(id.valid());

    // Acquire a write lease on node-a.
    Lease wl = cf.acquire_write_lease(id, node_a, 10000);
    CF_CHECK(wl.lease_id != 0);
    CF_CHECK(wl.mode == LeaseMode::Write);

    // A second write lease must conflict.
    CF_CHECK_THROWS(cf.acquire_write_lease(id, node_b, 10000), ErrKind::Conflict);
    // A read lease while write-held must conflict.
    CF_CHECK_THROWS(cf.acquire_read_lease(id, node_b, 10000), ErrKind::Conflict);

    // Release the write lease.
    cf.release_lease(id, node_a, wl.lease_id);
    // Now a read lease works.
    Lease rl = cf.acquire_read_lease(id, node_b, 10000);
    CF_CHECK(rl.mode == LeaseMode::Read);
    // Write lease while read-held conflicts.
    CF_CHECK_THROWS(cf.acquire_write_lease(id, node_a, 10000), ErrKind::Conflict);
    cf.release_lease(id, node_b, rl.lease_id);

    // Releasing a nonexistent lease is a typed error.
    CF_CHECK_THROWS(cf.release_lease(id, node_a, 999999), ErrKind::NotFound);
}

CF_TEST(authority_write_generation_advances) {
    TestCoordinator tc;
    TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("node-b", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nc("node-c", tc.port(), 64ull * 1024 * 1024, true);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 3; }, 10000));

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    uint64_t node_a = NodeId::deterministic("node-a").value();
    uint64_t node_b = NodeId::deterministic("node-b").value();
    uint64_t node_c = NodeId::deterministic("node-c").value();

    auto md = md_with(4096);
    ObjectId id = cf.create_object(md, node_a, generate_content(1, 1, 4096));
    CF_CHECK(cf.replicate(id, node_b).node_id == node_b);
    CF_CHECK(cf.persist(id, node_c) == node_c);

    Lease wl = cf.acquire_write_lease(id, node_a, 10000);
    auto new_content = generate_content(2, 2, 8192);
    Generation g2 = cf.write_generation(id, wl, new_content);
    CF_CHECK(g2.value() == 2);

    auto ir = cf.inspect(id);
    CF_CHECK(ir.generation.value() == 2);
    auto vr = cf.verify(id, node_a, true);
    CF_CHECK(vr.ok);
    CF_CHECK(vr.bytes == new_content.size());
    CF_CHECK(wait_until([&] {
        return !na.node.objects().has_copy(id, Generation::first()) &&
               !nb.node.objects().has_copy(id, Generation::first()) &&
               !nc.node.objects().has_copy(id, Generation::first());
    }, 5000));
    CF_CHECK(na.node.objects().has_copy(id, g2));
    CF_CHECK(!nc.node.persistent()->contains(id, Generation::first()));

    // Writing with a wrong expected generation is rejected (conflict).
    CF_CHECK_THROWS(cf.write_generation(id, wl, generate_content(3, 3, 100)), ErrKind::Conflict);
    // Writing with a bogus lease id is rejected as stale.
    Lease bogus = wl;
    bogus.lease_id = wl.lease_id + 999;
    CF_CHECK_THROWS(cf.write_generation(id, bogus, generate_content(3, 3, 100)), ErrKind::StaleLease);
}

CF_TEST(authority_lifetime_expiry_revokes_authority_and_disposes_reachable_copies) {
    TestCoordinator tc;
    TestNode na("expiry-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("expiry-b", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nc("expiry-c", tc.port(), 64ull * 1024 * 1024, true);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 3; }, 10000));

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("expiry-a").value();
    const uint64_t node_b = NodeId::deterministic("expiry-b").value();
    const uint64_t node_c = NodeId::deterministic("expiry-c").value();
    ContextMetadata md = md_with(4096);
    md.lifetime_seconds = 2;
    const ObjectId id = cf.create_object(md, node_a, generate_content(21, 22, 4096));
    CF_CHECK(cf.replicate(id, node_b).node_id == node_b);
    CF_CHECK(cf.persist(id, node_c) == node_c);

    CF_REQUIRE(wait_until([&] {
        return cf.inspect(id).lifecycle == static_cast<uint32_t>(LifecycleState::Expired);
    }, 7000));
    const auto expired = cf.inspect(id);
    CF_CHECK(expired.authoritative_node == 0);
    CF_CHECK(expired.authoritative_generation == 0);
    CF_CHECK(expired.authoritative_domain == static_cast<uint32_t>(StorageDomain::Unknown));
    CF_CHECK(expired.replica_nodes.empty());
    CF_CHECK(expired.persistent_nodes.empty());
    CF_CHECK_THROWS(cf.acquire_read_lease(id, node_a, 1000), ErrKind::State);
    CF_CHECK(wait_until([&] {
        return !na.node.objects().has_copy(id, Generation::first()) &&
               !nb.node.objects().has_copy(id, Generation::first()) &&
               !nc.node.objects().has_copy(id, Generation::first());
    }, 5000));
    CF_CHECK(!nc.node.persistent()->contains(id, Generation::first()));
}

CF_TEST(authority_retry_idempotent) {
    TestCoordinator tc;
    TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));

    ClientSession c;
    CF_REQUIRE(c.connect("127.0.0.1", tc.port(), 5000));
    c.hello();

    // Create with a fixed request id, then replay the same request id.
    ObjectCreateReq req;
    req.metadata = md_with(4096);
    req.owner_node = NodeId::deterministic("node-a").value();
    req.derivation_op = "idem";
    Writer w;
    serialize_object_create(w, req);
    std::vector<uint8_t> p1, p2;
    uint64_t rid = c.next_request_id();
    c.send_request_with_id(kMsgObjectCreate, kMsgObjectCreateResp, w.data(), p1, rid);
    c.send_request_with_id(kMsgObjectCreate, kMsgObjectCreateResp, w.data(), p2, rid);
    // Both responses must be identical (idempotent), object created once.
    CF_CHECK(p1 == p2);
    Reader r1(p1.data(), p1.size());
    ObjectCreateResp resp1 = deserialize_object_create_resp(r1);
    CF_CHECK(resp1.result.ok);
auto list = c.list("");
    uint64_t count = 0;
    for (const auto& oid : list.ids) {
        if (oid == resp1.object_id) ++count;
    }
    CF_CHECK(count == 1);
}

CF_TEST(authority_node_disconnect_recovery) {
    TestCoordinator tc;
    TestNode nb("node-b", tc.port(), 64ull * 1024 * 1024, false);
    ObjectId id;
    {
        TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
        CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));

        ContextFabric cf;
        CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
        uint64_t node_a = NodeId::deterministic("node-a").value();
        uint64_t node_b = NodeId::deterministic("node-b").value();

        auto md = md_with(8192);
        id = cf.create_object(md, node_a, generate_content(5, 5, 8192));
        // Replicate to node-b so a live replica exists at disconnect time.
        cf.replicate(id, node_b);
        // Wait for the replica to be committed.
        CF_REQUIRE(wait_until([&] {
            auto ir = cf.inspect(id);
            return std::find(ir.replica_nodes.begin(), ir.replica_nodes.end(), node_b) != ir.replica_nodes.end();
        }, 10000));
    }
    // node-a died; node-b holds a validated replica of the authoritative
    // generation, so authority must be deterministically promoted to node-b.
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    auto ir = cf.inspect(id);
    CF_REQUIRE(ir.authoritative_node == NodeId::deterministic("node-b").value());
    CF_REQUIRE(ir.lifecycle == static_cast<uint32_t>(LifecycleState::Available));
    // The promoted authority must still verify on the live node-b.
    auto vr = cf.verify(id, NodeId::deterministic("node-b").value(), true);
    CF_CHECK(vr.ok);
}

CF_TEST(authority_placement_and_decision_queries) {
    TestCoordinator tc;
    TestNode na("node-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("node-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    uint64_t node_a = NodeId::deterministic("node-a").value();
    uint64_t node_b = NodeId::deterministic("node-b").value();

    auto md = md_with(1024);
    auto d = cf.query_placement(md, 0, 0);
    CF_CHECK(d.location.node_id != 0);
    CF_CHECK(!d.reason.empty());

    auto dec = cf.decide_transfer_vs_recompute(md, node_a, node_b, 1e9);
    CF_CHECK(dec.policy == std::string("transfer-vs-recompute"));
    CF_CHECK(!dec.reason.empty());
}

CF_TEST(authority_source_disconnect_aborts_transfer_and_recovers_authority) {
    TestCoordinator tc;
    TestNode nb("src-loss-b", tc.port(), 64ull * 1024 * 1024, false);
    auto na = std::make_unique<TestNode>("src-loss-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    const uint64_t node_a = NodeId::deterministic("src-loss-a").value();
    const uint64_t node_b = NodeId::deterministic("src-loss-b").value();

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id = cf.create_object(md_with(8192), node_a, generate_content(31, 32, 8192));
    CF_REQUIRE(cf.replicate(id, node_b).node_id == node_b);

    // A second replication is now in flight with node-a as its source: the
    // target accepts the transfer and never completes it.
    SilentNode silent("src-loss-silent", tc.port());
    BlockedReplicate replicating(tc.port(), id, silent.id());
    CF_CHECK(wait_until([&] {
        return lifecycle_of(cf, id) == static_cast<uint32_t>(LifecycleState::Replicating);
    }, 5000));

    // The authoritative source dies while that operation is in flight.
    na.reset();

    // The operation references the dead node and must be aborted, and the
    // object must be recovered onto its live replica. It must never return to
    // service still naming the offline node as its authority.
    CF_CHECK(wait_until([&] {
        const auto ir = cf.inspect(id);
        return ir.authoritative_node == node_b && ir.lifecycle == kAvailable;
    }, 5000));

    silent.disconnect();
    replicating.join();
    CF_CHECK(replicating.failed.load());
    const auto settled = cf.inspect(id);
    CF_CHECK(settled.authoritative_node == node_b);
    CF_CHECK(settled.lifecycle == kAvailable);
    CF_CHECK(cf.verify(id, node_b, true).ok);
}

CF_TEST(authority_lease_holder_disconnect_returns_object_to_available) {
    TestCoordinator tc;
    TestNode na("lease-loss-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    const uint64_t node_a = NodeId::deterministic("lease-loss-a").value();

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(41, 42, 4096));

    // A read lease held by a node other than the authoritative one. The long
    // duration keeps lease expiry out of the picture.
    {
        TestNode reader("lease-loss-reader", tc.port(), 64ull * 1024 * 1024, false);
        CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
        const Lease held =
            cf.acquire_read_lease(id, NodeId::deterministic("lease-loss-reader").value(), 60000);
        CF_CHECK(held.mode == LeaseMode::Read);
        CF_CHECK(lifecycle_of(cf, id) == static_cast<uint32_t>(LifecycleState::LeasedRead));
    }
    // The holder is gone and its lease revoked: the object is leasable again.
    CF_CHECK(wait_until([&] {
        return tc.coord.online_node_count() == 1 && lifecycle_of(cf, id) == kAvailable;
    }, 5000));
    Lease read_again;
    CF_CHECK_NOTHROW(read_again = cf.acquire_read_lease(id, node_a, 60000));
    if (read_again.lease_id != 0) cf.release_lease(id, node_a, read_again.lease_id);

    // The same holds for a write lease held by a non-authoritative node.
    const uint64_t lease_generation_before = cf.inspect(id).lease_generation;
    {
        TestNode writer("lease-loss-writer", tc.port(), 64ull * 1024 * 1024, false);
        CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
        const Lease held =
            cf.acquire_write_lease(id, NodeId::deterministic("lease-loss-writer").value(), 60000);
        CF_CHECK(held.mode == LeaseMode::Write);
        CF_CHECK(lifecycle_of(cf, id) == static_cast<uint32_t>(LifecycleState::LeasedWrite));
    }
    CF_CHECK(wait_until([&] {
        return tc.coord.online_node_count() == 1 && lifecycle_of(cf, id) == kAvailable;
    }, 5000));
    CF_CHECK(cf.inspect(id).lease_generation > lease_generation_before);
    Lease write_again;
    CF_CHECK_NOTHROW(write_again = cf.acquire_write_lease(id, node_a, 60000));
    if (write_again.lease_id != 0) cf.release_lease(id, node_a, write_again.lease_id);
}

CF_TEST(authority_aborted_operation_does_not_restore_a_revoked_lease_lifecycle) {
    TestCoordinator tc;
    TestNode na("abort-lease-a", tc.port(), 64ull * 1024 * 1024, false);
    auto reader = std::make_unique<TestNode>("abort-lease-reader", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    const uint64_t node_a = NodeId::deterministic("abort-lease-a").value();
    const uint64_t node_reader = NodeId::deterministic("abort-lease-reader").value();

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(51, 52, 4096));
    const Lease held = cf.acquire_read_lease(id, node_reader, 60000);
    CF_REQUIRE(held.lease_id != 0);

    // A replication that stays in flight was started from the read-leased state.
    SilentNode silent("abort-lease-silent", tc.port());
    BlockedReplicate replicating(tc.port(), id, silent.id());
    CF_CHECK(wait_until([&] {
        return lifecycle_of(cf, id) == static_cast<uint32_t>(LifecycleState::Replicating);
    }, 5000));

    // The only lease holder dies mid-operation, then the operation aborts.
    reader.reset();
    CF_CHECK(wait_until([&] { return tc.coord.online_node_count() <= 2; }, 5000));
    silent.disconnect();
    replicating.join();
    CF_CHECK(replicating.failed.load());

    // Rolling back to "read-leased" with no lease left would refuse every
    // later lease request; the object must settle to Available instead.
    CF_CHECK(wait_until([&] { return lifecycle_of(cf, id) == kAvailable; }, 5000));
    Lease again;
    CF_CHECK_NOTHROW(again = cf.acquire_read_lease(id, node_a, 60000));
    if (again.lease_id != 0) cf.release_lease(id, node_a, again.lease_id);
}

CF_TEST(authority_keep_source_migration_records_the_real_source_as_replica) {
    TestCoordinator tc;
    TestNode nb("mig-src-b", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nc("mig-src-c", tc.port(), 64ull * 1024 * 1024, false);
    const uint64_t node_a = NodeId::deterministic("mig-src-a").value();
    const uint64_t node_b = NodeId::deterministic("mig-src-b").value();
    const uint64_t node_c = NodeId::deterministic("mig-src-c").value();

    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    ObjectId id;
    {
        TestNode na("mig-src-a", tc.port(), 64ull * 1024 * 1024, false);
        CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 3; }, 10000));
        id = cf.create_object(md_with(8192), node_a, generate_content(61, 62, 8192));
        CF_REQUIRE(cf.replicate(id, node_b).node_id == node_b);
    }
    // node-a died, so authority was promoted onto node-b's replica.
    CF_REQUIRE(wait_until([&] {
        const auto ir = cf.inspect(id);
        return ir.authoritative_node == node_b && ir.lifecycle == kAvailable;
    }, 10000));

    // Migrating on while keeping the source leaves the bytes on node-b. The
    // replica set must name node-b, never the long-gone original owner.
    CF_CHECK(cf.migrate(id, node_c, StorageDomain::HostMemory, true).node_id == node_c);
    const auto ir = cf.inspect(id);
    CF_CHECK(ir.authoritative_node == node_c);
    CF_CHECK(std::find(ir.replica_nodes.begin(), ir.replica_nodes.end(), node_b) != ir.replica_nodes.end());
    CF_CHECK(std::find(ir.replica_nodes.begin(), ir.replica_nodes.end(), node_a) == ir.replica_nodes.end());
    CF_CHECK(cf.verify(id, node_b, true).ok);
}

CF_TEST(authority_node_reports_are_handled_while_every_driver_waits) {
    TestCoordinator tc([](Coordinator::Config& cfg) {
        cfg.driver_threads = 1;
        cfg.op_timeout_ms = 3000;
    });
    TestNode na("drivers-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("drivers-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_b = NodeId::deterministic("drivers-b").value();
    const ObjectId id =
        cf.create_object(md_with(4096), NodeId::deterministic("drivers-a").value(), generate_content(71, 1, 4096));

    // The only operation driver waits for the reports of both nodes.
    CF_CHECK(kind_of([&] { cf.replicate(id, node_b); }) == ErrKind::None);
    CF_CHECK(kind_of([&] { cf.verify(id, node_b, true); }) == ErrKind::None);
}

CF_TEST(authority_requests_are_answered_while_run_waits) {
    TestCoordinator tc;
    std::thread runner([&] { tc.coord.run(); });
    ErrKind failure = ErrKind::None;
    {
        ContextFabric cf;
        if (cf.connect("127.0.0.1", tc.port(), 5000)) {
            cf.session().set_timeouts(3000, 3000);
            failure = kind_of([&] {
                for (int i = 0; i < 100; ++i) (void)cf.list("");
            });
        } else {
            failure = ErrKind::Transport;
        }
    }
    tc.coord.request_shutdown();
    runner.join();
    CF_CHECK(failure == ErrKind::None);
}

CF_TEST(authority_commit_that_cannot_be_stored_is_rolled_back) {
    TestCoordinator tc;
    TestNode na("rollback-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ScriptedNode target("rollback-target", tc.port());
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id =
        cf.create_object(md_with(4096), NodeId::deterministic("rollback-a").value(), generate_content(72, 1, 4096));

    BlockedReplicate replicating(tc.port(), id, target.id());
    const InstructRecvReq instr = target.expect_recv();
    // The durable store cannot be replaced while a directory has its name.
    std::error_code ec;
    fs::remove(tc.store_path, ec);
    fs::create_directory(tc.store_path, ec);
    const auto reported = std::chrono::steady_clock::now();
    target.report_ok(instr);
    replicating.join();
    const uint64_t waited = elapsed_ms(reported);
    const auto after = cf.inspect(id);
    const bool reclaimed = target.receives(kMsgInstructDispose, id, 3000);
    fs::remove(tc.store_path, ec);

    CF_CHECK(replicating.failed.load());
    CF_CHECK(waited < 5000);
    CF_CHECK(after.lifecycle == kAvailable);
    CF_CHECK(after.replica_nodes.empty());
    CF_CHECK(reclaimed);
    // With the store back, the same operation commits.
    BlockedReplicate again(tc.port(), id, target.id());
    target.report_ok(target.expect_recv());
    again.join();
    CF_CHECK(!again.failed.load());
    CF_CHECK(lists_node(cf.inspect(id).replica_nodes, target.id()));
}

CF_TEST(authority_transfer_that_was_abandoned_is_reclaimed_at_the_receiver) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.op_timeout_ms = 500; });
    TestNode na("orphan-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ScriptedNode target("orphan-target", tc.port());
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id =
        cf.create_object(md_with(4096), NodeId::deterministic("orphan-a").value(), generate_content(73, 1, 4096));

    CF_CHECK(kind_of([&] { cf.replicate(id, target.id()); }) != ErrKind::None);
    const InstructRecvReq instr = target.expect_recv();
    CF_CHECK(target.receives(kMsgInstructAbort, id, 3000));
    // The bytes arrived anyway: nothing refers to them, so they are reclaimed.
    target.report_ok(instr);
    CF_CHECK(target.receives(kMsgInstructDispose, id, 3000));
    CF_CHECK(cf.inspect(id).replica_nodes.empty());
}

CF_TEST(authority_read_leases_can_be_added_after_a_replication) {
    TestCoordinator tc;
    TestNode na("shared-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("shared-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("shared-a").value();
    const uint64_t node_b = NodeId::deterministic("shared-b").value();
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(74, 1, 4096));
    const Lease first = cf.acquire_read_lease(id, node_a, 60000);
    CF_CHECK(cf.replicate(id, node_b).node_id == node_b);
    CF_CHECK(lifecycle_of(cf, id) == static_cast<uint32_t>(LifecycleState::LeasedRead));
    Lease second;
    CF_CHECK_NOTHROW(second = cf.acquire_read_lease(id, node_b, 60000));
    if (second.lease_id != 0) cf.release_lease(id, node_b, second.lease_id);
    cf.release_lease(id, node_a, first.lease_id);
    CF_CHECK(lifecycle_of(cf, id) == kAvailable);
}

CF_TEST(authority_write_to_an_accelerator_object_moves_authority_to_host_memory) {
    TestCoordinator tc;
    TestNode na("domain-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ScriptedNode device("domain-device", tc.port(), kCapHostMemory | kCapAccelerator);
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const ObjectId id =
        cf.create_object(md_with(4096), NodeId::deterministic("domain-a").value(), generate_content(75, 1, 4096));

    auto migrating = std::async(std::launch::async, [&] {
        return kind_of([&] { cf.migrate(id, device.id(), StorageDomain::AcceleratorLocal, false); });
    });
    device.report_ok(device.expect_recv());
    CF_REQUIRE(migrating.get() == ErrKind::None);
    CF_CHECK(cf.inspect(id).authoritative_domain == static_cast<uint32_t>(StorageDomain::AcceleratorLocal));

    const Lease lease = cf.acquire_write_lease(id, device.id(), 60000);
    auto writing = std::async(std::launch::async, [&] {
        return kind_of([&] { cf.write_generation(id, lease, generate_content(76, 1, 4096)); });
    });
    const InstructRecvReq write = device.expect_recv();
    CF_CHECK(write.domain == static_cast<uint32_t>(StorageDomain::HostMemory));
    device.report_ok(write);
    CF_CHECK(writing.get() == ErrKind::None);
    const auto written = cf.inspect(id);
    CF_CHECK(written.generation.value() == 2);
    CF_CHECK(written.authoritative_domain == static_cast<uint32_t>(StorageDomain::HostMemory));
}

CF_TEST(authority_restore_elsewhere_keeps_the_former_authority_tracked) {
    TestCoordinator tc;
    TestNode na("former-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("former-b", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nc("former-c", tc.port(), 64ull * 1024 * 1024, true);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 3; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("former-a").value();
    const uint64_t node_b = NodeId::deterministic("former-b").value();
    const uint64_t node_c = NodeId::deterministic("former-c").value();
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(77, 1, 4096));
    CF_CHECK(cf.replicate(id, node_b).node_id == node_b);
    CF_CHECK(cf.persist(id, node_c) == node_c);
    CF_CHECK(cf.restore(id, node_b).node_id == node_b);

    const auto ir = cf.inspect(id);
    CF_CHECK(ir.authoritative_node == node_b);
    CF_CHECK(lists_node(ir.replica_nodes, node_a));
    CF_CHECK(!lists_node(ir.replica_nodes, node_b));
    CF_CHECK(wait_until([&] {
        return na.node.objects().has_role(id, Generation::first(), CopyRole::Replica);
    }, 5000));
    cf.remove(id);
    CF_CHECK(wait_until([&] { return !na.node.objects().has_copy(id, Generation::first()); }, 5000));
}

CF_TEST(authority_restarted_node_serves_persisted_copies_and_regains_only_what_it_holds) {
    TestCoordinator tc;
    TestNode na("restart-a", tc.port(), 64ull * 1024 * 1024, false);
    const std::string root = TestNode::make_root("restart-c");
    const auto cfg = TestNode::make_cfg("restart-c", tc.port(), 64ull * 1024 * 1024, true, root);
    Telemetry quiet;
    quiet.set_stderr_enabled(false);
    auto nc = std::make_unique<NodeRuntime>(cfg, quiet);
    CF_REQUIRE(nc->start());
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("restart-a").value();
    const uint64_t node_c = NodeId::deterministic("restart-c").value();
    const ObjectId persisted = cf.create_object(md_with(4096), node_a, generate_content(78, 1, 4096));
    CF_CHECK(cf.persist(persisted, node_c) == node_c);
    const ObjectId kept = cf.create_object(md_with(4096), node_c, generate_content(79, 1, 4096));
    CF_CHECK(cf.persist(kept, node_c) == node_c);
    const ObjectId lost = cf.create_object(md_with(4096), node_c, generate_content(80, 1, 4096));

    nc.reset();
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    nc = std::make_unique<NodeRuntime>(cfg, quiet);
    CF_REQUIRE(nc->start());
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));

    // The record on disk is served to another node and verified in place.
    CF_CHECK(kind_of([&] { cf.verify(persisted, node_c, true); }) == ErrKind::None);
    CF_CHECK(kind_of([&] { cf.restore(persisted, node_a); }) == ErrKind::None);
    // Authority returns for the object whose bytes survived the restart, and
    // not for the one that lived only in the memory of the old process.
    CF_CHECK(wait_until([&] { return lifecycle_of(cf, kept) == kAvailable; }, 5000));
    CF_CHECK(lifecycle_of(cf, lost) == static_cast<uint32_t>(LifecycleState::Recovering));
    nc.reset();
    std::error_code ec;
    fs::remove_all(root, ec);
}

CF_TEST(authority_client_that_does_not_read_does_not_stall_the_fabric) {
    TestCoordinator tc;
    TestNode na("stall-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    auto md = md_with(4096);
    md.model_id.assign(4000, 'm');
    md.compatibility_fingerprint = md.compute_compatibility_fingerprint();
    const ObjectId id =
        cf.create_object(md, NodeId::deterministic("stall-a").value(), generate_content(81, 1, 4096));

    Socket silent;
    CF_REQUIRE(silent.connect("127.0.0.1", tc.port(), 5000));
    std::atomic<bool> stop{false};
    std::thread flood([&] {
        ObjectInspectReq req;
        req.object_id = id;
        Writer w;
        serialize_object_inspect(w, req);
        try {
            for (uint64_t i = 1; i <= 20000 && !stop.load(); ++i) {
                send_frame(silent, kMsgObjectInspect, i, 0, w.data(), 200);
            }
        } catch (const CfError&) {
            // The coordinator stopped reading this connection.
        }
    });
    uint64_t slowest = 0;
    ErrKind failure = ErrKind::None;
    cf.session().set_timeouts(20000, 20000);
    const auto begin = std::chrono::steady_clock::now();
    while (elapsed_ms(begin) < 3000 && failure == ErrKind::None) {
        const auto sent = std::chrono::steady_clock::now();
        failure = kind_of([&] { (void)cf.inspect(id); });
        slowest = (std::max)(slowest, elapsed_ms(sent));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    stop.store(true);
    flood.join();
    silent.close();
    CF_CHECK(failure == ErrKind::None);
    CF_CHECK(slowest < 2000);
}

CF_TEST(authority_node_with_a_full_job_queue_keeps_working) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.op_timeout_ms = 5000; });
    const std::string root = TestNode::make_root("fullqueue");
    auto cfg = TestNode::make_cfg("fullqueue", tc.port(), 64ull * 1024 * 1024, false, root);
    cfg.job_queue_capacity = 1;
    Telemetry quiet;
    quiet.set_stderr_enabled(false);
    NodeRuntime node(cfg, quiet);
    CF_REQUIRE(node.start());
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_id = NodeId::deterministic("fullqueue").value();
    const ObjectId id = cf.create_object(md_with(4096), node_id, generate_content(82, 1, 4096));
    std::atomic<int> failures{0};
    std::vector<std::thread> clients;
    for (int c = 0; c < 8; ++c) {
        clients.emplace_back([&] {
            ContextFabric other;
            if (!other.connect("127.0.0.1", tc.port(), 5000)) {
                ++failures;
                return;
            }
            for (int i = 0; i < 50 && failures.load() == 0; ++i) {
                if (kind_of([&] { (void)other.verify(id, node_id, true); }) != ErrKind::None) ++failures;
            }
        });
    }
    for (auto& client : clients) client.join();
    node.shutdown();
    std::error_code ec;
    fs::remove_all(root, ec);
    CF_CHECK(failures.load() == 0);
}

CF_TEST(authority_node_shutdown_does_not_wait_for_an_idle_data_peer) {
    TestCoordinator tc;
    const std::string root = TestNode::make_root("idlepeer");
    auto cfg = TestNode::make_cfg("idlepeer", tc.port(), 64ull * 1024 * 1024, false, root);
    cfg.op_timeout_ms = 8000;
    Telemetry quiet;
    quiet.set_stderr_enabled(false);
    NodeRuntime node(cfg, quiet);
    CF_REQUIRE(node.start());
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    Socket idle;
    CF_REQUIRE(idle.connect("127.0.0.1", node.data_port(), 5000));
    std::this_thread::sleep_for(std::chrono::milliseconds(300));  // until a worker reads from it
    const auto begin = std::chrono::steady_clock::now();
    node.shutdown();
    const uint64_t took = elapsed_ms(begin);
    idle.close();
    std::error_code ec;
    fs::remove_all(root, ec);
    CF_CHECK(took < 3000);
}

CF_TEST(coordinator_store_is_replaced_while_another_program_reads_it) {
    const std::string path = TestCoordinator::make_store();
    CoordinatorStore store(path);
    CoordinatorSnapshot snapshot;
    snapshot.epoch = 1;
    snapshot.seq = 1;
    store.save(snapshot);
    std::ifstream reader(path, std::ios::binary);
    CF_REQUIRE(reader.is_open());
    std::thread closer([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        reader.close();
    });
    snapshot.epoch = 2;
    const ErrKind saved = kind_of([&] { store.save(snapshot); });
    closer.join();
    CF_CHECK(saved == ErrKind::None);
    CF_CHECK(store.load().epoch == 2);
    std::error_code ec;
    fs::remove(path, ec);
}

CF_TEST(client_session_does_not_take_a_late_response_for_the_next_one) {
    Socket listener;
    uint16_t port = 0;
    CF_REQUIRE(listener.listen("127.0.0.1", 0, port));
    std::thread server([&] {
        // Answers every request, the first one too late.
        for (int connection = 0; connection < 2; ++connection) {
            Socket peer = listener.accept(5000);
            if (!peer.valid()) return;
            try {
                for (;;) {
                    std::vector<uint8_t> payload;
                    const FrameHeader request = recv_frame(peer, payload, 2000);
                    if (connection == 0) std::this_thread::sleep_for(std::chrono::milliseconds(400));
                    ObjectListResp resp;
                    resp.result = RpcResult::success();
                    Writer w;
                    serialize_object_list_resp(w, resp);
                    send_frame(peer, kMsgObjectListResp, request.request_id, 0, w.data(), 2000);
                }
            } catch (const CfError&) {
                // The client went away.
            }
        }
    });
    ClientSession session;
    const bool connected = session.connect("127.0.0.1", port, 5000);
    session.set_timeouts(150, 2000);
    const ErrKind late = kind_of([&] { (void)session.list(""); });
    const bool still_connected = session.connected();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    const ErrKind next = kind_of([&] { (void)session.list(""); });
    session.set_timeouts(2000, 2000);
    const bool reconnected = session.connect("127.0.0.1", port, 5000);
    const ErrKind after = kind_of([&] { (void)session.list(""); });
    session.close();
    server.join();
    CF_CHECK(connected);
    CF_CHECK(late == ErrKind::Timeout);
    CF_CHECK(!still_connected);
    CF_CHECK(next == ErrKind::Transport);
    CF_CHECK(reconnected);
    CF_CHECK(after == ErrKind::None);
}

CF_TEST(authority_assigned_id_never_replaces_an_existing_object) {
    TestCoordinator tc;
    TestNode na("assigned-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("assigned-a").value();
    // Names of the form the coordinator uses for the ids it assigns itself.
    std::vector<ObjectId> chosen;
    for (const char* name : {"obj20", "obj21", "obj22", "obj23"}) {
        const ObjectId id = ObjectId::deterministic("test", name);
        const ObjectCreateResp made =
            cf.session().create_object(id, md_with(4096), node_a, ObjectId(), "create");
        cf.session().upload_data(made.data_addr, made.op_token, made.object_id, made.generation,
                                 generate_content(91, 1, 4096));
        CF_REQUIRE(wait_until([&] { return lifecycle_of(cf, id) == kAvailable; }, 10000));
        chosen.push_back(id);
    }
    for (uint64_t i = 0; i < 10; ++i) {
        const ObjectId id = cf.create_object(md_with(8192), node_a, generate_content(92, i, 8192));
        CF_CHECK(std::find(chosen.begin(), chosen.end(), id) == chosen.end());
    }
    for (const ObjectId& id : chosen) CF_CHECK(cf.inspect(id).metadata.byte_size == 4096);
    CF_CHECK(cf.list("").ids.size() == 14);
}

CF_TEST(authority_create_succeeds_when_a_consumer_leases_the_object_first) {
    TestCoordinator tc([](Coordinator::Config& cfg) {
        cfg.session_timeout_ms = 60000;  // the scripted owner sends no heartbeats
        cfg.create_timeout_ms = 60000;
    });
    ScriptedNode owner("leased-owner", tc.port());
    ContextFabric creator;
    ContextFabric consumer;
    CF_REQUIRE(creator.connect("127.0.0.1", tc.port(), 5000));
    CF_REQUIRE(consumer.connect("127.0.0.1", tc.port(), 5000));
    // The upload takes far longer than the commit and the lease below.
    constexpr size_t kBytes = 16u * 1024 * 1024;
    const std::vector<uint8_t> content = generate_content(93, 1, kBytes);
    const IntegrityId integrity = compute_integrity(content.data(), content.size());
    ObjectId created;
    auto creating = std::async(std::launch::async, [&] {
        return kind_of([&] { created = creator.create_object(md_with(kBytes), owner.id(), content); });
    });
    InstructRecvReq instr = owner.expect_recv();
    instr.crc32c = integrity.crc32c;
    instr.sha = integrity.sha;
    owner.report_ok(instr);
    const bool leased = wait_until([&] {
        return kind_of([&] { (void)consumer.acquire_read_lease(instr.object_id, owner.id(), 60000); }) ==
               ErrKind::None;
    }, 5000, 1);
    const ErrKind result = creating.get();
    CF_CHECK(leased);
    CF_CHECK(result == ErrKind::None);
    CF_CHECK(created == instr.object_id);
}

CF_TEST(authority_migration_keeps_the_persistent_copy_of_its_source) {
    TestCoordinator tc;
    TestNode na("durable-a", tc.port(), 64ull * 1024 * 1024, true);
    TestNode nb("durable-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("durable-a").value();
    const uint64_t node_b = NodeId::deterministic("durable-b").value();
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(94, 1, 4096));
    CF_CHECK(cf.persist(id, node_a) == node_a);
    CF_CHECK(cf.migrate(id, node_b, StorageDomain::HostMemory, false).node_id == node_b);

    // The serving copy at the source is released, its durable copy is not.
    CF_CHECK(wait_until([&] { return na.node.objects().host_used() == 0; }, 5000));
    CF_CHECK(lists_node(cf.inspect(id).persistent_nodes, node_a));
    CF_CHECK(kind_of([&] { cf.restore(id, node_a); }) == ErrKind::None);
    CF_CHECK(cf.inspect(id).authoritative_node == node_a);
    cf.remove(id);
    CF_CHECK(wait_until([&] { return na.node.objects().persistent_used() == 0; }, 5000));
}

CF_TEST(authority_ids_of_an_earlier_epoch_are_not_issued_again) {
    const std::string store = TestCoordinator::make_store();
    const std::string left_behind = TestCoordinator::make_store();
    const auto config = [](const std::string& path) {
        auto cfg = TestCoordinator::make_cfg(path);
        cfg.session_timeout_ms = 60000;  // the scripted owner sends no heartbeats
        return cfg;
    };
    Telemetry quiet;
    quiet.set_stderr_enabled(false);
    ObjectId id;
    uint64_t highest = 0;
    {
        Coordinator first(config(store), quiet);
        CF_REQUIRE(first.start());
        ScriptedNode owner("epoch-owner", first.bound_port());
        ContextFabric cf;
        CF_REQUIRE(cf.connect("127.0.0.1", first.bound_port(), 5000));
        auto creating = std::async(std::launch::async, [&] {
            return kind_of([&] { id = cf.create_object(md_with(4096), owner.id(), generate_content(95, 1, 4096)); });
        });
        owner.report_ok(owner.expect_recv());
        CF_REQUIRE(creating.get() == ErrKind::None);
        for (int i = 0; i < 50; ++i) highest = cf.acquire_read_lease(id, owner.id(), 60000).lease_id;
        // The file a coordinator that is killed now leaves behind.
        fs::copy_file(store, left_behind);
        cf.disconnect();
        first.shutdown();
    }
    {
        Coordinator second(config(left_behind), quiet);
        CF_REQUIRE(second.start());
        ScriptedNode owner("epoch-owner", second.bound_port());
        owner.answer(owner.expect_verify(), RpcResult::success());
        ContextFabric cf;
        CF_REQUIRE(cf.connect("127.0.0.1", second.bound_port(), 5000));
        CF_REQUIRE(wait_until([&] { return lifecycle_of(cf, id) == kAvailable; }, 5000));
        CF_CHECK(cf.acquire_read_lease(id, owner.id(), 60000).lease_id > highest);
        cf.disconnect();
        second.shutdown();
    }
    std::error_code ec;
    fs::remove(store, ec);
    fs::remove(left_behind, ec);
}

CF_TEST(authority_replica_that_lost_its_bytes_leaves_service) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.session_timeout_ms = 60000; });
    auto na = std::make_unique<TestNode>("lostrep-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("lostrep-a").value();
    const ObjectId dropped = cf.create_object(md_with(4096), node_a, generate_content(96, 1, 4096));
    const ObjectId promoted = cf.create_object(md_with(4096), node_a, generate_content(96, 2, 4096));
    auto replica = std::make_unique<ScriptedNode>("lostrep-b", tc.port());
    for (const ObjectId& id : {dropped, promoted}) {
        BlockedReplicate replicating(tc.port(), id, replica->id());
        replica->report_ok(replica->expect_recv());
        replicating.join();
        CF_REQUIRE(!replicating.failed.load());
    }

    // The node restarts without the copies it held in memory.
    replica.reset();
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    replica = std::make_unique<ScriptedNode>("lostrep-b", tc.port());
    InstructVerifyReq about_dropped = replica->expect_verify();
    InstructVerifyReq about_promoted = replica->expect_verify();
    if (about_dropped.object_id != dropped) std::swap(about_dropped, about_promoted);
    const RpcResult not_held = RpcResult::failure(ErrKind::NotFound, "no local copy to verify");
    replica->answer(about_dropped, not_held);
    CF_CHECK(wait_until([&] { return cf.inspect(dropped).replica_nodes.empty(); }, 5000));

    // The authority leaves before the second answer: the replica is promoted
    // and leased, and leaves service when the answer comes.
    na.reset();
    CF_REQUIRE(wait_until([&] {
        const auto ir = cf.inspect(promoted);
        return ir.authoritative_node == replica->id() && ir.lifecycle == kAvailable;
    }, 5000));
    CF_CHECK(lifecycle_of(cf, dropped) == static_cast<uint32_t>(LifecycleState::Recovering));
    (void)cf.acquire_read_lease(promoted, replica->id(), 60000);
    replica->answer(about_promoted, not_held);
    CF_CHECK(wait_until([&] {
        return lifecycle_of(cf, promoted) == static_cast<uint32_t>(LifecycleState::Recovering);
    }, 5000));
}

CF_TEST(authority_answer_from_before_a_restore_does_not_undo_it) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.session_timeout_ms = 60000; });
    constexpr uint32_t kCaps = kCapHostMemory | kCapLocalPersistent;
    auto node = std::make_unique<ScriptedNode>("settled-a", tc.port(), kCaps);
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    ObjectId id;
    auto creating = std::async(std::launch::async, [&] {
        return kind_of([&] { id = cf.create_object(md_with(4096), node->id(), generate_content(97, 1, 4096)); });
    });
    node->report_ok(node->expect_recv());
    CF_REQUIRE(creating.get() == ErrKind::None);
    auto persisting =
        std::async(std::launch::async, [&] { return kind_of([&] { cf.persist(id, node->id()); }); });
    node->report_ok(node->expect_recv());
    CF_REQUIRE(persisting.get() == ErrKind::None);

    node.reset();
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 0; }, 10000));
    node = std::make_unique<ScriptedNode>("settled-a", tc.port(), kCaps);
    const InstructVerifyReq asked = node->expect_verify();
    auto restoring =
        std::async(std::launch::async, [&] { return kind_of([&] { cf.restore(id, node->id()); }); });
    node->report_ok(node->expect_recv());
    CF_REQUIRE(restoring.get() == ErrKind::None);
    node->answer(asked, RpcResult::failure(ErrKind::NotFound, "no local copy to verify"));
    // One acknowledgement for the restore, one for the late answer.
    (void)node->expect(kMsgDataResultResp, 5000);
    (void)node->expect(kMsgDataResultResp, 5000);
    CF_CHECK(lifecycle_of(cf, id) == kAvailable);
}

CF_TEST(authority_connection_of_a_node_that_timed_out_is_closed) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.session_timeout_ms = 500; });
    ScriptedNode node("timed-out-a", tc.port());
    // It sends no heartbeat. A node registers again only when it loses its
    // connection, so an open one would keep it offline.
    const ErrKind ended = kind_of([&] { (void)node.expect(kMsgInstructShutdown, 10000); });
    CF_CHECK(ended != ErrKind::None);
    CF_CHECK(ended != ErrKind::Timeout);
    CF_CHECK(tc.coord.online_node_count() == 0);
}

CF_TEST(authority_leftover_copy_does_not_refuse_a_later_object) {
    TestCoordinator tc;
    TestNode na("leftover-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("leftover-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("leftover-a").value();
    const uint64_t node_b = NodeId::deterministic("leftover-b").value();
    // Both nodes still hold the bytes of an operation that never committed.
    const ObjectId id = ObjectId::deterministic("test", "leftover");
    const ContextMetadata stale_md = md_with(4096);
    const std::vector<uint8_t> stale = generate_content(98, 1, 4096);
    for (NodeRuntime* node : {&na.node, &nb.node}) {
        node->objects().store(id, Generation::first(), CopyRole::Authoritative, StorageDomain::HostMemory,
                              &stale_md, stale.data(), stale.size());
    }
    const ObjectCreateResp made =
        cf.session().create_object(id, md_with(8192), node_a, ObjectId(), "create");
    cf.session().upload_data(made.data_addr, made.op_token, made.object_id, made.generation,
                             generate_content(98, 2, 8192));
    CF_REQUIRE(wait_until([&] { return lifecycle_of(cf, id) == kAvailable; }, 10000));
    CF_CHECK(kind_of([&] { cf.replicate(id, node_b); }) == ErrKind::None);
    CF_CHECK(cf.verify(id, node_a, true).ok);
    CF_CHECK(kind_of([&] { cf.verify(id, node_b, true); }) == ErrKind::None);
}

CF_TEST(authority_nodes_that_send_to_each_other_do_not_wait_for_each_other) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.op_timeout_ms = 10000; });
    Telemetry quiet;
    quiet.set_stderr_enabled(false);
    std::vector<std::unique_ptr<NodeRuntime>> nodes;
    for (const char* name : {"mutual-a", "mutual-b"}) {
        auto cfg = TestNode::make_cfg(name, tc.port(), 64ull * 1024 * 1024, false, "");
        cfg.transfer_workers = 1;
        nodes.push_back(std::make_unique<NodeRuntime>(cfg, quiet));
        CF_REQUIRE(nodes.back()->start());
    }
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    constexpr size_t kBytes = 512u * 1024;
    std::vector<ObjectId> held[2];
    for (size_t n = 0; n < 2; ++n) {
        for (uint64_t i = 0; i < 8; ++i) {
            held[n].push_back(
                cf.create_object(md_with(kBytes), nodes[n]->node_id().value(), generate_content(99, n * 8 + i, kBytes)));
        }
    }
    std::atomic<int> failures{0};
    std::vector<std::thread> clients;
    for (size_t n = 0; n < 2; ++n) {
        clients.emplace_back([&, n] {
            ContextFabric client;
            if (!client.connect("127.0.0.1", tc.port(), 5000)) {
                ++failures;
                return;
            }
            for (const ObjectId& id : held[n]) {
                if (failures.load() != 0) return;
                if (kind_of([&] { client.replicate(id, nodes[1 - n]->node_id().value()); }) != ErrKind::None) {
                    ++failures;
                }
            }
        });
    }
    for (auto& client : clients) client.join();
    CF_CHECK(failures.load() == 0);
}

CF_TEST(authority_restore_ends_when_the_node_with_the_persistent_copy_leaves) {
    TestCoordinator tc([](Coordinator::Config& cfg) { cfg.session_timeout_ms = 60000; });
    TestNode na("source-gone-a", tc.port(), 64ull * 1024 * 1024, false);
    TestNode nb("source-gone-b", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 2; }, 10000));
    ScriptedNode holder("source-gone-holder", tc.port(), kCapHostMemory | kCapLocalPersistent);
    ContextFabric cf;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("source-gone-a").value();
    const uint64_t node_b = NodeId::deterministic("source-gone-b").value();
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(100, 1, 4096));
    auto persisting =
        std::async(std::launch::async, [&] { return kind_of([&] { cf.persist(id, holder.id()); }); });
    holder.report_ok(holder.expect_recv());
    CF_REQUIRE(persisting.get() == ErrKind::None);

    auto restoring = std::async(std::launch::async, [&] { return kind_of([&] { cf.restore(id, node_b); }); });
    (void)holder.expect(kMsgInstructSend, 5000);
    const auto left = std::chrono::steady_clock::now();
    holder.stop();
    CF_CHECK(restoring.get() != ErrKind::None);
    CF_CHECK(elapsed_ms(left) < 10000);
    const auto after = cf.inspect(id);
    CF_CHECK(after.lifecycle == kAvailable);
    CF_CHECK(after.authoritative_node == node_a);
}

CF_TEST(authority_verify_is_compared_with_the_generation_it_was_requested_for) {
    TestCoordinator tc([](Coordinator::Config& cfg) {
        cfg.session_timeout_ms = 60000;
        cfg.op_timeout_ms = 10000;
    });
    TestNode na("overlap-a", tc.port(), 64ull * 1024 * 1024, false);
    CF_REQUIRE(wait_until([&] { return tc.coord.online_node_count() == 1; }, 10000));
    ScriptedNode holder("overlap-holder", tc.port());
    ContextFabric cf;
    ContextFabric verifier;
    CF_REQUIRE(cf.connect("127.0.0.1", tc.port(), 5000));
    CF_REQUIRE(verifier.connect("127.0.0.1", tc.port(), 5000));
    const uint64_t node_a = NodeId::deterministic("overlap-a").value();
    const ObjectId id = cf.create_object(md_with(4096), node_a, generate_content(101, 1, 4096));
    const auto verify_on_holder = [&] {
        return std::async(std::launch::async, [&] {
            bool ok = false;
            (void)kind_of([&] { ok = verifier.verify(id, holder.id(), false).ok; });
            return ok;
        });
    };

    auto during_write = verify_on_holder();
    const InstructVerifyReq before_write = holder.expect_verify();
    const Lease lease = cf.acquire_write_lease(id, node_a, 60000);
    CF_CHECK(cf.write_generation(id, lease, generate_content(101, 2, 8192)).value() == 2);
    holder.answer(before_write, RpcResult::success());
    CF_CHECK(during_write.get());

    auto during_delete = verify_on_holder();
    const InstructVerifyReq before_delete = holder.expect_verify();
    cf.remove(id, true);
    holder.answer(before_delete, RpcResult::success());
    CF_CHECK(during_delete.get());
}
