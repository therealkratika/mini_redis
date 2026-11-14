#include "append_only_log.h"
#include "client_connection.h"
#include "command_handler.h"
#include "key_value_store.h"
#include "pub_sub.h"
#include "replication.h"
#include "resp_parser.h"
#include "thread_pool.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

int checks = 0;

void check(bool condition, const char* message) {
    ++checks;
    if (!condition) {
        std::cerr << "FAIL: " << message << std::endl;
        std::exit(1);
    }
}

std::string read_bytes(int fd, std::size_t count) {
    std::string result;
    while (result.size() < count) {
        char buffer[256];
        const std::size_t remaining = count - result.size();
        const ssize_t received =
            recv(fd, buffer, std::min(sizeof(buffer), remaining), 0);
        if (received <= 0) {
            return {};
        }
        result.append(buffer, static_cast<std::size_t>(received));
    }
    return result;
}

std::string encode_command(const std::vector<std::string>& arguments) {
    std::string encoded = "*" + std::to_string(arguments.size()) + "\r\n";
    for (const std::string& argument : arguments) {
        encoded += "$" + std::to_string(argument.size()) + "\r\n";
        encoded += argument + "\r\n";
    }
    return encoded;
}

void test_storage() {
    using namespace std::chrono_literals;
    KeyValueStore storage;
    storage.set("key", "value");
    check(storage.exists("key"), "storage exists for stored key");
    check(storage.get("key") == "value", "storage returns stored value");
    check(storage.ttl_seconds("key") == -1, "persistent key has TTL -1");
    check(!storage.del("missing"), "deleting missing key returns false");
    check(storage.del("key"), "deleting stored key returns true");
    check(!storage.exists("key"), "deleted key is absent");

    storage.set("empty", "");
    check(storage.get("empty").has_value(), "empty value is distinguishable");
    storage.set("expires", "soon", 20ms);
    std::this_thread::sleep_for(35ms);
    check(!storage.get("expires"), "expired key is removed on access");
    check(storage.ttl_seconds("expires") == -2,
          "expired key has TTL -2");
    check(storage.expired_key_count() == 1,
          "expired-key counter increments only when a key is removed");
    storage.set("clear-one", "1");
    storage.set("clear-two", "2");
    storage.clear();
    check(!storage.exists("clear-one") && !storage.exists("clear-two"),
          "clear removes all keys");
}

void test_info_metrics() {
    using namespace std::chrono_literals;
    const std::string path =
        "/tmp/miniredis-info-aof-" + std::to_string(getpid());
    unlink(path.c_str());

    KeyValueStore storage;
    AppendOnlyLog log(path);
    storage.set("live", "value");
    storage.set("expired", "x", 5ms);
    std::this_thread::sleep_for(15ms);
    check(!storage.get("expired") && storage.expired_key_count() == 1,
          "INFO source counts expired keys exactly once");
    check(log.append({"SET", "live", "value"}),
          "write AOF record for INFO metrics");
    const auto aof_size = log.file_size_bytes();
    check(aof_size.has_value() && *aof_size > 0,
          "AOF reports its measured file size");

    auto shared_storage = std::make_shared<KeyValueStore>();
    auto shared_log = std::make_shared<AppendOnlyLog>(path);
    auto mutation_mutex = std::make_shared<std::mutex>();
    auto replication = std::make_shared<Replication>(
        shared_storage, shared_log, mutation_mutex);
    PubSub pub_sub;
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create INFO command socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    auto runtime_stats = std::make_shared<RuntimeStats>();
    runtime_stats->started_at =
        std::chrono::steady_clock::now() - 30s;
    runtime_stats->connected_clients.store(4, std::memory_order_relaxed);

    CommandHandler handler(storage, log, *mutation_mutex, pub_sub,
                           *replication, client, {}, runtime_stats);
    std::atomic<bool> pings_succeeded{true};
    std::vector<std::thread> workers;
    for (int worker = 0; worker < 4; ++worker) {
        workers.emplace_back([&] {
            for (int request = 0; request < 25; ++request) {
                if (handler.handle({"PING"}) != "+PONG\r\n") {
                    pings_succeeded.store(false, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    check(pings_succeeded.load(std::memory_order_relaxed) &&
              runtime_stats->total_commands_processed.load(
                  std::memory_order_relaxed) == 100,
          "command counter remains accurate with concurrent requests");

    const std::string body =
        "# Server\r\n"
        "uptime_in_seconds:30\r\n"
        "connected_clients:4\r\n"
        "total_commands_processed:101\r\n"
        "# Keyspace\r\n"
        "total_keys:1\r\n"
        "expired_keys:1\r\n"
        "# Replication\r\n"
        "role:primary\r\n"
        "replication_link_status:disconnected\r\n"
        "replication_connection_state:disconnected\r\n"
        "connected_replicas:0\r\n"
        "# Persistence\r\n"
        "aof_size_bytes:" + std::to_string(*aof_size) + "\r\n"
        "# Memory\r\n"
        "used_memory_estimate_bytes:9\r\n";
    check(handler.handle({"INFO"}) ==
              "$" + std::to_string(body.size()) + "\r\n" + body + "\r\n",
          "INFO returns the consistent RESP metrics format");
    check(handler.handle({"INFO", "server"}) ==
              "-ERR wrong number of arguments for 'info' command\r\n",
          "INFO validates argument count");

    client->close();
    close(sockets[1]);
    unlink(path.c_str());
}

void test_resp_parser() {
    std::vector<std::string> arguments;
    std::size_t consumed = 0;
    check(parse_resp_command("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
                             arguments, consumed) ==
              RespParseResult::Complete,
          "parse complete RESP command");
    check(arguments == std::vector<std::string>{"GET", "key"},
          "parsed RESP command arguments");
    check(parse_resp_command("*2\r\n$3\r\nGET\r\n$",
                             arguments, consumed) ==
              RespParseResult::Incomplete,
          "incomplete RESP request waits for more data");
    check(parse_resp_command("*x\r\n", arguments, consumed) ==
              RespParseResult::Invalid,
          "reject malformed array length");
    check(parse_resp_command("*1\r\n$-1\r\n", arguments, consumed) ==
              RespParseResult::Invalid,
          "reject unsupported null bulk argument");
    check(parse_resp_command("*1\r\n$999999999\r\n",
                             arguments, consumed) ==
              RespParseResult::Invalid,
          "reject bulk strings above parser limit");
}

void test_commands_and_persistence() {
    const std::string path =
        "/tmp/miniredis-unit-aof-" + std::to_string(getpid());
    unlink(path.c_str());

    KeyValueStore storage;
    AppendOnlyLog log(path);
    auto shared_storage = std::make_shared<KeyValueStore>();
    auto shared_log = std::make_shared<AppendOnlyLog>(path);
    auto mutation_mutex = std::make_shared<std::mutex>();
    auto replication = std::make_shared<Replication>(
        shared_storage, shared_log, mutation_mutex);
    PubSub pub_sub;
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create command test socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    CommandHandler handler(storage, log, *mutation_mutex, pub_sub,
                           *replication, client);
    CommandHandler auth_handler(storage, log, *mutation_mutex, pub_sub,
                                *replication, client, "unit-test-secret");
    check(auth_handler.handle({"PING"}) == "+PONG\r\n" &&
              auth_handler.handle({"GET", "name"}) ==
                  "-NOAUTH Authentication required.\r\n",
          "unauthenticated handler permits PING but gates data commands");
    check(auth_handler.handle({"AUTH", "incorrect"}) ==
                  "-ERR invalid password\r\n" &&
              auth_handler.handle({"SET", "auth-key", "value"}) ==
                  "-NOAUTH Authentication required.\r\n",
          "invalid AUTH does not grant data access");
    check(auth_handler.handle({"AUTH", "unit-test-secret"}) == "+OK\r\n" &&
              auth_handler.handle({"SET", "auth-key", "value"}) ==
                  "+OK\r\n",
          "valid AUTH grants access to data commands");

    check(handler.handle({"SET", "name", "Kratika"}) == "+OK\r\n",
          "SET returns Redis OK");
    check(handler.handle({"GET", "name"}) == "$7\r\nKratika\r\n",
          "GET returns RESP bulk string");
    check(handler.handle({"MSET", "multi-a", "one", "multi-b", "two"}) ==
              "+OK\r\n",
          "MSET writes multiple values");
    check(handler.handle({"MGET", "multi-a", "missing", "multi-b"}) ==
              "*3\r\n$3\r\none\r\n$-1\r\n$3\r\ntwo\r\n",
          "MGET preserves key order and returns null for missing keys");
    check(handler.handle({"MGET"}) ==
              "-ERR wrong number of arguments for 'mget' command\r\n",
          "MGET requires at least one key");
    check(handler.handle({"MSET", "unpaired", "value", "key"}) ==
              "-ERR wrong number of arguments for 'mset' command\r\n",
          "MSET requires key/value pairs");
    check(handler.handle({"INCR", "counter"}) == ":1\r\n" &&
              handler.handle({"INCR", "counter"}) == ":2\r\n" &&
              handler.handle({"DECR", "counter"}) == ":1\r\n",
          "INCR and DECR return updated integer values");
    check(handler.handle({"INCR", "multi-b"}) ==
              "-ERR value is not an integer or out of range\r\n",
          "INCR rejects non-integer values");
    check(handler.handle({"INCR"}) ==
              "-ERR wrong number of arguments for 'incr' command\r\n" &&
              handler.handle({"DECR", "counter", "extra"}) ==
                  "-ERR wrong number of arguments for 'decr' command\r\n",
          "INCR and DECR validate argument counts");
    check(handler.handle({"SET", "max-integer", "9223372036854775807"}) ==
              "+OK\r\n" &&
              handler.handle({"INCR", "max-integer"}) ==
                  "-ERR value is not an integer or out of range\r\n" &&
              handler.handle({"GET", "max-integer"}) ==
                  "$19\r\n9223372036854775807\r\n",
          "INCR rejects signed integer overflow without changing the value");
    check(handler.handle({"SET", "min-integer", "-9223372036854775808"}) ==
              "+OK\r\n" &&
              handler.handle({"DECR", "min-integer"}) ==
                  "-ERR value is not an integer or out of range\r\n" &&
              handler.handle({"GET", "min-integer"}) ==
                  "$20\r\n-9223372036854775808\r\n",
          "DECR rejects signed integer underflow without changing the value");
    check(handler.handle({"SET", "expiring-counter", "4"}) == "+OK\r\n" &&
              handler.handle({"EXPIRE", "expiring-counter", "30"}) ==
                  ":1\r\n" &&
              handler.handle({"INCR", "expiring-counter"}) == ":5\r\n",
          "INCR updates an expiring value");
    const std::string expiring_counter_ttl =
        handler.handle({"TTL", "expiring-counter"});
    check(expiring_counter_ttl == ":30\r\n" ||
              expiring_counter_ttl == ":29\r\n",
          "INCR preserves the existing expiration");

    std::vector<std::thread> incrementers;
    for (int worker = 0; worker < 4; ++worker) {
        incrementers.emplace_back([&handler] {
            for (int i = 0; i < 100; ++i) {
                handler.handle({"INCR", "concurrent-counter"});
            }
        });
    }
    for (auto& incrementer : incrementers) {
        incrementer.join();
    }
    check(handler.handle({"GET", "concurrent-counter"}) ==
              "$3\r\n400\r\n",
          "concurrent INCR commands do not lose updates");

    check(handler.handle({"TTL", "name"}) == ":-1\r\n",
          "TTL returns -1 without expiry");
    check(handler.handle({"EXPIRE", "name", "30"}) == ":1\r\n",
          "EXPIRE succeeds for existing key");
    const std::string ttl_reply = handler.handle({"TTL", "name"});
    check(ttl_reply == ":30\r\n" || ttl_reply == ":29\r\n",
          "TTL reports remaining seconds");
    check(handler.handle({"DEL", "name"}) == ":1\r\n",
          "DEL returns number of keys removed");
    check(handler.handle({"GET", "name"}) == "$-1\r\n",
          "GET returns null bulk string after delete");
    check(handler.handle({"UNKNOWN"}) == "-ERR unknown command\r\n",
          "unknown command returns Redis error");
    check(handler.handle({"SET", "only-key"}) ==
              "-ERR wrong number of arguments for 'set' command\r\n",
          "SET argument count error");
    check(handler.handle({"EXPIRE", "name", "invalid"}) ==
              "-ERR value is not an integer or out of range\r\n",
          "invalid TTL returns Redis error");

    AppendOnlyLog failed_log(path + "/missing/aof");
    CommandHandler failed_handler(storage, failed_log, *mutation_mutex,
                                  pub_sub, *replication, client);
    check(failed_handler.handle({"SET", "failure", "value"}) ==
              "-ERR persistence failure\r\n",
          "persistence write failure returns Redis error");
    check(!storage.exists("failure"),
          "failed persistent SET leaves storage unchanged");
    check(failed_handler.handle(
              {"MSET", "batch-failure-a", "a", "batch-failure-b", "b"}) ==
              "-ERR persistence failure\r\n" &&
              !storage.exists("batch-failure-a") &&
              !storage.exists("batch-failure-b"),
          "failed MSET persistence leaves the complete batch unchanged");
    storage.set("failed-increment", "8");
    check(failed_handler.handle({"INCR", "failed-increment"}) ==
              "-ERR persistence failure\r\n" &&
              storage.get("failed-increment") == "8",
          "failed INCR persistence leaves the value unchanged");

    check(log.append({"SET", "persist", "recovered"}),
          "append persistence SET record");
    check(log.append({"EXPIREAT", "persist", "4102444800000"}),
          "append persistence EXPIREAT record");
    check(log.append({"SET", "deleted", "no"}),
          "append persistence second SET record");
    check(log.append({"DEL", "deleted"}),
          "append persistence DEL record");

    KeyValueStore recovered;
    AppendOnlyLog recovery_log(path);
    check(recovery_log.replay(recovered), "replay append-only log");
    check(recovered.get("persist") == "recovered",
          "replay restores stored value");
    check(recovered.get("multi-a") == "one" &&
              recovered.get("multi-b") == "two",
          "AOF replay restores MSET values");
    check(recovered.get("counter") == "1" &&
              recovered.get("concurrent-counter") == "400",
          "AOF replay restores incremented values");
    check(recovered.get("expiring-counter") == "5" &&
              recovered.ttl_seconds("expiring-counter") > 0,
          "AOF replay preserves expiration after INCR");
    check(recovered.ttl_seconds("persist") > 0,
          "replay restores absolute expiration");
    check(!recovered.exists("deleted"), "replay applies deletion");

    client->close();
    close(sockets[1]);
    unlink(path.c_str());
}

void test_pub_sub() {
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create Pub/Sub socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    PubSub pub_sub;
    std::size_t count = 0;
    check(pub_sub.subscribe("news", client, count),
          "subscribe sends acknowledgement");
    check(count == 1, "subscription count is one");
    const std::string expected_ack =
        "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n";
    const std::string ack = read_bytes(sockets[1], expected_ack.size());
    check(ack == expected_ack,
          "subscription acknowledgement is RESP");
    check(pub_sub.publish("news", "hello") == 1,
          "publish returns subscriber count");
    const std::string expected_message =
        "*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n";
    check(read_bytes(sockets[1], expected_message.size()) == expected_message,
          "publish sends RESP message frame");
    pub_sub.remove_client(client);
    check(pub_sub.publish("news", "gone") == 0,
          "removed client is no longer subscribed");
    client->close();
    close(sockets[1]);
}

void test_replication_apply() {
    const std::string path =
        "/tmp/miniredis-repl-unit-aof-" + std::to_string(getpid());
    unlink(path.c_str());
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    Replication replication(storage, log, mutex);

    check(replication.apply_replicated({"SET", "replicated", "value"}),
          "replication applies SET");
    check(replication.apply_replicated(
              {"MSET", "batch-a", "10", "batch-b", "20"}) &&
              replication.apply_replicated({"SET", "batch-a", "11"}) &&
              replication.apply_replicated({"SET", "batch-b", "19"}),
          "replication applies MSET and resulting integer updates");
    check(storage->get("batch-a") == "11" &&
              storage->get("batch-b") == "19",
          "replicated string commands preserve final values");
    check(replication.apply_replicated({"EXPIREAT", "replicated",
                                        "4102444800000"}),
          "replication applies absolute expiry");
    check(storage->get("replicated") == "value",
          "replicated value is present");
    check(replication.apply_replicated({"DEL", "replicated"}),
          "replication applies DEL");
    check(!storage->exists("replicated"), "replicated deletion removes key");

    KeyValueStore recovered;
    AppendOnlyLog recovery_log(path);
    check(recovery_log.replay(recovered),
          "replication log replays successfully");
    check(!recovered.exists("replicated"),
          "replicated log preserves final deleted state");
    check(recovered.get("batch-a") == "11" &&
              recovered.get("batch-b") == "19",
          "replicated string mutations replay from AOF");

    auto failed_log =
        std::make_shared<AppendOnlyLog>(path + "/missing/aof");
    Replication failed_replication(storage, failed_log, mutex);
    check(!failed_replication.apply_replicated(
              {"SET", "not-applied", "value"}),
          "replication reports persistence failure");
    check(!storage->exists("not-applied"),
          "failed replicated SET leaves storage unchanged");
    unlink(path.c_str());
}

void test_replica_registration() {
    const std::string path =
        "/tmp/miniredis-repl-registration-" + std::to_string(getpid());
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    Replication replication(storage, log, mutex);
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create replica registration socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    check(replication.register_replica(client),
          "register replica connection");
    check(!replication.register_replica(client),
          "reject duplicate replica registration");
    check(replication.is_replica_connection(client),
          "registered replica connection remains tracked");
    const std::string expected =
        "+OK\r\n*1\r\n$9\r\nSYNCBEGIN\r\n*1\r\n$7\r\nSYNCEND\r\n";
    check(read_bytes(sockets[1], expected.size()) == expected,
          "empty replica registration sends a complete snapshot");
    replication.remove_replica(client);
    check(!replication.is_replica_connection(client),
          "removing replica clears registration state");
    client->close();
    close(sockets[1]);
    unlink(path.c_str());
}

void test_aof_snapshot_replace() {
    const std::string path =
        "/tmp/miniredis-snapshot-aof-" + std::to_string(getpid());
    unlink(path.c_str());
    AppendOnlyLog log(path);
    check(log.append({"SET", "old", "value"}),
          "append old state before snapshot replacement");
    const std::vector<KeyValueSnapshotEntry> entries{
        {"snapshot-key", "snapshot-value", 4102444800000LL}};
    check(log.replace_snapshot(entries),
          "replace AOF with snapshot state");

    KeyValueStore recovered;
    AppendOnlyLog recovery_log(path);
    check(recovery_log.replay(recovered),
          "replay snapshot-replaced AOF");
    check(!recovered.exists("old"),
          "snapshot replacement removes stale persisted keys");
    check(recovered.get("snapshot-key") == "snapshot-value",
          "snapshot replacement persists current values");
    check(recovered.ttl_seconds("snapshot-key") > 0,
          "snapshot replacement persists expiration timestamps");
    unlink(path.c_str());
}

void test_mutation_waits_for_snapshot() {
    const std::string path =
        "/tmp/miniredis-sync-order-" + std::to_string(getpid());
    unlink(path.c_str());
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    Replication replication(storage, log, mutex);
    const std::string large_value(1024 * 1024, 's');
    storage->set("large-key", large_value);

    int replica_sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, replica_sockets) == 0,
          "create synchronization socket pair");
    int send_buffer_size = 1024;
    check(setsockopt(replica_sockets[0], SOL_SOCKET, SO_SNDBUF,
                     &send_buffer_size, sizeof(send_buffer_size)) == 0,
          "limit synchronization socket send buffer");
    auto replica_client =
        std::make_shared<ClientConnection>(replica_sockets[0]);
    bool registered = false;
    std::thread registration([&] {
        registered = replication.register_replica(replica_client);
    });

    check(read_bytes(replica_sockets[1], 5) == "+OK\r\n",
          "snapshot handshake acknowledges replica");
    const std::string sync_begin =
        encode_command({"SYNCBEGIN"});
    check(read_bytes(replica_sockets[1], sync_begin.size()) == sync_begin,
          "snapshot handshake marks its beginning");

    int writer_sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, writer_sockets) == 0,
          "create concurrent writer socket pair");
    auto writer_client =
        std::make_shared<ClientConnection>(writer_sockets[0]);
    PubSub pub_sub;
    CommandHandler handler(*storage, *log, *mutex, pub_sub, replication,
                           writer_client);
    std::atomic<bool> writer_started{false};
    std::atomic<bool> writer_finished{false};
    std::string write_response;
    std::thread writer([&] {
        writer_started.store(true);
        write_response = handler.handle({"SET", "during-sync", "value"});
        writer_finished.store(true);
    });
    while (!writer_started.load()) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    check(!writer_finished.load(),
          "primary mutation waits while snapshot transfer is in progress");

    const std::string snapshot_tail =
        encode_command({"SET", "large-key", large_value}) +
        encode_command({"SYNCEND"});
    check(read_bytes(replica_sockets[1], snapshot_tail.size()) == snapshot_tail,
          "snapshot data remains correctly framed until its end marker");
    registration.join();
    writer.join();
    check(registered, "register replica after sending snapshot");
    check(write_response == "+OK\r\n",
          "concurrent primary mutation completes after snapshot");
    const std::string live_command =
        encode_command({"SET", "during-sync", "value"});
    check(read_bytes(replica_sockets[1], live_command.size()) == live_command,
          "concurrent mutation follows snapshot end marker");

    replication.remove_replica(replica_client);
    replica_client->close();
    writer_client->close();
    close(replica_sockets[1]);
    close(writer_sockets[1]);
    unlink(path.c_str());
}

void test_aof_rewrite() {
    const std::string path =
        "/tmp/miniredis-aof-rewrite-" + std::to_string(getpid());
    unlink(path.c_str());
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    auto replication =
        std::make_shared<Replication>(storage, log, mutex);
    PubSub pub_sub;
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create AOF rewrite command socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    CommandHandler handler(*storage, *log, *mutex, pub_sub, *replication,
                           client);

    check(handler.handle({"SET", "persistent", "current"}) == "+OK\r\n",
          "write persistent key before AOF rewrite");
    check(handler.handle({"SET", "expiring", "current"}) == "+OK\r\n",
          "write expiring key before AOF rewrite");
    check(handler.handle({"EXPIRE", "expiring", "3600"}) == ":1\r\n",
          "set expiry before AOF rewrite");
    check(handler.handle({"SET", "deleted", "old"}) == "+OK\r\n",
          "write key that will be deleted before AOF rewrite");
    check(handler.handle({"DEL", "deleted"}) == ":1\r\n",
          "delete key before AOF rewrite");
    check(handler.handle({"SET", "expired", "old"}) == "+OK\r\n",
          "write key that will expire before AOF rewrite");
    check(handler.handle({"EXPIRE", "expired", "-1"}) == ":1\r\n",
          "expire key before AOF rewrite");

    const std::uintmax_t size_before = std::filesystem::file_size(path);
    check(handler.handle({"REWRITEAOF"}) == "+OK\r\n",
          "REWRITEAOF command succeeds");
    const std::uintmax_t size_after = std::filesystem::file_size(path);
    check(size_after < size_before,
          "AOF rewrite compacts historical commands");

    KeyValueStore recovered;
    AppendOnlyLog recovery_log(path);
    check(recovery_log.replay(recovered),
          "replay compacted AOF successfully");
    check(recovered.get("persistent") == "current",
          "rewritten AOF restores persistent live key");
    check(recovered.get("expiring") == "current",
          "rewritten AOF restores expiring live key");
    check(recovered.ttl_seconds("expiring") > 0,
          "rewritten AOF preserves expiration timestamp");
    check(!recovered.exists("deleted"),
          "rewritten AOF excludes deleted key");
    check(!recovered.exists("expired"),
          "rewritten AOF excludes expired key");

    client->close();
    close(sockets[1]);
    unlink(path.c_str());
}

void test_aof_rewrite_concurrent_write() {
    const std::string path =
        "/tmp/miniredis-aof-concurrent-" + std::to_string(getpid());
    unlink(path.c_str());
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    auto replication =
        std::make_shared<Replication>(storage, log, mutex);
    PubSub pub_sub;
    int rewrite_sockets[2];
    int writer_sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, rewrite_sockets) == 0 &&
              socketpair(AF_UNIX, SOCK_STREAM, 0, writer_sockets) == 0,
          "create concurrent AOF rewrite socket pairs");
    auto rewrite_client =
        std::make_shared<ClientConnection>(rewrite_sockets[0]);
    auto writer_client =
        std::make_shared<ClientConnection>(writer_sockets[0]);
    CommandHandler rewrite_handler(*storage, *log, *mutex, pub_sub,
                                   *replication, rewrite_client);
    CommandHandler writer_handler(*storage, *log, *mutex, pub_sub,
                                  *replication, writer_client);
    check(writer_handler.handle({"SET", "before-race", "value"}) ==
              "+OK\r\n",
          "seed data before concurrent rewrite");

    std::unique_lock<std::mutex> mutation_lock(*mutex);
    std::atomic<bool> rewrite_started{false};
    std::atomic<bool> writer_started{false};
    std::string rewrite_response;
    std::string writer_response;
    std::thread rewrite_thread([&] {
        rewrite_started.store(true);
        rewrite_response = rewrite_handler.handle({"REWRITEAOF"});
    });
    std::thread writer_thread([&] {
        writer_started.store(true);
        writer_response =
            writer_handler.handle({"SET", "during-rewrite", "value"});
    });
    while (!rewrite_started.load() || !writer_started.load()) {
        std::this_thread::yield();
    }
    mutation_lock.unlock();
    rewrite_thread.join();
    writer_thread.join();

    check(rewrite_response == "+OK\r\n",
          "concurrent rewrite command succeeds");
    check(writer_response == "+OK\r\n",
          "concurrent write succeeds");
    KeyValueStore recovered;
    AppendOnlyLog recovery_log(path);
    check(recovery_log.replay(recovered),
          "replay AOF after concurrent rewrite and write");
    check(recovered.get("before-race") == "value",
          "concurrent rewrite preserves prior live data");
    check(recovered.get("during-rewrite") == "value",
          "concurrent rewrite does not lose a write");

    rewrite_client->close();
    writer_client->close();
    close(rewrite_sockets[1]);
    close(writer_sockets[1]);
    unlink(path.c_str());
}

void test_aof_rewrite_failure() {
    const std::string existing_path =
        "/tmp/miniredis-aof-rewrite-write-failure-" +
        std::to_string(getpid());
    const std::string blocked_temporary_path =
        existing_path + ".tmp." + std::to_string(getpid());
    std::filesystem::remove_all(existing_path);
    std::filesystem::remove_all(blocked_temporary_path);
    AppendOnlyLog existing_log(existing_path);
    check(existing_log.append({"SET", "preserved", "value"}),
          "seed AOF before temporary-file failure");
    check(std::filesystem::create_directory(blocked_temporary_path),
          "block creation of the temporary AOF file");
    KeyValueStore existing_storage;
    existing_storage.set("current", "state");
    std::mutex existing_mutex;
    check(!existing_log.rewrite(existing_storage, existing_mutex),
          "rewrite reports temporary-file creation failure");
    KeyValueStore after_failure;
    AppendOnlyLog existing_recovery_log(existing_path);
    check(existing_recovery_log.replay(after_failure),
          "replay original AOF after temporary-file failure");
    check(after_failure.get("preserved") == "value",
          "temporary-file failure preserves original AOF contents");
    std::filesystem::remove(blocked_temporary_path);
    unlink(existing_path.c_str());

    const std::string path =
        "/tmp/miniredis-aof-rewrite-failure-" + std::to_string(getpid());
    std::filesystem::remove_all(path);
    check(std::filesystem::create_directory(path),
          "create directory to force AOF replacement failure");
    auto storage = std::make_shared<KeyValueStore>();
    auto log = std::make_shared<AppendOnlyLog>(path);
    auto mutex = std::make_shared<std::mutex>();
    auto replication =
        std::make_shared<Replication>(storage, log, mutex);
    PubSub pub_sub;
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0,
          "create AOF rewrite failure socket pair");
    auto client = std::make_shared<ClientConnection>(sockets[0]);
    CommandHandler handler(*storage, *log, *mutex, pub_sub, *replication,
                           client);

    check(handler.handle({"REWRITEAOF"}) ==
              "-ERR AOF rewrite failed\r\n",
          "AOF rewrite reports replacement failure");
    check(std::filesystem::is_directory(path),
          "failed replacement preserves original AOF path");
    check(!std::filesystem::exists(
              path + ".tmp." + std::to_string(getpid())),
          "failed replacement removes temporary AOF");

    client->close();
    close(sockets[1]);
    std::filesystem::remove(path);
}

void test_thread_pool_queue() {
    ThreadPool pool(1, 1);
    std::promise<void> release_worker;
    const std::shared_future<void> release = release_worker.get_future();
    std::atomic<bool> worker_started{false};
    std::atomic<int> completed{0};
    check(pool.try_submit([&] {
              worker_started.store(true);
              release.wait();
              ++completed;
          }),
          "thread pool accepts work");
    while (!worker_started.load()) {
        std::this_thread::yield();
    }
    check(pool.try_submit([&] { ++completed; }),
          "thread pool queues work within capacity");
    check(!pool.try_submit([] {}),
          "thread pool rejects work when its queue is full");
    release_worker.set_value();
    pool.shutdown();
    check(completed.load() == 2,
          "thread pool drains queued work before shutdown");
    check(!pool.try_submit([] {}),
          "thread pool rejects work after shutdown");
}

}  // namespace

int main() {
    test_resp_parser();
    test_storage();
    test_info_metrics();
    test_commands_and_persistence();
    test_pub_sub();
    test_replication_apply();
    test_replica_registration();
    test_aof_snapshot_replace();
    test_mutation_waits_for_snapshot();
    test_aof_rewrite();
    test_aof_rewrite_concurrent_write();
    test_aof_rewrite_failure();
    test_thread_pool_queue();
    std::cout << "Passed " << checks << " unit checks" << std::endl;
}
