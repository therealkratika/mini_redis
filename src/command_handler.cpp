#include "command_handler.h"

#include <algorithm>
#include <charconv>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <limits>
#include <utility>

namespace {

std::string uppercase(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char character) {
                       return static_cast<char>(std::toupper(character));
                   });
    return value;
}

std::string wrong_argument_count(const std::string& command) {
    std::string lowercase = command;
    std::transform(lowercase.begin(), lowercase.end(), lowercase.begin(),
                   [](unsigned char character) {
                       return static_cast<char>(std::tolower(character));
                   });
    return "-ERR wrong number of arguments for '" + lowercase +
           "' command\r\n";
}

std::string bulk_string(const std::string& value) {
    return "$" + std::to_string(value.size()) + "\r\n" + value + "\r\n";
}

std::string integer_reply(std::int64_t value) {
    return ":" + std::to_string(value) + "\r\n";
}

bool parse_integer(const std::string& text, std::int64_t& value) {
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto result = std::from_chars(begin, end, value);
    return begin != end && result.ec == std::errc{} && result.ptr == end;
}

bool constant_time_equal(const std::string& left,
                         const std::string& right) {
    std::size_t difference = left.size() ^ right.size();
    const std::size_t length = std::max(left.size(), right.size());
    for (std::size_t i = 0; i < length; ++i) {
        const unsigned char left_byte =
            i < left.size() ? static_cast<unsigned char>(left[i]) : 0;
        const unsigned char right_byte =
            i < right.size() ? static_cast<unsigned char>(right[i]) : 0;
        difference |= left_byte ^ right_byte;
    }
    return difference == 0;
}

}  // namespace

CommandHandler::CommandHandler(KeyValueStore& storage,
                               AppendOnlyLog& persistence,
                               std::mutex& mutation_mutex, PubSub& pub_sub,
                               Replication& replication,
                               std::shared_ptr<ClientConnection> client,
                               std::string password,
                               std::shared_ptr<RuntimeStats> runtime_stats)
    : storage(storage), persistence(persistence),
      mutation_mutex(mutation_mutex), pub_sub(pub_sub),
      replication(replication), client(std::move(client)),
      password(std::move(password)), authenticated(this->password.empty()),
      runtime_stats(std::move(runtime_stats)) {}

std::string CommandHandler::handle(
    const std::vector<std::string>& arguments) {
    if (arguments.empty()) {
        return "-ERR empty command\r\n";
    }
    if (runtime_stats) {
        runtime_stats->total_commands_processed.fetch_add(
            1, std::memory_order_relaxed);
    }

    if (replication.is_replica_connection(client)) {
        return replication.apply_replicated(arguments)
            ? std::string{}
            : "-ERR invalid replicated command\r\n";
    }

    const std::string command = uppercase(arguments[0]);
    if (command == "AUTH") {
        if (arguments.size() != 2) {
            return wrong_argument_count(arguments[0]);
        }
        if (password.empty()) {
            return "-ERR AUTH called but no password is configured\r\n";
        }
        if (!constant_time_equal(arguments[1], password)) {
            return "-ERR invalid password\r\n";
        }
        authenticated = true;
        return "+OK\r\n";
    }
    if (!authenticated && command != "PING") {
        return "-NOAUTH Authentication required.\r\n";
    }

    if (command == "REPLICA") {
        if (arguments.size() != 1) {
            return wrong_argument_count(arguments[0]);
        }
        return replication.register_replica(client)
            ? std::string{}
            : "-ERR replication handshake failed\r\n";
    }

    if (command == "REPLICAOF") {
        if (arguments.size() != 3) {
            return wrong_argument_count(arguments[0]);
        }
        std::int64_t port = 0;
        if (!parse_integer(arguments[2], port) || port < 1 || port > 65535) {
            return "-ERR invalid primary port\r\n";
        }
        std::string error;
        if (!replication.become_replica(arguments[1], arguments[2], error)) {
            return "-ERR " + error + "\r\n";
        }
        return "+OK\r\n";
    }

    if (command == "REWRITEAOF") {
        if (arguments.size() != 1) {
            return wrong_argument_count(arguments[0]);
        }
        return persistence.rewrite(storage, mutation_mutex)
            ? "+OK\r\n"
            : "-ERR AOF rewrite failed\r\n";
    }

    if (command == "PING") {
        if (arguments.size() == 1) {
            return "+PONG\r\n";
        }
        if (arguments.size() == 2) {
            return bulk_string(arguments[1]);
        }
        return wrong_argument_count(arguments[0]);
    }

    if (command == "INFO") {
        if (arguments.size() != 1) {
            return wrong_argument_count(arguments[0]);
        }
        return info();
    }

    if (command == "SUBSCRIBE") {
        if (arguments.size() < 2) {
            return wrong_argument_count(arguments[0]);
        }

        for (std::size_t i = 1; i < arguments.size(); ++i) {
            std::size_t count = 0;
            if (!pub_sub.subscribe(arguments[i], client, count)) {
                return "-ERR subscriber connection closed\r\n";
            }
        }
        return {};
    }

    if (command == "PUBLISH") {
        if (arguments.size() != 3) {
            return wrong_argument_count(arguments[0]);
        }
        const std::size_t receivers =
            pub_sub.publish(arguments[1], arguments[2]);
        return integer_reply(static_cast<std::int64_t>(receivers));
    }

    if (command == "SET") {
        if (arguments.size() != 3) {
            return wrong_argument_count(arguments[0]);
        }
        if (replication.is_replica()) {
            return "-READONLY replica accepts writes only from its primary\r\n";
        }
        std::lock_guard<std::mutex> lock(mutation_mutex);
        if (!persistence.append({"SET", arguments[1], arguments[2]})) {
            return "-ERR persistence failure\r\n";
        }
        storage.set(arguments[1], arguments[2]);
        replication.forward({"SET", arguments[1], arguments[2]});
        return "+OK\r\n";
    }

    if (command == "MSET") {
        if (arguments.size() < 3 || arguments.size() % 2 == 0) {
            return wrong_argument_count(arguments[0]);
        }
        if (replication.is_replica()) {
            return "-READONLY replica accepts writes only from its primary\r\n";
        }

        std::lock_guard<std::mutex> lock(mutation_mutex);
        std::vector<std::pair<std::string, std::string>> entries;
        std::vector<std::vector<std::string>> logged_commands;
        entries.reserve((arguments.size() - 1) / 2);
        logged_commands.reserve((arguments.size() - 1) / 2);
        for (std::size_t i = 1; i < arguments.size(); i += 2) {
            entries.emplace_back(arguments[i], arguments[i + 1]);
            logged_commands.push_back(
                {"SET", arguments[i], arguments[i + 1]});
        }
        if (!persistence.append_batch(logged_commands)) {
            return "-ERR persistence failure\r\n";
        }
        storage.set_many(entries);
        std::vector<std::string> replicated_command{"MSET"};
        replicated_command.insert(replicated_command.end(),
                                  arguments.begin() + 1, arguments.end());
        replication.forward(replicated_command);
        return "+OK\r\n";
    }

    if (command == "INCR" || command == "DECR") {
        if (arguments.size() != 2) {
            return wrong_argument_count(arguments[0]);
        }
        if (replication.is_replica()) {
            return "-READONLY replica accepts writes only from its primary\r\n";
        }

        std::lock_guard<std::mutex> lock(mutation_mutex);
        const auto entry = storage.get_entry(arguments[1]);
        std::int64_t current = 0;
        if (entry && !parse_integer(entry->value, current)) {
            return "-ERR value is not an integer or out of range\r\n";
        }
        if ((command == "INCR" &&
             current == std::numeric_limits<std::int64_t>::max()) ||
            (command == "DECR" &&
             current == std::numeric_limits<std::int64_t>::min())) {
            return "-ERR value is not an integer or out of range\r\n";
        }
        const std::int64_t updated =
            current + (command == "INCR" ? 1 : -1);
        const std::string updated_value = std::to_string(updated);
        std::vector<std::vector<std::string>> logged_commands{
            {"SET", arguments[1], updated_value}};
        std::optional<std::chrono::system_clock::time_point> expires_at;
        if (entry && entry->expires_at_ms) {
            logged_commands.push_back(
                {"EXPIREAT", arguments[1],
                 std::to_string(*entry->expires_at_ms)});
            expires_at = std::chrono::system_clock::time_point(
                std::chrono::milliseconds(*entry->expires_at_ms));
        }
        if (!persistence.append_batch(logged_commands)) {
            return "-ERR persistence failure\r\n";
        }
        storage.set_with_expiry(arguments[1], updated_value, expires_at);
        if (entry && entry->expires_at_ms) {
            replication.forward(
                {"SETEXPIREAT", arguments[1], updated_value,
                 std::to_string(*entry->expires_at_ms)});
        } else {
            replication.forward({"SET", arguments[1], updated_value});
        }
        return integer_reply(updated);
    }

    if (command == "GET") {
        if (arguments.size() != 2) {
            return wrong_argument_count(arguments[0]);
        }
        const auto value = storage.get(arguments[1]);
        return value ? bulk_string(*value) : "$-1\r\n";
    }

    if (command == "MGET") {
        if (arguments.size() < 2) {
            return wrong_argument_count(arguments[0]);
        }
        std::vector<std::string> keys(arguments.begin() + 1, arguments.end());
        const auto values = storage.get_many(keys);
        std::string response = "*" + std::to_string(values.size()) + "\r\n";
        for (const auto& value : values) {
            response += value ? bulk_string(*value) : "$-1\r\n";
        }
        return response;
    }

    if (command == "TTL") {
        if (arguments.size() != 2) {
            return wrong_argument_count(arguments[0]);
        }
        return integer_reply(storage.ttl_seconds(arguments[1]));
    }

    if (command == "DEL") {
        if (arguments.size() < 2) {
            return wrong_argument_count(arguments[0]);
        }
        if (replication.is_replica()) {
            return "-READONLY replica accepts writes only from its primary\r\n";
        }
        std::lock_guard<std::mutex> lock(mutation_mutex);
        std::vector<std::string> logged_arguments{"DEL"};
        logged_arguments.insert(logged_arguments.end(), arguments.begin() + 1,
                                arguments.end());
        if (!persistence.append(logged_arguments)) {
            return "-ERR persistence failure\r\n";
        }
        std::size_t deleted = 0;
        for (std::size_t i = 1; i < arguments.size(); ++i) {
            deleted += storage.del(arguments[i]);
        }
        replication.forward(logged_arguments);
        return integer_reply(static_cast<std::int64_t>(deleted));
    }

    if (command == "EXPIRE") {
        if (arguments.size() != 3) {
            return wrong_argument_count(arguments[0]);
        }

        std::int64_t seconds = 0;
        if (!parse_integer(arguments[2], seconds)) {
            return "-ERR value is not an integer or out of range\r\n";
        }

        if (replication.is_replica()) {
            return "-READONLY replica accepts writes only from its primary\r\n";
        }
        std::lock_guard<std::mutex> lock(mutation_mutex);
        if (!storage.exists(arguments[1])) {
            return integer_reply(0);
        }

        const auto now = std::chrono::system_clock::now();
        const auto maximum_seconds =
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::time_point::max() - now).count();
        if (seconds > maximum_seconds) {
            return "-ERR value is not an integer or out of range\r\n";
        }
        const auto expiry = seconds <= 0
            ? now
            : now + std::chrono::seconds(seconds);
        const auto expiry_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                expiry.time_since_epoch()).count();
        if (!persistence.append(
                {"EXPIREAT", arguments[1], std::to_string(expiry_ms)})) {
            return "-ERR persistence failure\r\n";
        }
        const std::vector<std::string> replication_command{
            "EXPIREAT", arguments[1], std::to_string(expiry_ms)};
        storage.expire_at(arguments[1], expiry);
        replication.forward(replication_command);
        return integer_reply(1);
    }

    return "-ERR unknown command\r\n";
}

std::string CommandHandler::info() const {
    if (!runtime_stats) {
        return "-ERR runtime statistics unavailable\r\n";
    }

    const std::optional<std::uintmax_t> aof_size =
        persistence.file_size_bytes();
    if (!aof_size) {
        return "-ERR unable to inspect append-only log size\r\n";
    }

    const KeyValueStoreStats storage_stats = storage.statistics();
    const bool is_replica = replication.is_replica();
    const std::size_t replicas = replication.connected_replica_count();
    const std::string replication_state = is_replica
        ? replication.connection_state()
        : (replicas > 0 ? "connected" : "disconnected");
    const bool replication_connected =
        replication_state == "connected";
    const auto uptime = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::steady_clock::now() - runtime_stats->started_at).count();

    std::string body = "# Server\r\n";
    body += "uptime_in_seconds:" + std::to_string(uptime) + "\r\n";
    body += "connected_clients:" +
        std::to_string(runtime_stats->connected_clients.load(
            std::memory_order_relaxed)) + "\r\n";
    body += "total_commands_processed:" +
        std::to_string(runtime_stats->total_commands_processed.load(
            std::memory_order_relaxed)) + "\r\n";
    body += "# Keyspace\r\n";
    body += "total_keys:" + std::to_string(storage_stats.total_keys) + "\r\n";
    body += "expired_keys:" +
        std::to_string(storage.expired_key_count()) + "\r\n";
    body += "# Replication\r\n";
    body += std::string("role:") + (is_replica ? "replica" : "primary") +
        "\r\n";
    body += std::string("replication_link_status:") +
        (replication_connected ? "connected" : "disconnected") + "\r\n";
    body += "replication_connection_state:" + replication_state + "\r\n";
    body += "connected_replicas:" + std::to_string(replicas) + "\r\n";
    body += "# Persistence\r\n";
    body += "aof_size_bytes:" + std::to_string(*aof_size) + "\r\n";
    body += "# Memory\r\n";
    body += "used_memory_estimate_bytes:" +
        std::to_string(storage_stats.memory_usage_estimate_bytes) + "\r\n";
    return bulk_string(body);
}
