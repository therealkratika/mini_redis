#include "replication.h"

#include "append_only_log.h"
#include "key_value_store.h"
#include "resp_parser.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <netdb.h>
#include <system_error>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <utility>

namespace {

std::string encode_command(const std::vector<std::string>& arguments) {
    std::string encoded = "*" + std::to_string(arguments.size()) + "\r\n";
    for (const std::string& argument : arguments) {
        encoded += "$" + std::to_string(argument.size()) + "\r\n";
        encoded += argument;
        encoded += "\r\n";
    }
    return encoded;
}

bool parse_integer(const std::string& text, std::int64_t& value) {
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto result = std::from_chars(begin, end, value);
    return begin != end && result.ec == std::errc{} && result.ptr == end;
}

bool read_line(int socket_fd, std::string& line) {
    line.clear();
    char character = 0;
    while (line.size() < 256) {
        const ssize_t received = recv(socket_fd, &character, 1, 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received != 1) {
            return false;
        }
        line += character;
        if (line.size() >= 2 &&
            line.compare(line.size() - 2, 2, "\r\n") == 0) {
            return true;
        }
    }
    return false;
}

bool valid_system_timestamp_ms(std::int64_t timestamp_ms) {
    const auto maximum =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point::max().time_since_epoch())
            .count();
    const auto minimum =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point::min().time_since_epoch())
            .count();
    return timestamp_ms >= minimum && timestamp_ms <= maximum;
}

bool read_snapshot(int socket_fd,
                   std::vector<KeyValueSnapshotEntry>& entries,
                   std::string& pending, std::string& error) {
    char buffer[1024];
    bool started = false;
    std::unordered_map<std::string, std::size_t> entry_indexes;

    while (true) {
        while (!pending.empty()) {
            std::vector<std::string> arguments;
            std::size_t consumed = 0;
            const RespParseResult result =
                parse_resp_command(pending, arguments, consumed);
            if (result == RespParseResult::Incomplete) {
                break;
            }
            if (result == RespParseResult::Invalid || consumed == 0) {
                error = "primary sent an invalid snapshot frame";
                return false;
            }

            if (!started) {
                if (arguments != std::vector<std::string>{"SYNCBEGIN"}) {
                    error = "primary did not begin a snapshot";
                    return false;
                }
                started = true;
            } else if (arguments ==
                       std::vector<std::string>{"SYNCEND"}) {
                pending.erase(0, consumed);
                return true;
            } else if (arguments.size() == 3 && arguments[0] == "SET") {
                if (entry_indexes.find(arguments[1]) != entry_indexes.end()) {
                    error = "primary sent a duplicate snapshot key";
                    return false;
                }
                entry_indexes.emplace(arguments[1], entries.size());
                entries.push_back(
                    {arguments[1], arguments[2], std::nullopt});
            } else if (arguments.size() == 3 &&
                       arguments[0] == "EXPIREAT") {
                std::int64_t timestamp_ms = 0;
                const auto key = entry_indexes.find(arguments[1]);
                if (key == entry_indexes.end() ||
                    !parse_integer(arguments[2], timestamp_ms) ||
                    !valid_system_timestamp_ms(timestamp_ms)) {
                    error = "primary sent an invalid snapshot expiration";
                    return false;
                }
                entries[key->second].expires_at_ms = timestamp_ms;
            } else {
                error = "primary sent an unexpected snapshot command";
                return false;
            }
            pending.erase(0, consumed);
        }

        const ssize_t received = recv(socket_fd, buffer, sizeof(buffer), 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            error = received == 0
                ? "primary disconnected during snapshot transfer"
                : "failed to read primary snapshot";
            return false;
        }
        pending.append(buffer, static_cast<std::size_t>(received));
    }
}

}  // namespace

Replication::Replication(std::shared_ptr<KeyValueStore> storage,
                         std::shared_ptr<AppendOnlyLog> persistence,
                         std::shared_ptr<std::mutex> mutation_mutex,
                         std::string password)
    : storage(std::move(storage)), persistence(std::move(persistence)),
      mutation_mutex(std::move(mutation_mutex)),
      password(std::move(password)) {}

Replication::~Replication() {
    std::lock_guard<std::mutex> lock(replica_setup_mutex);
    replica_mode.store(false);
    if (upstream_connection) {
        upstream_connection->shutdown();
    }
    if (replication_thread.joinable()) {
        replication_thread.join();
    }
    if (upstream_connection) {
        upstream_connection->close();
    }
}

bool Replication::register_replica(
    const std::shared_ptr<ClientConnection>& client) {
    if (!client) {
        return false;
    }
    std::lock_guard<std::mutex> mutation_lock(*mutation_mutex);
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (replica_clients.find(client.get()) != replica_clients.end()) {
            return false;
        }
    }

    const std::vector<KeyValueSnapshotEntry> entries = storage->snapshot();
    if (!client->send("+OK\r\n") ||
        !client->send(encode_command({"SYNCBEGIN"}))) {
        return false;
    }
    for (const KeyValueSnapshotEntry& entry : entries) {
        if (!client->send(
                encode_command({"SET", entry.key, entry.value}))) {
            return false;
        }
        if (entry.expires_at_ms &&
            !client->send(encode_command(
                {"EXPIREAT", entry.key,
                 std::to_string(*entry.expires_at_ms)}))) {
            return false;
        }
    }
    if (!client->send(encode_command({"SYNCEND"}))) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex);
        replica_clients.insert(client.get());
        replicas.push_back(client);
    }
    return true;
}

void Replication::remove_replica(
    const std::shared_ptr<ClientConnection>& client) {
    std::lock_guard<std::mutex> lock(mutex);
    replica_clients.erase(client.get());
    replicas.erase(
        std::remove_if(replicas.begin(), replicas.end(),
                       [&client](const auto& replica) {
                           return replica.get() == client.get();
                       }),
        replicas.end());
}

bool Replication::is_replica_connection(
    const std::shared_ptr<ClientConnection>& client) {
    std::lock_guard<std::mutex> lock(mutex);
    return replica_clients.find(client.get()) != replica_clients.end();
}

void Replication::forward(const std::vector<std::string>& arguments) {
    std::vector<std::shared_ptr<ClientConnection>> current_replicas;
    {
        std::lock_guard<std::mutex> lock(mutex);
        current_replicas = replicas;
    }

    const std::string command = encode_command(arguments);
    for (const auto& replica : current_replicas) {
        if (!replica->send(command)) {
            remove_replica(replica);
        }
    }
}

bool Replication::become_replica(const std::string& host,
                                const std::string& port,
                                std::string& error) {
    std::lock_guard<std::mutex> setup_lock(replica_setup_mutex);
    if (replica_mode.load()) {
        error = "already connected to a primary";
        return false;
    }
    if (replication_thread.joinable()) {
        replication_thread.join();
    }
    if (upstream_connection) {
        upstream_connection->close();
        upstream_connection.reset();
    }

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* addresses = nullptr;
    const int lookup = getaddrinfo(host.c_str(), port.c_str(), &hints,
                                   &addresses);
    if (lookup != 0) {
        error = std::string("cannot resolve primary: ") +
                gai_strerror(lookup);
        return false;
    }

    int socket_fd = -1;
    for (addrinfo* address = addresses; address != nullptr;
         address = address->ai_next) {
        socket_fd = socket(address->ai_family, address->ai_socktype,
                           address->ai_protocol);
        if (socket_fd == -1) {
            continue;
        }
        if (connect(socket_fd, address->ai_addr, address->ai_addrlen) == 0) {
            break;
        }
        close(socket_fd);
        socket_fd = -1;
    }
    freeaddrinfo(addresses);
    if (socket_fd == -1) {
        error = "cannot connect to primary";
        return false;
    }

#if defined(SO_NOSIGPIPE) && !defined(MSG_NOSIGNAL)
    int no_sigpipe = 1;
    if (setsockopt(socket_fd, SOL_SOCKET, SO_NOSIGPIPE,
                   &no_sigpipe, sizeof(no_sigpipe)) == -1) {
        error = "cannot configure primary connection";
        close(socket_fd);
        return false;
    }
#endif

    std::string greeting;
    auto upstream = std::make_shared<ClientConnection>(socket_fd);
    if (!read_line(socket_fd, greeting) ||
        greeting != "Hello from MiniRedis!\r\n") {
        error = "invalid primary greeting or handshake failed";
        upstream->close();
        return false;
    }

    if (!password.empty()) {
        if (!upstream->send(encode_command({"AUTH", password}))) {
            error = "primary authentication failed";
            upstream->close();
            return false;
        }
        std::string authentication_response;
        if (!read_line(socket_fd, authentication_response) ||
            authentication_response != "+OK\r\n") {
            error = "primary authentication failed";
            upstream->close();
            return false;
        }
    }

    replica_mode.store(true);
    if (!upstream->send(encode_command({"REPLICA"}))) {
        replica_mode.store(false);
        error = "replication handshake failed";
        upstream->close();
        return false;
    }

    std::string acknowledgement;
    if (!read_line(socket_fd, acknowledgement) || acknowledgement != "+OK\r\n") {
        replica_mode.store(false);
        error = "primary rejected replication handshake";
        upstream->close();
        return false;
    }

    std::vector<KeyValueSnapshotEntry> snapshot;
    std::string pending;
    if (!read_snapshot(socket_fd, snapshot, pending, error)) {
        replica_mode.store(false);
        upstream->close();
        return false;
    }
    if (!apply_snapshot(snapshot)) {
        replica_mode.store(false);
        error = "cannot persist primary snapshot";
        upstream->close();
        return false;
    }

    upstream_connection = upstream;
    try {
        replication_thread =
            std::thread([this, upstream, pending = std::move(pending)]() mutable {
                receive_replication(upstream, std::move(pending));
            });
    } catch (const std::system_error& exception) {
        replica_mode.store(false);
        upstream_connection.reset();
        error = std::string("cannot start replication thread: ") +
                exception.what();
        upstream->close();
        return false;
    }
    return true;
}

bool Replication::is_replica() const {
    return replica_mode.load();
}

std::size_t Replication::connected_replica_count() const {
    std::lock_guard<std::mutex> lock(mutex);
    return replicas.size();
}

bool Replication::apply_replicated(
    const std::vector<std::string>& arguments) {
    if (arguments.empty()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(*mutation_mutex);
    if (arguments[0] == "SETEXPIREAT" && arguments.size() == 4) {
        // Keep the updated value and its absolute expiry in one stream frame.
        std::int64_t timestamp_ms = 0;
        if (!parse_integer(arguments[3], timestamp_ms) ||
            !valid_system_timestamp_ms(timestamp_ms)) {
            return false;
        }
        const auto expires_at = std::chrono::system_clock::time_point(
            std::chrono::milliseconds(timestamp_ms));
        if (!persistence->append_batch(
                {{"SET", arguments[1], arguments[2]},
                 {"EXPIREAT", arguments[1], arguments[3]}})) {
            return false;
        }
        storage->set_with_expiry(arguments[1], arguments[2], expires_at);
        return true;
    }
    if (arguments[0] == "SET" && arguments.size() == 3) {
        if (!persistence->append(arguments)) {
            return false;
        }
        storage->set(arguments[1], arguments[2]);
        return true;
    }
    if (arguments[0] == "MSET" && arguments.size() >= 3 &&
        arguments.size() % 2 == 1) {
        std::vector<std::pair<std::string, std::string>> entries;
        std::vector<std::vector<std::string>> logged_commands;
        entries.reserve((arguments.size() - 1) / 2);
        logged_commands.reserve((arguments.size() - 1) / 2);
        for (std::size_t i = 1; i < arguments.size(); i += 2) {
            entries.emplace_back(arguments[i], arguments[i + 1]);
            logged_commands.push_back(
                {"SET", arguments[i], arguments[i + 1]});
        }
        if (!persistence->append_batch(logged_commands)) {
            return false;
        }
        storage->set_many(entries);
        return true;
    }
    if (arguments[0] == "DEL" && arguments.size() >= 2) {
        if (!persistence->append(arguments)) {
            return false;
        }
        for (std::size_t i = 1; i < arguments.size(); ++i) {
            storage->del(arguments[i]);
        }
        return true;
    }
    if (arguments[0] == "EXPIREAT" && arguments.size() == 3) {
        std::int64_t timestamp_ms = 0;
        if (!parse_integer(arguments[2], timestamp_ms) ||
            !persistence->append(arguments)) {
            return false;
        }
        storage->expire_at(
            arguments[1],
            std::chrono::system_clock::time_point(
                std::chrono::milliseconds(timestamp_ms)));
        return true;
    }
    return false;
}

bool Replication::apply_snapshot(
    const std::vector<KeyValueSnapshotEntry>& entries) {
    std::lock_guard<std::mutex> lock(*mutation_mutex);
    if (!persistence->replace_snapshot(entries)) {
        return false;
    }
    storage->replace(entries);
    return true;
}

void Replication::receive_replication(
    const std::shared_ptr<ClientConnection>& upstream, std::string pending) {
    char buffer[1024];
    while (true) {
        bool invalid = false;
        while (!pending.empty()) {
            std::vector<std::string> arguments;
            std::size_t consumed = 0;
            const RespParseResult result =
                parse_resp_command(pending, arguments, consumed);
            if (result == RespParseResult::Incomplete) {
                break;
            }
            if (result == RespParseResult::Invalid || consumed == 0 ||
                !apply_replicated(arguments)) {
                std::cerr << "Invalid command received from primary"
                          << std::endl;
                invalid = true;
                break;
            }
            pending.erase(0, consumed);
        }
        if (invalid) {
            break;
        }

        const ssize_t received =
            recv(upstream->socket_fd(), buffer, sizeof(buffer), 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            if (received == -1) {
                perror("replication recv");
            } else {
                std::cerr << "Primary disconnected" << std::endl;
            }
            break;
        }
        pending.append(buffer, static_cast<std::size_t>(received));
    }

    replica_mode.store(false);
    upstream->close();
}
