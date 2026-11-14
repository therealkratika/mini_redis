#include "replication.h"

#include "append_only_log.h"
#include "key_value_store.h"
#include "resp_parser.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <iostream>
#include <netdb.h>
#include <poll.h>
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
    stop();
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
    if (stopping.load()) {
        error = "replication is stopping";
        return false;
    }
    if (replica_mode.load()) {
        error = "already configured to follow a primary";
        return false;
    }
    if (replication_thread.joinable()) {
        replication_thread.join();
    }
    {
        std::lock_guard<std::mutex> state_lock(state_mutex);
        primary_host = host;
        primary_port = port;
        initial_attempt_complete = false;
        initial_attempt_succeeded = false;
        initial_attempt_error.clear();
    }
    replica_mode.store(true);
    set_connection_state(ConnectionState::Connecting);
    try {
        replication_thread = std::thread([this] { replication_loop(); });
    } catch (const std::system_error& exception) {
        replica_mode.store(false);
        set_connection_state(ConnectionState::Disconnected);
        error = std::string("cannot start replication thread: ") +
                exception.what();
        return false;
    }

    std::unique_lock<std::mutex> state_lock(state_mutex);
    state_condition.wait(state_lock, [this] {
        return initial_attempt_complete || stopping.load();
    });
    if (stopping.load()) {
        error = "replication is stopping";
        return false;
    }
    if (!initial_attempt_succeeded) {
        error = initial_attempt_error;
        return false;
    }
    return true;
}

void Replication::stop() {
    stopping.store(true);
    state_condition.notify_all();

    std::shared_ptr<ClientConnection> upstream;
    {
        std::lock_guard<std::mutex> lock(upstream_mutex);
        upstream = upstream_connection;
    }
    if (upstream) {
        upstream->shutdown();
    }

    {
        std::lock_guard<std::mutex> setup_lock(replica_setup_mutex);
        if (replication_thread.joinable()) {
            replication_thread.join();
        }
    }

    replica_mode.store(false);
    set_connection_state(ConnectionState::Disconnected);
    if (upstream) {
        upstream->close();
    }
    {
        std::lock_guard<std::mutex> lock(upstream_mutex);
        upstream_connection.reset();
    }
}

bool Replication::is_replica() const {
    return replica_mode.load();
}

std::string Replication::connection_state() const {
    switch (current_connection_state.load()) {
        case ConnectionState::Connecting:
            return "connecting";
        case ConnectionState::Synchronizing:
            return "synchronizing";
        case ConnectionState::Connected:
            return "connected";
        case ConnectionState::Reconnecting:
            return "reconnecting";
        case ConnectionState::Disconnected:
            return "disconnected";
    }
    return "disconnected";
}

std::size_t Replication::connected_replica_count() const {
    std::lock_guard<std::mutex> lock(mutex);
    return replicas.size();
}

bool Replication::set_upstream_connection(
    const std::shared_ptr<ClientConnection>& connection) {
    std::lock_guard<std::mutex> lock(upstream_mutex);
    if (stopping.load() || upstream_connection) {
        return false;
    }
    upstream_connection = connection;
    return true;
}

void Replication::clear_upstream_connection(
    const std::shared_ptr<ClientConnection>& connection) {
    std::lock_guard<std::mutex> lock(upstream_mutex);
    if (upstream_connection == connection) {
        upstream_connection.reset();
    }
}

void Replication::set_connection_state(ConnectionState state) {
    current_connection_state.store(state);
    state_condition.notify_all();
}

void Replication::complete_initial_attempt(bool success,
                                           const std::string& error) {
    {
        std::lock_guard<std::mutex> lock(state_mutex);
        if (initial_attempt_complete) {
            return;
        }
        initial_attempt_complete = true;
        initial_attempt_succeeded = success;
        initial_attempt_error = error;
    }
    state_condition.notify_all();
}

bool Replication::wait_for_retry(std::chrono::milliseconds delay) {
    std::unique_lock<std::mutex> lock(state_mutex);
    return state_condition.wait_for(lock, delay,
                                    [this] { return stopping.load(); });
}

bool Replication::connect_and_synchronize(
    const std::string& host, const std::string& port,
    std::shared_ptr<ClientConnection>& upstream, std::string& pending,
    std::string& error) {
    upstream.reset();
    pending.clear();
    error.clear();
    set_connection_state(ConnectionState::Connecting);
    if (stopping.load()) {
        error = "replication is stopping";
        return false;
    }

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* addresses = nullptr;
    const int lookup =
        getaddrinfo(host.c_str(), port.c_str(), &hints, &addresses);
    if (lookup != 0) {
        error = std::string("cannot resolve primary: ") +
                gai_strerror(lookup);
        return false;
    }
    const std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> address_list(
        addresses, freeaddrinfo);

    bool connected = false;
    for (addrinfo* address = address_list.get(); address != nullptr;
         address = address->ai_next) {
        const int socket_fd = socket(address->ai_family, address->ai_socktype,
                                     address->ai_protocol);
        if (socket_fd == -1) {
            continue;
        }

#if defined(SO_NOSIGPIPE) && !defined(MSG_NOSIGNAL)
        int no_sigpipe = 1;
        if (setsockopt(socket_fd, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe,
                       sizeof(no_sigpipe)) == -1) {
            close(socket_fd);
            continue;
        }
#endif

        const int original_flags = fcntl(socket_fd, F_GETFL, 0);
        if (original_flags == -1 ||
            fcntl(socket_fd, F_SETFL, original_flags | O_NONBLOCK) == -1) {
            close(socket_fd);
            continue;
        }

        auto candidate = std::make_shared<ClientConnection>(socket_fd);
        if (!set_upstream_connection(candidate)) {
            candidate->close();
            error = "replication is stopping";
            break;
        }
        upstream = candidate;

        int result = connect(socket_fd, address->ai_addr, address->ai_addrlen);
        if (result == -1 &&
            (errno == EINPROGRESS || errno == EINTR)) {
            while (!stopping.load()) {
                pollfd event{};
                event.fd = socket_fd;
                event.events = POLLOUT;
                result = poll(&event, 1, 200);
                if (result == -1 && errno == EINTR) {
                    continue;
                }
                if (result == 0) {
                    continue;
                }
                if (result == -1) {
                    break;
                }

                int socket_error = 0;
                socklen_t error_length = sizeof(socket_error);
                if (getsockopt(socket_fd, SOL_SOCKET, SO_ERROR,
                               &socket_error, &error_length) == -1) {
                    result = -1;
                } else if (socket_error == 0) {
                    result = 0;
                } else {
                    errno = socket_error;
                    result = -1;
                }
                break;
            }
        }

        if (stopping.load()) {
            error = "replication is stopping";
            clear_upstream_connection(candidate);
            candidate->close();
            upstream.reset();
            break;
        }
        if (result == 0 &&
            fcntl(socket_fd, F_SETFL, original_flags) == 0) {
            connected = true;
            break;
        }

        clear_upstream_connection(candidate);
        candidate->close();
        upstream.reset();
    }
    if (!connected) {
        if (error.empty()) {
            error = "cannot connect to primary";
        }
        return false;
    }

    auto fail_connection = [this, &upstream]() {
        if (upstream) {
            upstream->close();
            clear_upstream_connection(upstream);
            upstream.reset();
        }
        return false;
    };

    try {
        const int socket_fd = upstream->socket_fd();
        std::string greeting;
        if (!read_line(socket_fd, greeting) ||
            greeting != "Hello from MiniRedis!\r\n") {
            error = "invalid primary greeting or handshake failed";
            return fail_connection();
        }

        if (!password.empty()) {
            if (!upstream->send(encode_command({"AUTH", password}))) {
                error = "primary authentication failed";
                return fail_connection();
            }
            std::string authentication_response;
            if (!read_line(socket_fd, authentication_response) ||
                authentication_response != "+OK\r\n") {
                error = "primary authentication failed";
                return fail_connection();
            }
        }

        set_connection_state(ConnectionState::Synchronizing);
        if (!upstream->send(encode_command({"REPLICA"}))) {
            error = "replication handshake failed";
            return fail_connection();
        }

        std::string acknowledgement;
        if (!read_line(socket_fd, acknowledgement) ||
            acknowledgement != "+OK\r\n") {
            error = "primary rejected replication handshake";
            return fail_connection();
        }

        std::vector<KeyValueSnapshotEntry> snapshot;
        if (!read_snapshot(socket_fd, snapshot, pending, error)) {
            return fail_connection();
        }
        if (stopping.load()) {
            error = "replication is stopping";
            return fail_connection();
        }
        if (!apply_snapshot(snapshot)) {
            error = "cannot persist primary snapshot";
            return fail_connection();
        }
        if (stopping.load()) {
            error = "replication is stopping";
            return fail_connection();
        }

        set_connection_state(ConnectionState::Connected);
        return true;
    } catch (const std::exception& exception) {
        error = std::string("primary synchronization failed: ") +
                exception.what();
        return fail_connection();
    }
}

void Replication::replication_loop() {
    constexpr std::chrono::milliseconds initial_retry_interval{100};
    constexpr std::chrono::milliseconds maximum_retry_interval{5000};

    std::string host;
    std::string port;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex);
        host = primary_host;
        port = primary_port;
    }

    std::shared_ptr<ClientConnection> upstream;
    std::string pending;
    std::string error;
    bool initially_synchronized = false;

    try {
        initially_synchronized = connect_and_synchronize(
            host, port, upstream, pending, error);
    } catch (const std::exception& exception) {
        error = std::string("primary synchronization failed: ") +
                exception.what();
    } catch (...) {
        error = "primary synchronization failed unexpectedly";
    }

    if (!initially_synchronized) {
        if (upstream) {
            upstream->close();
            clear_upstream_connection(upstream);
        }
        replica_mode.store(false);
        set_connection_state(ConnectionState::Disconnected);
        complete_initial_attempt(false, error);
        return;
    }

    complete_initial_attempt(true, {});
    while (!stopping.load()) {
        error.clear();
        try {
            receive_replication(upstream, pending, error);
        } catch (const std::exception& exception) {
            error = std::string("replication stream failed: ") +
                    exception.what();
        } catch (...) {
            error = "replication stream failed unexpectedly";
        }

        if (upstream) {
            upstream->close();
            clear_upstream_connection(upstream);
            upstream.reset();
        }
        if (stopping.load()) {
            break;
        }
        std::cerr << "Primary connection lost: " << error << std::endl;
        set_connection_state(ConnectionState::Reconnecting);

        auto retry_interval = initial_retry_interval;
        bool reconnected = false;
        while (!stopping.load()) {
            if (wait_for_retry(retry_interval)) {
                break;
            }

            error.clear();
            try {
                reconnected = connect_and_synchronize(
                    host, port, upstream, pending, error);
            } catch (const std::exception& exception) {
                error = std::string("primary synchronization failed: ") +
                        exception.what();
            } catch (...) {
                error = "primary synchronization failed unexpectedly";
            }
            if (reconnected) {
                break;
            }
            if (upstream) {
                upstream->close();
                clear_upstream_connection(upstream);
                upstream.reset();
            }
            if (stopping.load()) {
                break;
            }
            set_connection_state(ConnectionState::Reconnecting);
            std::cerr << "Primary reconnection failed: " << error
                      << std::endl;
            retry_interval =
                std::min(retry_interval * 2, maximum_retry_interval);
        }
        if (!reconnected) {
            break;
        }
    }

    if (upstream) {
        upstream->close();
        clear_upstream_connection(upstream);
    }
    if (stopping.load()) {
        replica_mode.store(false);
        set_connection_state(ConnectionState::Disconnected);
    }
}

void Replication::receive_replication(
    const std::shared_ptr<ClientConnection>& upstream, std::string& pending,
    std::string& error) {
    char buffer[1024];
    while (!stopping.load()) {
        while (!pending.empty() && !stopping.load()) {
            std::vector<std::string> arguments;
            std::size_t consumed = 0;
            const RespParseResult result =
                parse_resp_command(pending, arguments, consumed);
            if (result == RespParseResult::Incomplete) {
                break;
            }
            if (result == RespParseResult::Invalid || consumed == 0 ||
                !apply_replicated(arguments)) {
                error = "invalid command received from primary";
                return;
            }
            pending.erase(0, consumed);
        }

        const ssize_t received =
            recv(upstream->socket_fd(), buffer, sizeof(buffer), 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            error = received == 0
                ? "primary disconnected"
                : "failed to read primary replication stream";
            return;
        }
        pending.append(buffer, static_cast<std::size_t>(received));
    }
    error = "replication is stopping";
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
