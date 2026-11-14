#include "server.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

int checks = 0;
const std::string test_password = "network-test-secret";

void check(bool condition, const char* message) {
    ++checks;
    if (!condition) {
        std::cerr << "FAIL: " << message << std::endl;
        std::exit(1);
    }
}

std::string encode(const std::vector<std::string>& arguments) {
    std::string request = "*" + std::to_string(arguments.size()) + "\r\n";
    for (const auto& argument : arguments) {
        request += "$" + std::to_string(argument.size()) + "\r\n";
        request += argument + "\r\n";
    }
    return request;
}

bool send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t result =
            send(fd, data.data() + sent, data.size() - sent, 0);
        if (result == -1 && errno == EINTR) {
            continue;
        }
        if (result <= 0) {
            return false;
        }
        sent += static_cast<std::size_t>(result);
    }
    return true;
}

bool read_exact(int fd, std::string& data, std::size_t target) {
    while (data.size() < target) {
        char buffer[1024];
        const std::size_t remaining = target - data.size();
        const ssize_t received =
            recv(fd, buffer, std::min(sizeof(buffer), remaining), 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            return false;
        }
        data.append(buffer, static_cast<std::size_t>(received));
    }
    return true;
}

bool read_line(int fd, std::string& line, std::string& raw) {
    raw.clear();
    char character = 0;
    while (raw.size() < 1024 * 1024) {
        if (!read_exact(fd, raw, raw.size() + 1)) {
            return false;
        }
        character = raw.back();
        if (character == '\n') {
            if (raw.size() < 2 || raw[raw.size() - 2] != '\r') {
                return false;
            }
            line.assign(raw.data(), raw.size() - 2);
            return true;
        }
    }
    return false;
}

bool read_frame(int fd, std::string& frame) {
    std::string line;
    std::string raw;
    if (!read_line(fd, line, raw) || line.empty()) {
        return false;
    }
    frame = raw;
    if (line[0] == '+' || line[0] == '-' || line[0] == ':') {
        return true;
    }
    if (line[0] == '$') {
        long long parsed = -1;
        try {
            parsed = std::stoll(line.substr(1));
        } catch (...) {
            return false;
        }
        if (parsed == -1) {
            return true;
        }
        if (parsed < 0) {
            return false;
        }
        std::string body;
        if (!read_exact(fd, body, static_cast<std::size_t>(parsed) + 2) ||
            body.compare(static_cast<std::size_t>(parsed), 2, "\r\n") != 0) {
            return false;
        }
        frame += body;
        return true;
    }
    if (line[0] == '*') {
        long long count = -1;
        try {
            count = std::stoll(line.substr(1));
        } catch (...) {
            return false;
        }
        if (count < 0) {
            return true;
        }
        for (long long i = 0; i < count; ++i) {
            std::string element;
            if (!read_frame(fd, element)) {
                return false;
            }
            frame += element;
        }
        return true;
    }
    return false;
}

int free_port() {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) {
        return -1;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) ==
        -1) {
        close(fd);
        return -1;
    }
    socklen_t length = sizeof(address);
    if (getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) ==
        -1) {
        close(fd);
        return -1;
    }
    const int port = ntohs(address.sin_port);
    close(fd);
    return port;
}

struct ChildServer {
    pid_t pid = -1;

    ChildServer() = default;
    ChildServer(const ChildServer&) = delete;
    ChildServer& operator=(const ChildServer&) = delete;

    ChildServer(ChildServer&& other) noexcept : pid(other.pid) {
        other.pid = -1;
    }

    ChildServer& operator=(ChildServer&& other) noexcept {
        if (this != &other) {
            stop();
            pid = other.pid;
            other.pid = -1;
        }
        return *this;
    }

    ~ChildServer() {
        stop();
    }

    bool stop() {
        if (pid > 0) {
            kill(pid, SIGTERM);
            for (int attempt = 0; attempt < 200; ++attempt) {
                int status = 0;
                const pid_t result = waitpid(pid, &status, WNOHANG);
                if (result == pid) {
                    pid = -1;
                    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
                }
                if (result == -1 && errno != EINTR) {
                    pid = -1;
                    return false;
                }
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(10));
            }
            kill(pid, SIGKILL);
            waitpid(pid, nullptr, 0);
            pid = -1;
            return false;
        }
        return true;
    }
};

ChildServer start_server(int port, const std::filesystem::path& directory,
                         std::size_t worker_count = 4,
                         std::size_t queue_capacity = 0) {
    ChildServer child;
    child.pid = fork();
    if (child.pid == 0) {
        if (chdir(directory.c_str()) == -1) {
            _exit(2);
        }
        const int null_fd = open("/dev/null", O_WRONLY);
        if (null_fd != -1) {
            dup2(null_fd, STDOUT_FILENO);
            dup2(null_fd, STDERR_FILENO);
            close(null_fd);
        }
        Server server(port, worker_count, queue_capacity);
        _exit(server.start() ? 0 : 1);
    }
    return child;
}

int connect_raw_client(int port) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) {
        return -1;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    if (connect(fd, reinterpret_cast<sockaddr*>(&address),
                sizeof(address)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int connect_client(int port) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd == -1) {
            return -1;
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(static_cast<std::uint16_t>(port));
        if (connect(fd, reinterpret_cast<sockaddr*>(&address),
                    sizeof(address)) == 0) {
            std::string greeting;
            std::string raw;
            if (read_line(fd, greeting, raw) &&
                greeting == "Hello from MiniRedis!") {
                return fd;
            }
        }
        close(fd);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return -1;
}

std::string command(int fd, const std::vector<std::string>& arguments) {
    if (!send_all(fd, encode(arguments))) {
        return {};
    }
    std::string response;
    return read_frame(fd, response) ? response : std::string{};
}

std::string info_value(const std::string& response, const std::string& field) {
    const std::string marker = field + ":";
    const std::size_t start = response.find(marker);
    if (start == std::string::npos) {
        return {};
    }
    const std::size_t value_start = start + marker.size();
    const std::size_t end = response.find("\r\n", value_start);
    return end == std::string::npos
        ? std::string{}
        : response.substr(value_start, end - value_start);
}

bool aof_contains_del(const std::filesystem::path& path,
                      const std::string& key) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        return false;
    }
    const std::string contents((std::istreambuf_iterator<char>(input)),
                               std::istreambuf_iterator<char>());
    const std::string record =
        "*2\r\n$3\r\nDEL\r\n$" + std::to_string(key.size()) + "\r\n" +
        key + "\r\n";
    return contents.find(record) != std::string::npos;
}

bool wait_for_aof_del(const std::filesystem::path& path,
                      const std::string& key) {
    for (int attempt = 0; attempt < 200; ++attempt) {
        if (aof_contains_del(path, key)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

bool append_aof_command(const std::filesystem::path& path,
                        const std::vector<std::string>& arguments) {
    std::ofstream output(path, std::ios::binary | std::ios::app);
    if (!output) {
        return false;
    }
    const std::string record = encode(arguments);
    output.write(record.data(), static_cast<std::streamsize>(record.size()));
    output.flush();
    return output.good();
}

void test_background_expiration(ChildServer& server, int port,
                                const std::filesystem::path& directory) {
    const std::string key = "background-expiration-no-access";
    const int client = connect_client(port);
    check(client != -1, "connect for background expiration test");
    check(command(client, {"SET", key, "value"}) == "+OK\r\n" &&
              command(client, {"EXPIRE", key, "1"}) == ":1\r\n",
          "set key with short expiration");
    close(client);

    check(wait_for_aof_del(directory / "appendonly.aof", key),
          "background worker persists expiry without a key access");
    check(server.stop(), "stop server after background expiration");
    server = start_server(port, directory);
    check(server.pid > 0, "restart server after background expiration");

    const int restarted_client = connect_client(port);
    check(restarted_client != -1,
          "connect after restart following background expiration");
    check(command(restarted_client, {"GET", key}) == "$-1\r\n",
          "expired key does not reappear after restart");
    close(restarted_client);
}

void test_tcp_commands(int port) {
    const int client = connect_client(port);
    check(client != -1, "connect to server");
    check(command(client, {"AUTH", "unused"}) ==
              "-ERR AUTH called but no password is configured\r\n",
          "AUTH reports when authentication is disabled");
    check(command(client, {"SET", "name", "Kratika"}) == "+OK\r\n",
          "TCP SET response");
    check(command(client, {"GET", "name"}) == "$7\r\nKratika\r\n",
          "TCP GET response");
    const int additional_client = connect_client(port);
    check(additional_client != -1, "connect an additional INFO client");
    const std::string first_info = command(client, {"INFO"});
    const std::string second_info = command(client, {"INFO"});
    const std::string first_command_count =
        info_value(first_info, "total_commands_processed");
    const std::string second_command_count =
        info_value(second_info, "total_commands_processed");
    const std::string aof_size = info_value(first_info, "aof_size_bytes");
    check(first_info.find("$") == 0 &&
              info_value(first_info, "uptime_in_seconds") != "" &&
              info_value(first_info, "connected_clients") == "2" &&
              info_value(first_info, "total_keys") == "1" &&
              info_value(first_info, "expired_keys") == "0" &&
              info_value(first_info, "role") == "primary" &&
              info_value(first_info, "replication_link_status") ==
                  "disconnected" &&
              info_value(first_info, "connected_replicas") == "0" &&
              !aof_size.empty() && std::stoull(aof_size) > 0 &&
              info_value(first_info, "used_memory_estimate_bytes") == "11",
          "INFO reports measured server, keyspace, replication, AOF and memory metrics");
    check(!first_command_count.empty() && !second_command_count.empty() &&
              std::stoull(second_command_count) ==
                  std::stoull(first_command_count) + 1,
          "INFO command counter includes each processed INFO request");
    close(additional_client);
    check(command(client, {"INFO", "extra"}) ==
              "-ERR wrong number of arguments for 'info' command\r\n",
          "INFO validates argument count");
    check(command(client, {"MSET", "multi-a", "one", "multi-b", "two"}) ==
              "+OK\r\n",
          "TCP MSET response");
    check(command(client, {"MGET", "multi-a", "missing", "multi-b"}) ==
              "*3\r\n$3\r\none\r\n$-1\r\n$3\r\ntwo\r\n",
          "TCP MGET returns ordered values and null for a missing key");
    check(command(client, {"MGET"}) ==
              "-ERR wrong number of arguments for 'mget' command\r\n" &&
              command(client, {"MSET", "odd", "pair", "key"}) ==
                  "-ERR wrong number of arguments for 'mset' command\r\n",
          "TCP MGET and MSET validate argument counts");
    check(command(client, {"INCR", "network-counter"}) == ":1\r\n" &&
              command(client, {"INCR", "network-counter"}) == ":2\r\n" &&
              command(client, {"DECR", "network-counter"}) == ":1\r\n",
          "TCP INCR and DECR return RESP integers");
    check(command(client, {"INCR", "multi-b"}) ==
              "-ERR value is not an integer or out of range\r\n" &&
              command(client, {"INCR"}) ==
                  "-ERR wrong number of arguments for 'incr' command\r\n",
          "TCP integer commands reject invalid values and arity");
    check(command(client, {"DEL", "name"}) == ":1\r\n",
          "TCP DEL response");
    check(command(client, {"GET", "name"}) == "$-1\r\n",
          "TCP GET after DEL");
    check(command(client, {"TTL", "name"}) == ":-2\r\n",
          "TCP TTL missing key");
    check(command(client, {"SET", "ttl-key", "value"}) == "+OK\r\n",
          "TCP SET for TTL");
    check(command(client, {"EXPIRE", "ttl-key", "1"}) == ":1\r\n",
          "TCP EXPIRE");
    check(command(client, {"TTL", "ttl-key"}) == ":1\r\n" ||
              command(client, {"TTL", "ttl-key"}) == ":0\r\n",
          "TCP TTL for expiring key");
    check(command(client, {"NO-SUCH-COMMAND"}) ==
              "-ERR unknown command\r\n",
          "TCP unknown command error");
    check(command(client, {"SET", "missing-value"}) ==
              "-ERR wrong number of arguments for 'set' command\r\n",
          "TCP incorrect argument count error");
    check(command(client, {"GET"}) ==
              "-ERR wrong number of arguments for 'get' command\r\n",
          "TCP GET argument count error");
    check(command(client, {"EXPIRE", "ttl-key", "not-a-number"}) ==
              "-ERR value is not an integer or out of range\r\n",
          "TCP invalid TTL error");
    close(client);

    const int malformed = connect_client(port);
    check(malformed != -1, "connect malformed-request client");
    check(send_all(malformed, "*x\r\n"), "send malformed RESP request");
    std::string malformed_response;
    check(read_frame(malformed, malformed_response) &&
              malformed_response ==
                  "-ERR Protocol error: invalid RESP request\r\n",
          "malformed RESP gets protocol error response");
    close(malformed);

    const int truncated = connect_client(port);
    check(truncated != -1, "connect truncated-request client");
    check(send_all(truncated, "*2\r\n$3\r\nGET\r\n$"), "send partial RESP");
    shutdown(truncated, SHUT_WR);
    std::string truncated_response;
    check(read_frame(truncated, truncated_response) &&
              truncated_response ==
                  "-ERR Protocol error: incomplete RESP request\r\n",
          "truncated RESP gets protocol error response");
    close(truncated);

    const int disconnected = connect_client(port);
    check(disconnected != -1, "connect client that disconnects early");
    close(disconnected);
    const int after_disconnect = connect_client(port);
    check(after_disconnect != -1 &&
              command(after_disconnect, {"PING"}) == "+PONG\r\n",
          "server remains healthy after client disconnect");
    close(after_disconnect);
}

void test_authentication(int primary_port, int replica_port) {
    const int client = connect_client(primary_port);
    check(client != -1, "connect to authenticated primary");
    check(command(client, {"PING"}) == "+PONG\r\n",
          "PING is allowed before authentication");
    check(command(client, {"GET", "auth-key"}) ==
              "-NOAUTH Authentication required.\r\n",
          "data commands require authentication");
    check(command(client, {"SET", "auth-key", "value"}) ==
              "-NOAUTH Authentication required.\r\n",
          "writes require authentication");
    check(command(client, {"AUTH"}) ==
              "-ERR wrong number of arguments for 'auth' command\r\n" &&
              command(client, {"AUTH", "wrong-password"}) ==
                  "-ERR invalid password\r\n",
          "AUTH validates arity and rejects invalid credentials");
    check(command(client, {"SET", "auth-key", "value"}) ==
              "-NOAUTH Authentication required.\r\n",
          "invalid credentials do not authenticate the connection");
    check(command(client, {"AUTH", test_password}) == "+OK\r\n" &&
              command(client, {"SET", "auth-key", "replicated-value"}) ==
                  "+OK\r\n",
          "valid credentials authenticate the connection");
    close(client);

    const int separate_client = connect_client(primary_port);
    check(separate_client != -1, "connect second authenticated client");
    check(command(separate_client, {"GET", "auth-key"}) ==
              "-NOAUTH Authentication required.\r\n",
          "authentication state is isolated per connection");
    check(command(separate_client, {"AUTH", test_password}) == "+OK\r\n" &&
              command(separate_client, {"GET", "auth-key"}) ==
                  "$16\r\nreplicated-value\r\n",
          "authenticated connection can read protected data");
    close(separate_client);

    const int replica_admin = connect_client(replica_port);
    check(replica_admin != -1, "connect to authenticated replica");
    check(command(replica_admin,
                  {"REPLICAOF", "127.0.0.1",
                   std::to_string(primary_port)}) ==
              "-NOAUTH Authentication required.\r\n",
          "replication configuration requires authentication");
    check(command(replica_admin, {"AUTH", test_password}) == "+OK\r\n" &&
              command(replica_admin,
                      {"REPLICAOF", "127.0.0.1",
                       std::to_string(primary_port)}) == "+OK\r\n",
          "authenticated replica can configure its primary");
    close(replica_admin);

    const int replica_reader = connect_client(replica_port);
    check(replica_reader != -1, "connect to authenticated replica reader");
    check(command(replica_reader, {"GET", "auth-key"}) ==
              "-NOAUTH Authentication required.\r\n",
          "replica requires client authentication too");
    check(command(replica_reader, {"AUTH", test_password}) == "+OK\r\n",
          "client authenticates to replica");
    std::string replicated_value;
    for (int attempt = 0; attempt < 100; ++attempt) {
        replicated_value = command(replica_reader, {"GET", "auth-key"});
        if (replicated_value == "$16\r\nreplicated-value\r\n") {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(replicated_value == "$16\r\nreplicated-value\r\n",
          "replica authenticates upstream and receives the snapshot");
    close(replica_reader);
}

void test_simultaneous_clients(int port) {
    constexpr std::size_t client_count = 24;
    std::vector<std::string> responses(client_count);
    std::vector<std::thread> clients;
    clients.reserve(client_count);
    for (std::size_t i = 0; i < client_count; ++i) {
        clients.emplace_back([&, i] {
            const int client = connect_client(port);
            if (client == -1) {
                responses[i] = "connection failed";
                return;
            }
            responses[i] = command(client, {"PING"});
            close(client);
        });
    }
    for (std::thread& client : clients) {
        client.join();
    }

    bool all_succeeded = true;
    for (const std::string& response : responses) {
        all_succeeded = all_succeeded && response == "+PONG\r\n";
    }
    check(all_succeeded,
          "worker pool serves many simultaneous client connections");
}

void test_queue_saturation(ChildServer& server, int port) {
    const int active_client = connect_client(port);
    check(active_client != -1,
          "start client occupying the only worker");
    const int queued_client = connect_raw_client(port);
    check(queued_client != -1,
          "connect client to fill bounded queue");
    std::string queued_greeting;
    std::string queued_greeting_raw;
    check(read_line(queued_client, queued_greeting, queued_greeting_raw) &&
              queued_greeting == "Hello from MiniRedis!",
          "queued client receives greeting before worker dispatch");

    const int rejected_client = connect_raw_client(port);
    check(rejected_client != -1,
          "connect client while worker queue is saturated");
    timeval receive_timeout{2, 0};
    check(setsockopt(rejected_client, SOL_SOCKET, SO_RCVTIMEO,
                     &receive_timeout, sizeof(receive_timeout)) == 0,
          "set timeout for saturation rejection response");
    std::string rejected_greeting;
    std::string rejected_greeting_raw;
    check(read_line(rejected_client, rejected_greeting,
                    rejected_greeting_raw) &&
              rejected_greeting == "Hello from MiniRedis!",
          "saturated client receives greeting before rejection");
    std::string rejection;
    check(read_frame(rejected_client, rejection) &&
              rejection == "-ERR server busy\r\n",
          "queue saturation rejects and closes excess client");
    close(rejected_client);

    check(server.stop(),
          "server shuts down gracefully with active and queued clients");
    char byte = 0;
    check(recv(active_client, &byte, 1, 0) <= 0,
          "shutdown closes active client socket");
    check(recv(queued_client, &byte, 1, 0) <= 0,
          "shutdown closes queued client socket");
    close(active_client);
    close(queued_client);
}

void test_persistence_error(int port,
                            const std::filesystem::path& directory) {
    const auto log_path = directory / "appendonly.aof";
    const auto backup_path = directory / "appendonly.saved";
    if (std::filesystem::exists(log_path)) {
        std::filesystem::rename(log_path, backup_path);
    }
    std::filesystem::create_directory(log_path);

    const int client = connect_client(port);
    check(client != -1, "connect for persistence error test");
    check(command(client, {"SET", "must-not-write", "value"}) ==
              "-ERR persistence failure\r\n",
          "TCP persistence failure returns Redis error");
    check(command(client, {"GET", "must-not-write"}) == "$-1\r\n",
          "failed persistent mutation is not applied");
    check(command(client, {"PING"}) == "+PONG\r\n",
          "server survives persistence error");
    close(client);
}

void test_pub_sub(int port) {
    const int subscriber_one = connect_client(port);
    const int subscriber_two = connect_client(port);
    check(subscriber_one != -1 && subscriber_two != -1,
          "connect Pub/Sub clients");
    check(command(subscriber_one, {"SUBSCRIBE", "events"}) ==
              "*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n",
          "SUBSCRIBE acknowledgement");
    check(command(subscriber_two, {"SUBSCRIBE", "events"}) ==
              "*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n",
          "second SUBSCRIBE acknowledgement");

    const int publisher = connect_client(port);
    check(publisher != -1, "connect Pub/Sub publisher");
    check(command(publisher, {"PUBLISH", "events", "hello clients"}) ==
              ":2\r\n",
          "PUBLISH subscriber count");
    const std::string expected =
        "*3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n$13\r\nhello clients\r\n";
    std::string message;
    check(read_frame(subscriber_one, message) && message == expected,
          "first subscriber receives message frame");
    check(read_frame(subscriber_two, message) && message == expected,
          "second subscriber receives message frame");
    close(publisher);
    close(subscriber_one);
    close(subscriber_two);
}

void test_replication(int primary_port, int replica_port,
                      const std::filesystem::path& primary_directory,
                      const std::filesystem::path& replica_directory) {
    const int primary = connect_client(primary_port);
    check(primary != -1, "connect primary");
    check(command(primary, {"SET", "existing-key", "from-primary"}) ==
              "+OK\r\n",
          "seed primary data before replica connects");
    check(command(primary, {"SET", "existing-expiring", "ttl-value"}) ==
              "+OK\r\n",
          "seed expiring primary data before replica connects");
    check(command(primary, {"EXPIRE", "existing-expiring", "600"}) ==
              ":1\r\n",
          "set expiry on primary data before replica connects");

    const std::string large_value(8 * 1024 * 1024, 'x');
    check(command(primary, {"SET", "large-key", large_value}) == "+OK\r\n",
          "seed large primary value before replica connects");

    const int replica_admin = connect_client(replica_port);
    check(replica_admin != -1, "connect replica");
    check(command(replica_admin, {"SET", "stale-replica-key", "stale"}) ==
              "+OK\r\n",
          "seed stale replica data before synchronization");

    const auto replica_log = replica_directory / "appendonly.aof";
    const auto saved_replica_log = replica_directory / "appendonly.saved";
    std::filesystem::rename(replica_log, saved_replica_log);
    std::filesystem::create_directory(replica_log);
    check(command(replica_admin,
                  {"REPLICAOF", "127.0.0.1",
                   std::to_string(primary_port)}) ==
              "-ERR cannot persist primary snapshot\r\n",
          "replica reports snapshot persistence failure");
    check(command(replica_admin, {"GET", "stale-replica-key"}) ==
              "$5\r\nstale\r\n",
          "failed snapshot leaves existing replica data unchanged");
    check(command(replica_admin, {"SET", "failed-sync-write", "value"}) ==
              "-ERR persistence failure\r\n",
          "failed snapshot leaves replica out of read-only mode");
    std::filesystem::remove(replica_log);
    std::filesystem::rename(saved_replica_log, replica_log);

    std::string sync_response;
    std::thread synchronizer([&] {
        sync_response = command(
            replica_admin,
            {"REPLICAOF", "127.0.0.1", std::to_string(primary_port)});
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    check(command(primary, {"SET", "during-sync", "preserved"}) == "+OK\r\n",
          "primary accepts write while replica synchronizes");
    synchronizer.join();
    check(sync_response == "+OK\r\n",
          "configure replica with REPLICAOF and complete snapshot");
    check(command(replica_admin,
                  {"REPLICAOF", "127.0.0.1",
                   std::to_string(primary_port)}) ==
              "-ERR already configured to follow a primary\r\n",
          "replica does not create duplicate replication threads");

    check(command(primary, {"SET", "replica-key", "replicated"}) == "+OK\r\n",
          "primary SET");
    check(command(primary, {"SET", "delete-key", "remove"}) == "+OK\r\n",
          "primary SET before DEL");
    check(command(primary, {"SET", "expiring-key", "short-lived"}) ==
              "+OK\r\n",
          "primary SET before EXPIRE");
    check(command(primary, {"EXPIRE", "expiring-key", "1"}) == ":1\r\n",
          "primary EXPIRE");
    check(command(primary, {"DEL", "delete-key"}) == ":1\r\n",
          "primary DEL");
    check(command(primary, {"MSET", "replicated-a", "10",
                            "replicated-b", "20"}) == "+OK\r\n" &&
              command(primary, {"INCR", "replicated-a"}) == ":11\r\n" &&
              command(primary, {"DECR", "replicated-b"}) == ":19\r\n",
          "primary replicates multi-key and integer string commands");
    check(command(primary, {"SET", "replicated-expiring-counter", "5"}) ==
              "+OK\r\n" &&
              command(primary,
                      {"EXPIRE", "replicated-expiring-counter", "600"}) ==
                  ":1\r\n" &&
              command(primary, {"INCR", "replicated-expiring-counter"}) ==
                  ":6\r\n",
          "primary increments an expiring replicated value");

    const int replica_reader = connect_client(replica_port);
    check(replica_reader != -1, "connect replica reader");
    bool replicated = false;
    for (int attempt = 0; attempt < 50; ++attempt) {
        const std::string value = command(replica_reader,
                                          {"GET", "replica-key"});
        if (value == "$10\r\nreplicated\r\n") {
            replicated = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(replicated, "replica receives primary SET");
    const std::string primary_info = command(primary, {"INFO"});
    const std::string replica_info = command(replica_reader, {"INFO"});
    check(info_value(primary_info, "role") == "primary" &&
              info_value(primary_info, "replication_link_status") ==
                  "connected" &&
              std::stoull(
                  info_value(primary_info, "connected_replicas")) == 1,
          "primary INFO reports connected replica links");
    check(info_value(replica_info, "role") == "replica" &&
              info_value(replica_info, "replication_link_status") ==
                  "connected" &&
              info_value(replica_info, "replication_connection_state") ==
                  "connected",
          "replica INFO reports its active upstream connection");
    bool string_commands_replicated = false;
    for (int attempt = 0; attempt < 50; ++attempt) {
        const std::string values = command(
            replica_reader, {"MGET", "replicated-a", "replicated-b"});
        if (values == "*2\r\n$2\r\n11\r\n$2\r\n19\r\n") {
            string_commands_replicated = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(string_commands_replicated,
          "replica applies MSET, INCR, and DECR in order");
    const std::string expiring_counter =
        command(replica_reader, {"GET", "replicated-expiring-counter"});
    check(expiring_counter == "$1\r\n6\r\n",
          "replica receives the final incremented expiring value");
    const std::string replicated_counter_ttl =
        command(replica_reader, {"TTL", "replicated-expiring-counter"});
    const int replicated_counter_ttl_seconds =
        std::stoi(replicated_counter_ttl.substr(1));
    check(replicated_counter_ttl_seconds > 590 &&
              replicated_counter_ttl_seconds <= 600,
          "replication preserves the incremented key expiration");
    check(command(replica_reader, {"GET", "existing-key"}) ==
              "$12\r\nfrom-primary\r\n",
          "replica receives keys that predate its connection");
    check(command(replica_reader, {"GET", "during-sync"}) ==
              "$9\r\npreserved\r\n",
          "replica receives write concurrent with synchronization");
    check(command(replica_reader, {"GET", "stale-replica-key"}) ==
              "$-1\r\n",
          "snapshot removes stale replica-only keys");
    check(command(replica_reader, {"GET", "large-key"}) ==
              "$" + std::to_string(large_value.size()) + "\r\n" +
                  large_value + "\r\n",
          "replica receives large snapshot value without framing corruption");
    check(command(replica_reader, {"GET", "existing-expiring"}) ==
              "$9\r\nttl-value\r\n",
          "replica receives expiring snapshot key");
    const std::string snapshot_ttl =
        command(replica_reader, {"TTL", "existing-expiring"});
    const int remaining_ttl = std::stoi(snapshot_ttl.substr(1));
    check(remaining_ttl > 590 && remaining_ttl <= 600,
          "replica receives snapshot expiration timestamp");
    check(command(replica_reader, {"GET", "delete-key"}) == "$-1\r\n",
          "replica receives primary DEL");
    check(command(replica_reader, {"GET", "expiring-key"}) ==
              "$11\r\nshort-lived\r\n",
          "replica receives primary EXPIRE");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    check(wait_for_aof_del(primary_directory / "appendonly.aof",
                           "expiring-key"),
          "primary persists its background expiration");
    check(wait_for_aof_del(replica_directory / "appendonly.aof",
                           "expiring-key"),
          "replica persists the replicated background expiration");
    check(command(replica_reader, {"GET", "expiring-key"}) == "$-1\r\n",
          "replicated expiration removes key");
    check(command(replica_reader, {"SET", "local", "write"}) ==
              "-READONLY replica accepts writes only from its primary\r\n",
          "replica rejects local writes");
    check(command(replica_reader, {"MSET", "local-a", "1", "local-b", "2"}) ==
              "-READONLY replica accepts writes only from its primary\r\n" &&
              command(replica_reader, {"INCR", "replicated-a"}) ==
                  "-READONLY replica accepts writes only from its primary\r\n" &&
              command(replica_reader, {"DECR", "replicated-b"}) ==
                  "-READONLY replica accepts writes only from its primary\r\n",
          "replica rejects all new local string mutations");
    close(replica_reader);
    close(primary);
    close(replica_admin);
}

void test_primary_disconnect(
    ChildServer& primary, int primary_port, ChildServer& replica_server,
    int replica_port,
    const std::filesystem::path& primary_directory,
    const std::filesystem::path& replica_directory) {
    check(primary.stop(), "primary shuts down gracefully");
    const int replica_client = connect_client(replica_port);
    check(replica_client != -1,
          "connect to replica after primary disconnect");

    bool reconnecting = false;
    for (int attempt = 0; attempt < 100; ++attempt) {
        const std::string info = command(replica_client, {"INFO"});
        if (info_value(info, "role") == "replica" &&
            info_value(info, "replication_connection_state") ==
                "reconnecting") {
            reconnecting = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(reconnecting,
          "replica reports reconnecting after its primary disconnects");
    check(command(replica_client, {"SET", "after-disconnect", "local"}) ==
              "-READONLY replica accepts writes only from its primary\r\n",
          "replica remains read-only while its primary is unavailable");

    const auto snapshot_blocker =
        replica_directory / ("appendonly.aof.tmp." +
                             std::to_string(replica_server.pid));
    check(std::filesystem::create_directory(snapshot_blocker),
          "block replica snapshot persistence during reconnect");
    check(append_aof_command(primary_directory / "appendonly.aof",
                             {"SET", "recovered-after-restart",
                              "fresh-snapshot"}),
          "add data to the stopped primary AOF before restart");
    primary = start_server(primary_port, primary_directory);
    check(primary.pid > 0, "restart primary from its persisted dataset");

    const int primary_reader = connect_client(primary_port);
    check(primary_reader != -1, "connect to restarted primary");

    bool saw_sync_attempt = false;
    bool sync_failure_reported = false;
    for (int attempt = 0; attempt < 5000; ++attempt) {
        const std::string info = command(replica_client, {"INFO"});
        const std::string state =
            info_value(info, "replication_connection_state");
        if (state == "synchronizing") {
            saw_sync_attempt = true;
        } else if (saw_sync_attempt && state == "reconnecting") {
            sync_failure_reported = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const std::string failed_sync_info =
        command(replica_client, {"INFO"});
    check(sync_failure_reported &&
              info_value(failed_sync_info,
                         "replication_connection_state") ==
                  "reconnecting" &&
              info_value(failed_sync_info, "replication_link_status") ==
                  "disconnected",
          "failed reconnect snapshot remains visibly disconnected");
    check(command(replica_client, {"GET", "existing-key"}) ==
                  "$12\r\nfrom-primary\r\n" &&
              command(replica_client,
                      {"GET", "recovered-after-restart"}) ==
                  "$-1\r\n",
          "failed reconnect snapshot preserves the last complete dataset");
    std::filesystem::remove(snapshot_blocker);

    bool recovered = false;
    for (int attempt = 0; attempt < 500; ++attempt) {
        const std::string replica_info = command(replica_client, {"INFO"});
        const std::string value =
            command(replica_client, {"GET", "recovered-after-restart"});
        if (info_value(replica_info, "role") == "replica" &&
            info_value(replica_info, "replication_link_status") ==
                "connected" &&
            info_value(replica_info, "replication_connection_state") ==
                "connected" &&
            value == "$14\r\nfresh-snapshot\r\n") {
            recovered = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(command(primary_reader, {"GET", "recovered-after-restart"}) ==
              "$14\r\nfresh-snapshot\r\n",
          "restarted primary replays its persisted dataset");
    check(recovered,
          "replica reconnects and installs a fresh primary snapshot");
    check(info_value(command(primary_reader, {"INFO"}),
                     "connected_replicas") == "1",
          "reconnected replica is registered only once");
    check(command(primary_reader, {"SET", "after-reconnect-stream",
                                   "streamed"}) == "+OK\r\n",
          "restarted primary accepts post-reconnect mutations");
    bool streamed = false;
    for (int attempt = 0; attempt < 100; ++attempt) {
        if (command(replica_client, {"GET", "after-reconnect-stream"}) ==
            "$8\r\nstreamed\r\n") {
            streamed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(streamed,
          "replica resumes mutation streaming after fresh synchronization");
    close(primary_reader);
    close(replica_client);
}

void test_authenticated_primary_reconnect(
    ChildServer& primary, int primary_port, int replica_port,
    const std::filesystem::path& primary_directory) {
    const int replica = connect_client(replica_port);
    check(replica != -1, "connect to authenticated replica for reconnect test");
    check(command(replica, {"AUTH", test_password}) == "+OK\r\n",
          "authenticate client before authenticated reconnect test");

    check(primary.stop(), "authenticated primary shuts down gracefully");
    bool reconnecting = false;
    for (int attempt = 0; attempt < 100; ++attempt) {
        const std::string info = command(replica, {"INFO"});
        if (info_value(info, "replication_connection_state") ==
            "reconnecting") {
            reconnecting = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(reconnecting,
          "authenticated replica reports reconnecting after primary shutdown");
    check(append_aof_command(primary_directory / "appendonly.aof",
                             {"SET", "auth-reconnected-key",
                              "authenticated-snapshot"}),
          "add data to authenticated primary AOF before restart");

    check(setenv("MINIREDIS_PASSWORD", test_password.c_str(), 1) == 0,
          "restore password for authenticated primary restart");
    primary = start_server(primary_port, primary_directory);
    unsetenv("MINIREDIS_PASSWORD");
    check(primary.pid > 0, "restart password-protected primary");

    const int primary_reader = connect_client(primary_port);
    check(primary_reader != -1, "connect to restarted authenticated primary");
    check(command(primary_reader, {"AUTH", test_password}) == "+OK\r\n",
          "authenticate to restarted primary");
    bool recovered = false;
    for (int attempt = 0; attempt < 500; ++attempt) {
        const std::string info = command(replica, {"INFO"});
        const std::string value =
            command(replica, {"GET", "auth-reconnected-key"});
        if (info_value(info, "replication_connection_state") ==
                "connected" &&
            value == "$22\r\nauthenticated-snapshot\r\n") {
            recovered = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(recovered,
          "replica re-authenticates and synchronizes after primary restart");
    close(primary_reader);
    close(replica);
}

void test_empty_snapshot(int empty_primary_port, int replica_port) {
    const int replica_admin = connect_client(replica_port);
    check(replica_admin != -1,
          "connect replica before empty snapshot synchronization");
    check(command(replica_admin, {"SET", "empty-snapshot-stale", "value"}) ==
              "+OK\r\n",
          "seed replica data before empty snapshot");
    check(command(replica_admin,
                  {"REPLICAOF", "127.0.0.1",
                   std::to_string(empty_primary_port)}) == "+OK\r\n",
          "configure replica from empty primary");
    close(replica_admin);

    const int reader = connect_client(replica_port);
    check(reader != -1, "connect replica after empty snapshot");
    check(command(reader, {"GET", "empty-snapshot-stale"}) == "$-1\r\n",
          "empty snapshot clears stale replica data");
    check(command(reader, {"SET", "empty-sync-write", "no"}) ==
              "-READONLY replica accepts writes only from its primary\r\n",
          "replica follows empty primary after synchronization");
    close(reader);
}

}  // namespace

int main() {
    unsetenv("MINIREDIS_PASSWORD");
    const int primary_port = free_port();
    int replica_port = free_port();
    while (replica_port == primary_port) {
        replica_port = free_port();
    }
    int empty_primary_port = free_port();
    while (empty_primary_port == primary_port ||
           empty_primary_port == replica_port) {
        empty_primary_port = free_port();
    }
    int queue_test_port = free_port();
    while (queue_test_port == primary_port ||
           queue_test_port == replica_port ||
           queue_test_port == empty_primary_port) {
        queue_test_port = free_port();
    }
    int expiration_test_port = free_port();
    while (expiration_test_port == primary_port ||
           expiration_test_port == replica_port ||
           expiration_test_port == empty_primary_port ||
           expiration_test_port == queue_test_port) {
        expiration_test_port = free_port();
    }
    int auth_primary_port = free_port();
    while (auth_primary_port == primary_port ||
           auth_primary_port == replica_port ||
           auth_primary_port == empty_primary_port ||
           auth_primary_port == queue_test_port ||
           auth_primary_port == expiration_test_port) {
        auth_primary_port = free_port();
    }
    int auth_replica_port = free_port();
    while (auth_replica_port == primary_port ||
           auth_replica_port == replica_port ||
           auth_replica_port == empty_primary_port ||
           auth_replica_port == queue_test_port ||
           auth_replica_port == expiration_test_port ||
           auth_replica_port == auth_primary_port) {
        auth_replica_port = free_port();
    }
    int empty_replica_port = free_port();
    while (empty_replica_port == primary_port ||
           empty_replica_port == replica_port ||
           empty_replica_port == empty_primary_port ||
           empty_replica_port == queue_test_port ||
           empty_replica_port == expiration_test_port ||
           empty_replica_port == auth_primary_port ||
           empty_replica_port == auth_replica_port) {
        empty_replica_port = free_port();
    }
    check(primary_port > 0 && replica_port > 0 && empty_primary_port > 0 &&
              queue_test_port > 0 && expiration_test_port > 0 &&
              auth_primary_port > 0 && auth_replica_port > 0 &&
              empty_replica_port > 0,
          "allocate test ports");

    const auto root = std::filesystem::path("/tmp") /
        ("miniredis-network-" + std::to_string(getpid()));
    const auto primary_directory = root / "primary";
    const auto replica_directory = root / "replica";
    const auto empty_primary_directory = root / "empty-primary";
    const auto queue_test_directory = root / "queue-test";
    const auto expiration_test_directory = root / "expiration-test";
    const auto auth_primary_directory = root / "auth-primary";
    const auto auth_replica_directory = root / "auth-replica";
    const auto empty_replica_directory = root / "empty-replica";
    std::filesystem::create_directories(primary_directory);
    std::filesystem::create_directories(replica_directory);
    std::filesystem::create_directories(empty_primary_directory);
    std::filesystem::create_directories(queue_test_directory);
    std::filesystem::create_directories(expiration_test_directory);
    std::filesystem::create_directories(auth_primary_directory);
    std::filesystem::create_directories(auth_replica_directory);
    std::filesystem::create_directories(empty_replica_directory);

    {
        ChildServer primary = start_server(primary_port, primary_directory);
        check(primary.pid > 0, "start primary server process");
        ChildServer replica = start_server(replica_port, replica_directory);
        check(replica.pid > 0, "start replica server process");
        ChildServer empty_primary =
            start_server(empty_primary_port, empty_primary_directory);
        check(empty_primary.pid > 0, "start empty primary server process");
        ChildServer empty_replica =
            start_server(empty_replica_port, empty_replica_directory);
        check(empty_replica.pid > 0, "start empty-snapshot replica process");
        ChildServer queue_test =
            start_server(queue_test_port, queue_test_directory, 1, 1);
        check(queue_test.pid > 0, "start bounded-queue test server");
        ChildServer expiration_test =
            start_server(expiration_test_port, expiration_test_directory);
        check(expiration_test.pid > 0, "start expiration test server");
        test_tcp_commands(primary_port);
        test_background_expiration(expiration_test, expiration_test_port,
                                   expiration_test_directory);
        test_simultaneous_clients(primary_port);
        test_pub_sub(primary_port);
        test_replication(primary_port, replica_port, primary_directory,
                         replica_directory);
        test_primary_disconnect(primary, primary_port, replica, replica_port,
                                primary_directory, replica_directory);
        test_persistence_error(primary_port, primary_directory);
        test_empty_snapshot(empty_primary_port, empty_replica_port);
        test_queue_saturation(queue_test, queue_test_port);
        check(setenv("MINIREDIS_PASSWORD", test_password.c_str(), 1) == 0,
              "configure test password for child servers");
        ChildServer auth_primary =
            start_server(auth_primary_port, auth_primary_directory);
        check(auth_primary.pid > 0, "start password-protected primary");
        ChildServer auth_replica =
            start_server(auth_replica_port, auth_replica_directory);
        check(auth_replica.pid > 0, "start password-protected replica");
        unsetenv("MINIREDIS_PASSWORD");
        test_authentication(auth_primary_port, auth_replica_port);
        test_authenticated_primary_reconnect(
            auth_primary, auth_primary_port, auth_replica_port,
            auth_primary_directory);
    }

    std::filesystem::remove_all(root);
    std::cout << "Passed " << checks << " network checks" << std::endl;
}
