#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <netdb.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

constexpr char key_prefix[] = "miniredis-bench:";
constexpr char warmup_key_prefix[] = "miniredis-bench-warmup:";

struct Options {
    std::string host = "localhost";
    std::string port = "6380";
    std::size_t requests = 10000;
    std::size_t clients = 1;
    std::size_t warmup = 100;
    std::size_t value_size = 32;
};

struct ClientResult {
    std::size_t attempted = 0;
    std::size_t successful = 0;
    std::size_t failed = 0;
    std::string error;
    std::vector<std::uint64_t> latency_ns;
};

struct Result {
    std::size_t requested = 0;
    std::size_t attempted = 0;
    std::size_t successful = 0;
    std::size_t failed = 0;
    std::size_t unattempted = 0;
    double requests_per_second = 0;
    double average_latency_us = 0;
    double p50_latency_us = 0;
    double p95_latency_us = 0;
    double p99_latency_us = 0;
    double elapsed_seconds = 0;
    std::string error;
};

bool parse_size(const char* text, std::size_t& value, bool allow_zero = false) {
    const std::string input(text);
    const char* begin = input.data();
    const char* end = begin + input.size();
    const auto parsed = std::from_chars(begin, end, value);
    return begin != end && parsed.ec == std::errc{} && parsed.ptr == end &&
           (allow_zero || value > 0);
}

bool parse_options(int argc, char* argv[], Options& options) {
    for (int i = 1; i < argc; ++i) {
        const std::string option(argv[i]);
        if (option == "--help") {
            std::cout << "Usage: miniredis-benchmark [--host HOST] "
                         "[--port PORT] [--requests COUNT] [--clients COUNT] "
                         "[--warmup COUNT] [--value-size BYTES]\n";
            return false;
        }
        if (i + 1 == argc) {
            std::cerr << "Missing value for " << option << '\n';
            return false;
        }

        const char* value = argv[++i];
        if (option == "--host") {
            options.host = value;
        } else if (option == "--port") {
            std::size_t port_number = 0;
            if (!parse_size(value, port_number) || port_number > 65535) {
                std::cerr << "Invalid port: " << value << '\n';
                return false;
            }
            options.port = value;
        } else if (option == "--requests") {
            if (!parse_size(value, options.requests)) {
                std::cerr << "Invalid request count: " << value << '\n';
                return false;
            }
        } else if (option == "--clients") {
            if (!parse_size(value, options.clients)) {
                std::cerr << "Invalid client count: " << value << '\n';
                return false;
            }
        } else if (option == "--warmup") {
            if (!parse_size(value, options.warmup, true)) {
                std::cerr << "Invalid warm-up count: " << value << '\n';
                return false;
            }
        } else if (option == "--value-size") {
            if (!parse_size(value, options.value_size, true)) {
                std::cerr << "Invalid value size: " << value << '\n';
                return false;
            }
        } else {
            std::cerr << "Unknown option: " << option << '\n';
            return false;
        }
    }

    if (options.clients > options.requests) {
        options.clients = options.requests;
    }
    return true;
}

int connect_to_server(const Options& options, std::string& error) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* addresses = nullptr;
    const int lookup = getaddrinfo(options.host.c_str(), options.port.c_str(),
                                   &hints, &addresses);
    if (lookup != 0) {
        error = "Unable to resolve server: " + std::string(gai_strerror(lookup));
        return -1;
    }

    int fd = -1;
    int last_error = 0;
    for (addrinfo* address = addresses; address != nullptr;
         address = address->ai_next) {
        fd = socket(address->ai_family, address->ai_socktype,
                    address->ai_protocol);
        if (fd == -1) {
            last_error = errno;
            continue;
        }
        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0) {
            break;
        }
        last_error = errno;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(addresses);
    if (fd == -1) {
        error = "Unable to connect benchmark client: " +
                std::string(std::strerror(last_error));
    }
    return fd;
}

class RespReader {
public:
    explicit RespReader(int fd) : fd(fd) {}

    bool read_line(std::string& line) {
        line.clear();
        char character = 0;
        while (line.size() <= 1024 * 1024) {
            if (!read_exact(&character, 1)) {
                return false;
            }
            if (character == '\n') {
                if (line.empty() || line.back() != '\r') {
                    return false;
                }
                line.pop_back();
                return true;
            }
            line += character;
        }
        return false;
    }

    bool read_response(bool expect_bulk, const std::string& expected_value) {
        std::string line;
        if (!read_line(line) || line.empty()) {
            return false;
        }
        if (!expect_bulk) {
            return line == "+OK";
        }

        if (line[0] != '$') {
            return false;
        }
        std::size_t length = 0;
        const char* begin = line.data() + 1;
        const char* end = line.data() + line.size();
        const auto parsed = std::from_chars(begin, end, length);
        if (begin == end || parsed.ec != std::errc{} || parsed.ptr != end ||
            length != expected_value.size()) {
            return false;
        }

        std::array<char, 4096> chunk{};
        std::size_t offset = 0;
        while (offset < length) {
            const std::size_t chunk_size =
                std::min(chunk.size(), length - offset);
            if (!read_exact(chunk.data(), chunk_size) ||
                std::memcmp(chunk.data(), expected_value.data() + offset,
                            chunk_size) != 0) {
                return false;
            }
            offset += chunk_size;
        }

        char terminator[2]{};
        return read_exact(terminator, sizeof(terminator)) &&
               terminator[0] == '\r' && terminator[1] == '\n';
    }

private:
    bool read_exact(char* output, std::size_t length) {
        std::size_t copied = 0;
        while (copied < length) {
            if (buffer_offset == buffer_size && !fill_buffer()) {
                return false;
            }
            const std::size_t available = buffer_size - buffer_offset;
            const std::size_t amount = std::min(available, length - copied);
            std::memcpy(output + copied, buffer.data() + buffer_offset, amount);
            buffer_offset += amount;
            copied += amount;
        }
        return true;
    }

    bool fill_buffer() {
        while (true) {
            const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
            if (received == -1 && errno == EINTR) {
                continue;
            }
            if (received <= 0) {
                return false;
            }
            buffer_offset = 0;
            buffer_size = static_cast<std::size_t>(received);
            return true;
        }
    }

    int fd;
    std::array<char, 4096> buffer{};
    std::size_t buffer_offset = 0;
    std::size_t buffer_size = 0;
};

bool send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
#ifdef MSG_NOSIGNAL
        constexpr int send_flags = MSG_NOSIGNAL;
#else
        constexpr int send_flags = 0;
#endif
        const ssize_t result = send(fd, data.data() + sent,
                                    data.size() - sent, send_flags);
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

std::string encode_command(const std::string& command,
                           const std::string& key,
                           const std::string* command_value = nullptr) {
    const std::size_t count = command_value == nullptr ? 2 : 3;
    std::string request = "*" + std::to_string(count) + "\r\n";
    request += "$" + std::to_string(command.size()) + "\r\n" + command +
               "\r\n";
    request += "$" + std::to_string(key.size()) + "\r\n" + key + "\r\n";
    if (command_value != nullptr) {
        request += "$" + std::to_string(command_value->size()) + "\r\n" +
                   *command_value + "\r\n";
    }
    return request;
}

std::string make_key(std::size_t index, bool warmup) {
    return std::string(warmup ? warmup_key_prefix : key_prefix) +
           std::to_string(index);
}

bool exchange(int fd, RespReader& reader, const std::string& request,
              bool is_set, const std::string& value) {
    return send_all(fd, request) && reader.read_response(!is_set, value);
}

bool run_warmup(const Options& options, bool is_set, const std::string& value,
                std::string& error) {
    if (options.warmup == 0) {
        return true;
    }

    const int fd = connect_to_server(options, error);
    if (fd == -1) {
        return false;
    }
    RespReader reader(fd);
    std::string greeting;
    if (!reader.read_line(greeting) || greeting != "Hello from MiniRedis!") {
        error = "Invalid greeting during warm-up";
        close(fd);
        return false;
    }

    for (std::size_t index = 0; index < options.warmup; ++index) {
        const std::string key = make_key(index, true);
        const std::string request =
            is_set ? encode_command("SET", key, &value)
                   : encode_command("GET", key);
        if (!exchange(fd, reader, request, is_set, value)) {
            error = "Warm-up request failed during " +
                    std::string(is_set ? "SET" : "GET");
            shutdown(fd, SHUT_RDWR);
            close(fd);
            return false;
        }
    }
    shutdown(fd, SHUT_RDWR);
    close(fd);
    return true;
}

std::size_t assigned_requests(std::size_t total, std::size_t client,
                              std::size_t clients) {
    if (client >= total) {
        return 0;
    }
    return (total - 1 - client) / clients + 1;
}

void add_error(std::string& destination, const std::string& error) {
    if (error.empty()) {
        return;
    }
    if (!destination.empty()) {
        destination += "; ";
    }
    destination += error;
}

std::size_t percentile_index(std::size_t sample_count, std::size_t percentile) {
    const std::size_t rank =
        (sample_count / 100) * percentile +
        ((sample_count % 100) * percentile + 99) / 100;
    return rank - 1;
}

Result run_phase(const Options& options, bool is_set,
                 const std::string& value) {
    Result result;
    result.requested = options.requests;

    std::string warmup_error;
    if (!run_warmup(options, is_set, value, warmup_error)) {
        result.unattempted = options.requests;
        result.error = warmup_error;
        return result;
    }

    struct StartGate {
        std::mutex mutex;
        std::condition_variable condition;
        std::size_t ready = 0;
        bool start = false;
        std::chrono::steady_clock::time_point started_at;
    } gate;

    std::vector<ClientResult> client_results(options.clients);
    std::vector<std::thread> workers;
    workers.reserve(options.clients);

    for (std::size_t client = 0; client < options.clients; ++client) {
        workers.emplace_back([&, client] {
            ClientResult& client_result = client_results[client];
            const std::size_t assigned =
                assigned_requests(options.requests, client, options.clients);
            client_result.latency_ns.reserve(assigned);

            std::string connection_error;
            const int fd = connect_to_server(options, connection_error);
            bool connected = fd != -1;
            RespReader reader(fd);
            if (connected) {
                std::string greeting;
                if (!reader.read_line(greeting) ||
                    greeting != "Hello from MiniRedis!") {
                    client_result.error = "Invalid greeting from server";
                    close(fd);
                    connected = false;
                }
            } else {
                client_result.error = connection_error;
            }

            {
                std::unique_lock<std::mutex> lock(gate.mutex);
                ++gate.ready;
                gate.condition.notify_all();
                gate.condition.wait(lock, [&] { return gate.start; });
            }
            if (!connected) {
                return;
            }

            for (std::size_t index = client; index < options.requests;) {
                const std::string key = make_key(index, false);
                const std::string request =
                    is_set ? encode_command("SET", key, &value)
                           : encode_command("GET", key);
                ++client_result.attempted;
                const auto request_start = std::chrono::steady_clock::now();
                const bool succeeded =
                    exchange(fd, reader, request, is_set, value);
                const auto request_end = std::chrono::steady_clock::now();
                client_result.latency_ns.push_back(
                    static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            request_end - request_start)
                            .count()));

                if (succeeded) {
                    ++client_result.successful;
                } else {
                    ++client_result.failed;
                    client_result.error =
                        "Request failed during " +
                        std::string(is_set ? "SET" : "GET") + " at index " +
                        std::to_string(index);
                    break;
                }

                if (options.clients > options.requests - 1 - index) {
                    break;
                }
                index += options.clients;
            }
            shutdown(fd, SHUT_RDWR);
            close(fd);
        });
    }

    {
        std::unique_lock<std::mutex> lock(gate.mutex);
        gate.condition.wait(lock, [&] { return gate.ready == options.clients; });
        gate.started_at = std::chrono::steady_clock::now();
        gate.start = true;
    }
    gate.condition.notify_all();

    for (auto& worker : workers) {
        worker.join();
    }
    result.elapsed_seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                      gate.started_at)
            .count();

    std::vector<std::uint64_t> latencies;
    latencies.reserve(options.requests);
    for (const ClientResult& client_result : client_results) {
        result.attempted += client_result.attempted;
        result.successful += client_result.successful;
        result.failed += client_result.failed;
        add_error(result.error, client_result.error);
        latencies.insert(latencies.end(), client_result.latency_ns.begin(),
                         client_result.latency_ns.end());
    }
    result.unattempted = result.requested - result.attempted;
    if (result.elapsed_seconds > 0) {
        result.requests_per_second =
            static_cast<double>(result.attempted) / result.elapsed_seconds;
    }
    if (!latencies.empty()) {
        std::sort(latencies.begin(), latencies.end());
        long double total_latency_ns = 0;
        for (const std::uint64_t latency : latencies) {
            total_latency_ns += latency;
        }
        result.average_latency_us =
            static_cast<double>(total_latency_ns / latencies.size() / 1000.0L);
        result.p50_latency_us =
            static_cast<double>(latencies[percentile_index(latencies.size(), 50)]) /
            1000.0;
        result.p95_latency_us =
            static_cast<double>(latencies[percentile_index(latencies.size(), 95)]) /
            1000.0;
        result.p99_latency_us =
            static_cast<double>(latencies[percentile_index(latencies.size(), 99)]) /
            1000.0;
    }
    return result;
}

void print_result(const char* name, const Result& result) {
    std::cout << name << ": " << result.successful << " successful, "
              << result.failed << " failed, " << result.unattempted
              << " unattempted of " << result.requested << " requests; "
              << std::fixed << std::setprecision(2)
              << result.requests_per_second
              << " attempted requests/sec; average latency "
              << result.average_latency_us << " us; p50 "
              << result.p50_latency_us << " us; p95 "
              << result.p95_latency_us << " us; p99 "
              << result.p99_latency_us << " us\n";
    if (!result.error.empty()) {
        std::cerr << name << " error: " << result.error << '\n';
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    Options options;
    if (!parse_options(argc, argv, options)) {
        return argc > 1 && std::string(argv[1]) == "--help" ? 0 : 2;
    }

    const std::string value(options.value_size, 'x');
    std::cout << "Benchmarking " << options.host << ':' << options.port
              << " with " << options.requests << " requests per phase, "
              << options.clients << " clients, " << options.warmup
              << " warm-up requests per phase, and " << options.value_size
              << " value bytes\n";

    const Result set_result = run_phase(options, true, value);
    const Result get_result = run_phase(options, false, value);
    print_result("SET", set_result);
    print_result("GET", get_result);
    return set_result.failed == 0 && set_result.unattempted == 0 &&
                   get_result.failed == 0 && get_result.unattempted == 0
               ? 0
               : 1;
}
