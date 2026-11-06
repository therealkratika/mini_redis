#include "server.h"

#include <charconv>
#include <cstddef>
#include <iostream>
#include <string>

int main(int argc, char* argv[]) {
    int port = 6380;
    std::size_t worker_count = 4;
    bool port_provided = false;
    for (int i = 1; i < argc; ++i) {
        const std::string argument(argv[i]);
        if (argument == "--workers") {
            if (++i >= argc) {
                std::cerr << "Usage: miniredis [port] [--workers COUNT]"
                          << std::endl;
                return 2;
            }
            const std::string worker_argument(argv[i]);
            const char* begin = worker_argument.data();
            const char* end = begin + worker_argument.size();
            const auto result = std::from_chars(begin, end, worker_count);
            if (result.ec != std::errc{} || result.ptr != end ||
                worker_count == 0 || worker_count > 256) {
                std::cerr << "Worker count must be between 1 and 256"
                          << std::endl;
                return 2;
            }
            continue;
        }

        if (!port_provided) {
            const char* begin = argument.data();
            const char* end = begin + argument.size();
            const auto result = std::from_chars(begin, end, port);
            if (result.ec != std::errc{} || result.ptr != end ||
                port < 1 || port > 65535) {
                std::cerr << "Port must be an integer between 1 and 65535"
                          << std::endl;
                return 2;
            }
            port_provided = true;
            continue;
        }

        std::cerr << "Usage: miniredis [port] [--workers COUNT]"
                  << std::endl;
        return 2;
    }

    Server server(port, worker_count);
    return server.start() ? 0 : 1;
}