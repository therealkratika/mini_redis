#include "server.h"
#include "append_only_log.h"
#include "client_connection.h"
#include "command_handler.h"
#include "pub_sub.h"
#include "resp_parser.h"
#include "replication.h"
#include "thread_pool.h"

#include <cerrno>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <poll.h>
#include <string>
#include <vector>
#include <limits>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

namespace {

volatile std::sig_atomic_t shutdown_requested = 0;

void request_shutdown(int) {
    shutdown_requested = 1;
}

class ShutdownSignalHandlers {
public:
    bool install() {
        shutdown_requested = 0;
        struct sigaction action {};
        action.sa_handler = request_shutdown;
        sigemptyset(&action.sa_mask);
        action.sa_flags = 0;
        if (sigaction(SIGINT, &action, &previous_interrupt) == -1) {
            return false;
        }
        if (sigaction(SIGTERM, &action, &previous_terminate) == -1) {
            sigaction(SIGINT, &previous_interrupt, nullptr);
            return false;
        }
        installed = true;
        return true;
    }

    ~ShutdownSignalHandlers() {
        if (installed) {
            sigaction(SIGINT, &previous_interrupt, nullptr);
            sigaction(SIGTERM, &previous_terminate, nullptr);
        }
    }

private:
    struct sigaction previous_interrupt {};
    struct sigaction previous_terminate {};
    bool installed = false;
};

bool configure_client_socket(int socket_fd) {
#if defined(SO_NOSIGPIPE) && !defined(MSG_NOSIGNAL)
    int no_sigpipe = 1;
    if (setsockopt(socket_fd, SOL_SOCKET, SO_NOSIGPIPE,
                   &no_sigpipe, sizeof(no_sigpipe)) == -1) {
        return false;
    }
#else
    (void)socket_fd;
#endif
    return true;
}

void handle_client(const std::shared_ptr<ClientConnection>& client,
                   const std::shared_ptr<KeyValueStore>& storage,
                   const std::shared_ptr<AppendOnlyLog>& persistence,
                   const std::shared_ptr<std::mutex>& mutation_mutex,
                   const std::shared_ptr<PubSub>& pub_sub,
                   const std::shared_ptr<Replication>& replication) {
    char buffer[1024];
    std::string pending;
    CommandHandler command_handler(*storage, *persistence, *mutation_mutex,
                                   *pub_sub, *replication, client);
    while (true) {
        const ssize_t received =
            recv(client->socket_fd(), buffer, sizeof(buffer), 0);
        if (received == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("recv");
            break;
        }
        if (received == 0) {
            if (!pending.empty()) {
                constexpr char error[] =
                    "-ERR Protocol error: incomplete RESP request\r\n";
                client->send(error);
            }
            std::cout << "Client disconnected" << std::endl;
            break;
        }

        pending.append(buffer, static_cast<std::size_t>(received));
        bool close_connection = false;
        while (!pending.empty()) {
            std::vector<std::string> arguments;
            std::size_t consumed = 0;
            const RespParseResult result =
                parse_resp_command(pending, arguments, consumed);
            if (result == RespParseResult::Incomplete) {
                break;
            }
            if (result == RespParseResult::Invalid) {
                constexpr char error[] =
                    "-ERR Protocol error: invalid RESP request\r\n";
                client->send(error);
                close_connection = true;
                break;
            }
            if (result == RespParseResult::Incomplete &&
                pending.size() > 64 * 1024 * 1024) {
                constexpr char error[] =
                    "-ERR Protocol error: request exceeds maximum size\r\n";
                client->send(error);
                close_connection = true;
                break;
            }

            std::cout << "Received command:";
            for (const std::string& argument : arguments) {
                std::cout << ' ' << argument;
            }
            std::cout << std::endl;

            pending.erase(0, consumed);
            const std::string response = command_handler.handle(arguments);
            if (!client->send(response)) {
                close_connection = true;
                break;
            }
        }
        if (close_connection) {
            break;
        }
    }

    pub_sub->remove_client(client);
    replication->remove_replica(client);
    client->close();
}

}  // namespace

Server::Server(int port, std::size_t worker_count,
               std::size_t queue_capacity)
    : port(port), worker_count(worker_count),
      queue_capacity(queue_capacity == 0
                         ? (worker_count >
                                    std::numeric_limits<std::size_t>::max() /
                                        8
                                ? std::numeric_limits<std::size_t>::max()
                                : worker_count * 8)
                         : queue_capacity),
      storage(std::make_shared<KeyValueStore>()),
      persistence(std::make_shared<AppendOnlyLog>()),
      mutation_mutex(std::make_shared<std::mutex>()),
      pub_sub(std::make_shared<PubSub>()),
      replication(std::make_shared<Replication>(
          storage, persistence, mutation_mutex)) {}

void Server::process_client(
    const std::shared_ptr<ClientConnection>& client) {
    try {
        handle_client(client, storage, persistence, mutation_mutex, pub_sub,
                      replication);
    } catch (const std::exception& error) {
        std::cerr << "Client task failed: " << error.what() << std::endl;
    } catch (...) {
        std::cerr << "Client task failed with an unknown exception"
                  << std::endl;
    }
    pub_sub->remove_client(client);
    replication->remove_replica(client);
    client->close();
    remove_client(client);
}

void Server::remove_client(
    const std::shared_ptr<ClientConnection>& client) {
    std::lock_guard<std::mutex> lock(clients_mutex);
    clients.erase(client.get());
}

bool Server::start() {
    ShutdownSignalHandlers signal_handlers;
    if (!signal_handlers.install()) {
        perror("sigaction");
        return false;
    }

    if (!persistence->replay(*storage)) {
        return false;
    }

    std::unique_ptr<ThreadPool> workers;
    try {
        workers = std::make_unique<ThreadPool>(worker_count, queue_capacity);
    } catch (const std::exception& error) {
        std::cerr << "Failed to start worker pool: " << error.what()
                  << std::endl;
        return false;
    }

    const int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        return false;
    }

    int reuse_address = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR,
                   &reuse_address, sizeof(reuse_address)) == -1) {
        perror("setsockopt");
        close(server_fd);
        return false;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(static_cast<std::uint16_t>(port));

    if (bind(server_fd, reinterpret_cast<sockaddr*>(&address),
             sizeof(address)) == -1) {
        perror("bind");
        close(server_fd);
        return false;
    }

    if (listen(server_fd, SOMAXCONN) == -1) {
        perror("listen");
        close(server_fd);
        return false;
    }

    std::cout << "MiniRedis listening on port " << port << std::endl;
    bool success = true;

    while (!shutdown_requested) {
        pollfd server_event{};
        server_event.fd = server_fd;
        server_event.events = POLLIN;
        const int ready = poll(&server_event, 1, 200);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("poll");
            success = false;
            break;
        }
        if (ready == 0) {
            continue;
        }
        if ((server_event.revents & (POLLERR | POLLNVAL)) != 0) {
            std::cerr << "Listening socket reported an error" << std::endl;
            success = false;
            break;
        }
        if ((server_event.revents & POLLIN) == 0) {
            continue;
        }

        const int client_fd = accept(server_fd, nullptr, nullptr);
        if (client_fd == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("accept");
            success = false;
            break;
        }
        if (shutdown_requested) {
            close(client_fd);
            break;
        }

        std::shared_ptr<ClientConnection> client;
        try {
            client = std::make_shared<ClientConnection>(client_fd);
            if (!configure_client_socket(client->socket_fd())) {
                perror("setsockopt");
                client->close();
                continue;
            }
            {
                std::lock_guard<std::mutex> lock(clients_mutex);
                clients.emplace(client.get(), client);
            }
            if (!client->send("Hello from MiniRedis!\r\n")) {
                client->close();
                remove_client(client);
                continue;
            }
            if (!workers->try_submit(
                    [this, client] { process_client(client); })) {
                client->send("-ERR server busy\r\n");
                client->close();
                remove_client(client);
            }
        } catch (const std::exception& error) {
            std::cerr << "Failed to queue client: " << error.what()
                      << std::endl;
            if (client) {
                client->close();
                remove_client(client);
            } else {
                close(client_fd);
            }
        }
    }

    close(server_fd);
    {
        std::lock_guard<std::mutex> lock(clients_mutex);
        for (const auto& entry : clients) {
            entry.second->shutdown();
        }
    }
    workers->shutdown();

    return success;
}