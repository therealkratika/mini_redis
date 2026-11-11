#ifndef SERVER_H
#define SERVER_H

#include "runtime_stats.h"

#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

class ClientConnection;
class AppendOnlyLog;
class KeyValueStore;
class PubSub;
class Replication;

class Server {
public:
    Server(int port, std::size_t worker_count = 4,
           std::size_t queue_capacity = 0);
    bool start();

private:
    void process_client(const std::shared_ptr<ClientConnection>& client);
    void remove_client(const std::shared_ptr<ClientConnection>& client);

    int port;
    std::size_t worker_count;
    std::size_t queue_capacity;
    std::string password;
    std::shared_ptr<RuntimeStats> runtime_stats;
    std::shared_ptr<KeyValueStore> storage;
    std::shared_ptr<AppendOnlyLog> persistence;
    std::shared_ptr<std::mutex> mutation_mutex;
    std::shared_ptr<PubSub> pub_sub;
    std::shared_ptr<Replication> replication;
    std::mutex clients_mutex;
    std::unordered_map<ClientConnection*,
                       std::shared_ptr<ClientConnection>> clients;
};

#endif