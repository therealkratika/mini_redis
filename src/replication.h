#ifndef REPLICATION_H
#define REPLICATION_H

#include "client_connection.h"

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

class AppendOnlyLog;
class KeyValueStore;
struct KeyValueSnapshotEntry;

class Replication {
public:
    Replication(std::shared_ptr<KeyValueStore> storage,
                std::shared_ptr<AppendOnlyLog> persistence,
                std::shared_ptr<std::mutex> mutation_mutex,
                std::string password = {});
    ~Replication();

    bool register_replica(const std::shared_ptr<ClientConnection>& client);
    void remove_replica(const std::shared_ptr<ClientConnection>& client);
    bool is_replica_connection(
        const std::shared_ptr<ClientConnection>& client);
    void forward(const std::vector<std::string>& arguments);
    bool become_replica(const std::string& host, const std::string& port,
                        std::string& error);
    bool is_replica() const;
    std::size_t connected_replica_count() const;
    bool apply_replicated(const std::vector<std::string>& arguments);

private:
    void receive_replication(
        const std::shared_ptr<ClientConnection>& upstream,
        std::string pending);
    bool apply_snapshot(
        const std::vector<KeyValueSnapshotEntry>& entries);

    std::shared_ptr<KeyValueStore> storage;
    std::shared_ptr<AppendOnlyLog> persistence;
    std::shared_ptr<std::mutex> mutation_mutex;
    std::string password;
    mutable std::mutex mutex;
    std::mutex replica_setup_mutex;
    std::unordered_set<ClientConnection*> replica_clients;
    std::vector<std::shared_ptr<ClientConnection>> replicas;
    std::shared_ptr<ClientConnection> upstream_connection;
    std::thread replication_thread;
    std::atomic<bool> replica_mode{false};
};

#endif
