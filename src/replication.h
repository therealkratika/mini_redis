#ifndef REPLICATION_H
#define REPLICATION_H

#include "client_connection.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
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
    void stop();
    bool is_replica() const;
    std::string connection_state() const;
    std::size_t connected_replica_count() const;
    bool apply_replicated(const std::vector<std::string>& arguments);

private:
    enum class ConnectionState {
        Disconnected,
        Connecting,
        Synchronizing,
        Connected,
        Reconnecting
    };

    void replication_loop();
    bool connect_and_synchronize(
        const std::string& host, const std::string& port,
        std::shared_ptr<ClientConnection>& upstream, std::string& pending,
        std::string& error);
    void receive_replication(
        const std::shared_ptr<ClientConnection>& upstream,
        std::string& pending, std::string& error);
    bool apply_snapshot(
        const std::vector<KeyValueSnapshotEntry>& entries);
    bool set_upstream_connection(
        const std::shared_ptr<ClientConnection>& connection);
    void clear_upstream_connection(
        const std::shared_ptr<ClientConnection>& connection);
    void set_connection_state(ConnectionState state);
    void complete_initial_attempt(bool success, const std::string& error);
    bool wait_for_retry(std::chrono::milliseconds delay);

    std::shared_ptr<KeyValueStore> storage;
    std::shared_ptr<AppendOnlyLog> persistence;
    std::shared_ptr<std::mutex> mutation_mutex;
    std::string password;
    mutable std::mutex mutex;
    std::mutex replica_setup_mutex;
    std::mutex state_mutex;
    std::condition_variable state_condition;
    std::mutex upstream_mutex;
    std::unordered_set<ClientConnection*> replica_clients;
    std::vector<std::shared_ptr<ClientConnection>> replicas;
    std::shared_ptr<ClientConnection> upstream_connection;
    std::thread replication_thread;
    std::atomic<bool> replica_mode{false};
    std::atomic<bool> stopping{false};
    std::atomic<ConnectionState> current_connection_state{
        ConnectionState::Disconnected};
    std::string primary_host;
    std::string primary_port;
    bool initial_attempt_complete = false;
    bool initial_attempt_succeeded = false;
    std::string initial_attempt_error;
};

#endif
