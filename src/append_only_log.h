#ifndef APPEND_ONLY_LOG_H
#define APPEND_ONLY_LOG_H

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

class KeyValueStore;
struct KeyValueSnapshotEntry;

class AppendOnlyLog {
public:
    explicit AppendOnlyLog(std::string path = "appendonly.aof");

    bool append(const std::vector<std::string>& arguments);
    bool append_batch(
        const std::vector<std::vector<std::string>>& commands);
    std::optional<std::uintmax_t> file_size_bytes() const;
    bool rewrite(KeyValueStore& storage, std::mutex& mutation_mutex);
    bool replace_snapshot(
        const std::vector<KeyValueSnapshotEntry>& entries);
    bool replay(KeyValueStore& storage);

private:
    std::string path;
    mutable std::mutex mutex;
};

#endif
