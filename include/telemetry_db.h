#pragma once

#include <string>
#include <vector>
#include <map>
#include <unordered_map>
#include <mutex>
#include <sqlite3.h>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

struct MachineRT {
    // Mirrors machine_vt constraints
    std::string machine_id;                     // TEXT PRIMARY KEY
    int status = 1;                             // INTEGER NOT NULL (Sim_state), default IDLE
    uint64_t production_count = 0;              // INTEGER NOT NULL
    uint32_t last_cycle_time_ms = 0;            // INTEGER NOT NULL
    uint64_t last_update_ts_ms = 0;             // INTEGER NOT NULL
    std::optional<int> product_id;              // INTEGER NULL
    std::optional<int> operation_id;            // INTEGER NULL
    std::optional<int> operator_id;             // INTEGER NULL
};

class TelemetryDB {
public:
    explicit TelemetryDB(const std::string& db_path = "telemetry.db", bool preload = false);
    ~TelemetryDB();

    // realtime cache API (thread-safe)
    void update_realtime(int id, double temperature, double load, double rpm, const std::string& status);
    bool get_realtime(int id, MachineRT& out);
    std::vector<json> get_all_machines();        // returns JSON list
    json get_machine_by_id(int id);              // returns JSON for one machine
    json get_stats();

    void insert_machine_status(const std::string& machine_id, uint64_t production_count, uint32_t cycle_time_ms, uint64_t timestamp_ms);

    // Test data
    void preload_machines();

    // persistent/historical
    void log_event(int machine_id, const std::string& event_type, const std::string& reason, int operator_id = -1);
    void log_command(int machine_id, const std::string& action, const std::string& payload);

private:
    // sqlite helpers
    void init_schema();
    bool prepare_statements();
    void finalize_statements();

    sqlite3* db_ = nullptr;
    std::mutex db_mtx_;                 // protects sqlite and statement usage
    std::mutex cache_mtx_;              // protects realtime_cache_

    // in-memory cache
    std::unordered_map<int, MachineRT> realtime_cache_;

    // prepared statements
    sqlite3_stmt* stmt_insert_event_ = nullptr;
    sqlite3_stmt* stmt_insert_command_ = nullptr;
    sqlite3_stmt* stmt_select_machine_meta_ = nullptr;
    sqlite3_stmt* stmt_insert_machine_meta_ = nullptr;
};
