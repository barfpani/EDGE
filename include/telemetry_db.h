#pragma once

#include <string>
#include <vector>
#include <optional> 
#include <mutex>
#include <sqlite3.h>


class TelemetryDB {
public:
    explicit TelemetryDB(const std::string& db_path = "telemetry.db");
    ~TelemetryDB();

    // STATIC DATA OPERATIONS

    // Controllers
    bool controller_exist(const std::string& controller_id);
    bool insert_controller(const std::string& controller_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms);

    // Machines
    bool machine_exist(const std::string& machine_id);
    bool insert_machine(const std::string& machine_id, const std::string& controller, const std::string& name);

    // Operators
    bool operator_exist(int operator_id);
    bool insert_operator(int operator_id, const std::string& name, uint64_t created_ts_ms);

    // Products 
    bool product_exist(int product_id);
    bool insert_product(int product_id, const std::string& name, const std::optional<std::string>& customer_id, uint64_t created_ts_ms);

    // Operations
    bool operation_exist(int operation_id);
    bool insert_operation(int operation_id, std::string& name);

    // Product_operation mapping
    bool link_product_operation(int product_id, int operation_id);

    // Historical / Event Logging

    void log_suspension(const std::string& machine_id, const std::string& reason, uint64_t start_ts_ms, std::optional<uint64_t> end_ts_ms);

    void log_event(const std::string& machine_id, const std::string& event_type, const std::string& reason, std::optional<int> operator_id);

    void log_command(const std::string& machine_id, const std::string& command, const std::string& payload);

private:

    // SQLite lifecycle
    void init_schema();
    bool prepare_statements();
    void finalize_statements();

    sqlite3* db_ = nullptr;
    std::mutex db_mtx_;                 // protects sqlite and statement usage
    

    // prepared statements
    
    sqlite3_stmt* stmt_insert_controller_ = nullptr;
    sqlite3_stmt* stmt_insert_mahcine_ = nullptr;
    sqlite3_stmt* stmt_insert_operator_ = nullptr;
    sqlite3_stmt* stmt_insert_product_ = nullptr;
    sqlite3_stmt* stmt_insert_operation_ = nullptr;
    sqlite3_stmt* stmt_link_product_operation_ = nullptr;

    
    // Old statements (to be removed after full migration)
    sqlite3_stmt* stmt_insert_event_ = nullptr;
    sqlite3_stmt* stmt_insert_command_ = nullptr;
    sqlite3_stmt* stmt_select_machine_meta_ = nullptr;
    sqlite3_stmt* stmt_insert_machine_meta_ = nullptr;
};
