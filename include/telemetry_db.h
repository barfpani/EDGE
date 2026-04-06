#pragma once

#include <string>
#include <vector>
#include <mutex>
#include <sqlite3.h>
#include <optional>

struct ControllerRecord{
    std::string id;
    std::string name;
    std::string serial;
    uint64_t created_ts_ms = 0;
};

struct MachineRecord{
    std::string id;
    std::string controller_id;
    std::string name;
    std::string serial;
    uint64_t created_ts_ms = 0;
};

struct OperatorRecord {
    int id = 0;
    std::string name;
    std::string serial;
    uint64_t created_ts_ms = 0;
};

struct ProductRecord {
    int id = 0;
    std::string name;
    std::string serial;
    std::optional<std::string> customer_id;
    std::string customer_name;
    uint64_t created_ts_ms = 0;
};

struct OperationRecord {
    int id = 0;
    std::string name;
};

struct ProductOperationRecord {
    int product_id = 0;
    int operation_id = 0;
    int cycle_time_ms = 0;
    int breakdown_time_ms = 0;
};

struct SuspensionPlanRecord {
    int id = 0;
    std::string name;
    int start_hhmm = 0;
    int end_hhmm = 0;
};

class TelemetryDB {
public:
    explicit TelemetryDB(const std::string& db_path = "telemetry.db");
    ~TelemetryDB();

    // Seeding data
    
    bool seed_master_data();

    // STATIC DATA OPERATIONS

    // Controllers
    bool controller_exist(const std::string& controller_id);
    bool insert_controller(const std::string& controller_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms);

    // Machines
    bool machine_exist(const std::string& machine_id);
    bool insert_machine(const std::string& machine_id, const std::string& controller, const std::string& name, const std::string& serial, uint64_t created_ts_ms);

    // Operators
    bool operator_exist(int operator_id);
    bool insert_operator(int operator_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms);

    // Products 
    bool product_exist(int product_id);
    bool insert_product(int product_id, const std::string& name, const std::string& serial, const std::optional<std::string>& customer_id, uint64_t created_ts_ms);

    // Operations
    bool operation_exist(int operation_id);
    bool insert_operation(int operation_id, const std::string& name);

    // Product_operation mapping
    bool link_product_operation(int product_id, int operation_id, int cycle_time_ms, int breakdown_time_ms);

    // Customer
    bool customer_exist(const std::string& customer_id);
    bool insert_customer(const std::string& customer_id, const std::string& name, uint64_t created_ts_ms);

    // Planned suspensions
    bool insert_suspension_plan(int id, const std::string& name, int start_hhmm, int end_hhmm);
    bool link_suspension_plan_machine(int suspension_plan_id, const std::string& machine_id);

    // Machine and controller snapshots
    std::vector<ControllerRecord> load_controllers();
    std::vector<MachineRecord> load_machines();
    std::vector<OperatorRecord> load_operators();
    std::vector<ProductRecord> load_products();
    std::vector<OperationRecord> load_operations();
    std::vector<ProductOperationRecord> load_product_operations();

    // Historical / Event Logging

    bool put_suspension(const std::string& machine_id, const std::string& reason);
    bool pull_suspension(const std::string& machine_id);
    void log_breakdown(const std::string& machine_id, const std::string& reason, int operator_id);
    bool pull_breakdown(const std::string& machine_id);
    void log_command(const std::string& machine_id, const std::string& command, const std::string& reason, int operator_id);
    void log_rejection(const std::string& machine_id, int operator_id, std::optional<int> product_id, std::optional<int> operation_id, uint64_t production_count, const std::string& reason, uint64_t rejection_ts_ms);

private:

    // SQLite lifecycle
    void init_schema();
    bool prepare_statements();
    void finalize_statements();
    bool has_open_suspension_locked(const std::string& machine_id);
    bool has_open_breakdown_locked(const std::string& machine_id);

    sqlite3* db_ = nullptr;
    std::mutex db_mtx_;                 // protects sqlite and statement usage
    

    // prepared statements

    sqlite3_stmt* stmt_insert_controller_ = nullptr;
    sqlite3_stmt* stmt_insert_customer_ = nullptr;
    sqlite3_stmt* stmt_insert_machine_ = nullptr;
    sqlite3_stmt* stmt_insert_operator_ = nullptr;
    sqlite3_stmt* stmt_insert_product_ = nullptr;
    sqlite3_stmt* stmt_insert_operation_ = nullptr;
    sqlite3_stmt* stmt_link_product_operation_ = nullptr;
    sqlite3_stmt* stmt_insert_suspension_ = nullptr;
    sqlite3_stmt* stmt_pull_suspension_ = nullptr;
    sqlite3_stmt* stmt_insert_suspension_plan_ = nullptr;
    sqlite3_stmt* stmt_link_suspension_plan_machine_ = nullptr;

    // Historical logging statements.
    sqlite3_stmt* stmt_insert_breakdown_ = nullptr;
    sqlite3_stmt* stmt_pull_breakdown_ = nullptr;
    sqlite3_stmt* stmt_insert_command_ = nullptr;
    sqlite3_stmt* stmt_insert_rejection_ = nullptr;
};
