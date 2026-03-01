#include "telemetry_db.h"
#include <iostream>
#include <chrono>

using namespace std::chrono;

static long now_epoch() {
    return static_cast<long>(duration_cast<seconds>(system_clock::now().time_since_epoch()).count());
}

static uint64_t now_epoch_ms() {
    return static_cast<uint64_t>(duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

TelemetryDB::TelemetryDB(const std::string& db_path) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Failed to open DB: " << sqlite3_errmsg(db_) << "\n";
        db_ = nullptr;
        return;
    }

    sqlite3_busy_timeout(db_, 3000); // This will avoid the database getting locked.
    init_schema();
    prepare_statements();

    std::cout << "[TelemetryDB] DB opened: " << db_path << "\n";
}

TelemetryDB::~TelemetryDB() {
    finalize_statements();
    if (db_) {
        sqlite3_close(db_);
        db_ = nullptr;
    }
}

// ---------------- SCHEMA ----------------
void TelemetryDB::init_schema() {
    if (!db_) return;
    const char* sql = R"sql(
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS controller_st (
            id TEXT PRIMARY KEY,
            name TEXT,
            serial TEXT NOT NULL,
            created_ts_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS customer_st (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            created_ts_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS machine_st (
            id TEXT PRIMARY KEY,
            controller_id TEXT NOT NULL,
            name TEXT NOT NULL,
            FOREIGN KEY(controller_id) REFERENCES controller_st(id)
        );
        CREATE TABLE IF NOT EXISTS operator_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            created_ts_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS product_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            customer_id TEXT,
            created_ts_ms INTEGER NOT NULL,
            FOREIGN KEY(customer_id) REFERENCES customer_st(id)
        );
        CREATE TABLE IF NOT EXISTS operation_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS product_operation_st (
            product_id INTEGER NOT NULL,
            operation_id INTEGER NOT NULL,
            PRIMARY KEY(product_id, operation_id),
            FOREIGN KEY(product_id) REFERENCES product_st(id),
            FOREIGN KEY(operation_id) REFERENCES operation_st(id)
        );
        CREATE TABLE IF NOT EXISTS suspension_st (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            reason TEXT,
            start_hhmm INTEGER NOT NULL,
            end_hhmm INTEGER,
            FOREIGN KEY(machine_id) REFERENCES machine_st(id)
        );
    )sql";

    char* err = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_exec(db_, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Schema creation failed: " << err << "\n";
        sqlite3_free(err);
    }
}

// ---------------- PREPARED STATEMENTS ----------------
bool TelemetryDB::prepare_statements() {
    if (!db_) return false;
    std::lock_guard<std::mutex> lk(db_mtx_);

    const char* insert_event_sql =
        "INSERT INTO machine_events (machine_id, event_type, reason, timestamp, operator_id) VALUES (?, ?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_event_sql, -1, &stmt_insert_event_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_event failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_command_sql =
        "INSERT INTO commands (machine_id, action, payload, timestamp) VALUES (?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_command_sql, -1, &stmt_insert_command_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_command failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }


    // New statements for static data (controllers, machines, operators, products, operations, link_product_operation and suspension)

    const char* insert_controller_sql = "INSERT INTO controller_st (id, name, serial, created_ts_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_controller_sql, -1, &stmt_insert_controller_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_controller failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_machine_sql = "INSERT INTO machine_st (id, controller_id, name) VALUES (?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_machine_sql, -1, &stmt_insert_machine_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_machine failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_operator_sql = "INSERT INTO operator_st (id, name, created_ts_ms) VALUES (?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_operator_sql, -1, &stmt_insert_operator_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_operator failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_product_sql = "INSERT INTO product_st (id, name, customer_id, created_ts_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_product_sql, -1, &stmt_insert_product_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_product failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_operation_sql = "INSERT INTO operation_st (id, name) VALUES (?, ?);";
    if(sqlite3_prepare_v2(db_, insert_operation_sql, -1, &stmt_insert_operation_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_operation failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* link_product_operation_sql = "INSERT INTO product_operation_st (product_id, operation_id) VALUES (?, ?);";
    if(sqlite3_prepare_v2(db_, link_product_operation_sql, -1, &stmt_link_product_operation_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare link_product_operation failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }
    
    const char* insert_suspension_sql = "INSERT INTO suspension_st (machine_id, reason, start_hhmm, end_hhmm) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_suspension_sql, -1, &stmt_insert_suspension_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_suspension failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    } 
    
    return true;
}

void TelemetryDB::finalize_statements() {
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (stmt_insert_event_) { sqlite3_finalize(stmt_insert_event_); stmt_insert_event_ = nullptr; }
    if (stmt_insert_command_) { sqlite3_finalize(stmt_insert_command_); stmt_insert_command_ = nullptr; }
    if (stmt_insert_controller_) { sqlite3_finalize(stmt_insert_controller_); stmt_insert_controller_ = nullptr; }
    if (stmt_insert_machine_) { sqlite3_finalize(stmt_insert_machine_); stmt_insert_machine_ = nullptr; }
    if (stmt_insert_operator_) { sqlite3_finalize(stmt_insert_operator_); stmt_insert_operator_ = nullptr; }
    if (stmt_insert_product_) { sqlite3_finalize(stmt_insert_product_); stmt_insert_product_ = nullptr; }
    if (stmt_insert_operation_) { sqlite3_finalize(stmt_insert_operation_); stmt_insert_operation_ = nullptr; }
    if (stmt_link_product_operation_) { sqlite3_finalize(stmt_link_product_operation_); stmt_link_product_operation_ = nullptr; }
    if (stmt_insert_suspension_) { sqlite3_finalize(stmt_insert_suspension_); stmt_insert_suspension_ = nullptr; }
}

// ---------------- HISTORICAL LOGGING ----------------
void TelemetryDB::log_suspension(const std::string& machine_id, const std::string& reason, uint64_t start_hhmm, std::optional<uint64_t> end_hhmm){
    if(!db_ || !stmt_insert_suspension_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_suspension_);
    sqlite3_bind_text(stmt_insert_suspension_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_suspension_, 2, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_suspension_, 3, start_hhmm);

    if(end_hhmm.has_value()){
        sqlite3_bind_int64(stmt_insert_suspension_, 4, end_hhmm.value());
    }
    else{
        sqlite3_bind_null(stmt_insert_suspension_, 4);
    }
    if (sqlite3_step(stmt_insert_suspension_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_suspension failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_suspension_);
}

void TelemetryDB::log_event(const std::string& machine_id, const std::string& event_type, const std::string& reason, std::optional<int> operator_id) {
    if (!db_ || !stmt_insert_event_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_event_);
    sqlite3_bind_text(stmt_insert_event_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_event_, 2, event_type.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_event_, 3, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_event_, 4, now_epoch());
    if (operator_id.has_value()) {
        sqlite3_bind_int(stmt_insert_event_, 5, operator_id.value());
    } else {
        sqlite3_bind_null(stmt_insert_event_, 5);
    }
    if (sqlite3_step(stmt_insert_event_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_event failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_event_);
}

void TelemetryDB::log_command(const std::string& machine_id, const std::string& action, const std::string& payload) {
    if (!db_ || !stmt_insert_command_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_command_);
    sqlite3_bind_text(stmt_insert_command_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_command_, 2, action.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_command_, 3, payload.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_command_, 4, now_epoch());
    if (sqlite3_step(stmt_insert_command_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_command failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_command_);
}
