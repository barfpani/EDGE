#include "telemetry_db.h"
#include <iostream>
#include <chrono>
#include <optional> 

using namespace std::chrono;

namespace {
long long now_epoch() {
    return duration_cast<seconds>(system_clock::now().time_since_epoch()).count();
}

long long now_epoch_ms() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

bool table_has_column(sqlite3* db, const char* table, const char* column) {
    std::string sql = "PRAGMA table_info(" + std::string(table) + ");";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
        return false;
    }

    bool found = false;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const unsigned char* name = sqlite3_column_text(stmt, 1);
        if (name != nullptr && std::string(reinterpret_cast<const char*>(name)) == column) {
            found = true;
            break;
        }
    }

    sqlite3_finalize(stmt);
    return found;
}

void add_column_if_missing(sqlite3* db, const char* table, const char* definition) {
    std::string def = definition;
    const auto first_space = def.find(' ');
    if (first_space == std::string::npos) {
        return;
    }

    const std::string column = def.substr(0, first_space);
    if (table_has_column(db, table, column.c_str())) {
        return;
    }

    std::string sql = "ALTER TABLE " + std::string(table) + " ADD COLUMN " + def + ";";
    char* err = nullptr;
    if (sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Column add failed for " << table << "." << column
                  << ": " << (err ? err : "unknown error") << "\n";
        sqlite3_free(err);
    }
}

void rename_column_if_present(sqlite3* db, const char* table, const char* from, const char* to) {
    if (!table_has_column(db, table, from) || table_has_column(db, table, to)) {
        return;
    }

    std::string sql = "ALTER TABLE " + std::string(table) +
                      " RENAME COLUMN " + from + " TO " + to + ";";
    char* err = nullptr;
    if (sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Column rename failed for " << table << "." << from
                  << ": " << (err ? err : "unknown error") << "\n";
        sqlite3_free(err);
    }
}
}

TelemetryDB::TelemetryDB(const std::string& db_path) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Failed to open DB: " << sqlite3_errmsg(db_) << "\n";
        db_ = nullptr;
        return;
    }

    sqlite3_busy_timeout(db_, 3000); // This will avoid the database getting locked.
    init_schema();

    if(prepare_statements()){
        if(!seed_master_data()){
            std::cerr << "[TelemetryDB] Failed to seed master data\n";
        }
        std::cout << "[TelemetryDB] DB Opened: " << db_path << "\n";
    }
    else{
        std::cerr << "[TelemetryDB] Failed to prepare statements: " << db_path << "\n";
    }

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
            name TEXT,
            serial TEXT,
            created_ts_ms INTEGER,
            FOREIGN KEY(controller_id) REFERENCES controller_st(id)
        );
        CREATE TABLE IF NOT EXISTS operator_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            serial TEXT,
            created_ts_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS product_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            serial TEXT,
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
            cycle_time_ms INTEGER,
            breakdown_time_ms INTEGER,
            PRIMARY KEY(product_id, operation_id),
            FOREIGN KEY(product_id) REFERENCES product_st(id),
            FOREIGN KEY(operation_id) REFERENCES operation_st(id)
        );
        CREATE TABLE IF NOT EXISTS suspension_plan_st (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            start_hhmm INTEGER NOT NULL,
            end_hhmm INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS suspension_plan_machine_st (
            suspension_plan_id INTEGER NOT NULL,
            machine_id TEXT NOT NULL,
            PRIMARY KEY(suspension_plan_id, machine_id),
            FOREIGN KEY(suspension_plan_id) REFERENCES suspension_plan_st(id),
            FOREIGN KEY(machine_id) REFERENCES machine_st(id)
        );
        CREATE TABLE IF NOT EXISTS suspension_st (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            reason TEXT,
            start_ts_ms INTEGER NOT NULL,
            end_ts_ms INTEGER,
            FOREIGN KEY(machine_id) REFERENCES machine_st(id)
        );
        CREATE TABLE IF NOT EXISTS commands (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            command TEXT NOT NULL,
            operator_id INTEGER NOT NULL,
            reason TEXT,
            timestamp INTEGER NOT NULL,
            FOREIGN KEY (operator_id) REFERENCES operator_st(id),
            FOREIGN KEY(machine_id) REFERENCES machine_st(id)
        );
        CREATE TABLE IF NOT EXISTS breakdown_st (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            reason TEXT,
            operator_id INTEGER,
            start_ts_ms INTEGER NOT NULL,
            end_ts_ms INTEGER,
            FOREIGN KEY(machine_id) REFERENCES machine_st(id),
            FOREIGN KEY(operator_id) REFERENCES operator_st(id)
        );
        CREATE TABLE IF NOT EXISTS rejection_st (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            operator_id INTEGER,
            product_id INTEGER,
            operation_id INTEGER,
            production_count INTEGER NOT NULL,
            reason TEXT NOT NULL,
            rejection_ts_ms INTEGER NOT NULL,
            FOREIGN KEY(machine_id) REFERENCES machine_st(id),
            FOREIGN KEY(operator_id) REFERENCES operator_st(id),
            FOREIGN KEY(product_id) REFERENCES product_st(id),
            FOREIGN KEY(operation_id) REFERENCES operation_st(id)
        );
    )sql";

    char* err = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_exec(db_, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Schema creation failed: " << err << "\n";
        sqlite3_free(err);
    }

    rename_column_if_present(db_, "suspension_st", "start_hhmm", "start_ts_ms");
    rename_column_if_present(db_, "suspension_st", "end_hhmm", "end_ts_ms");
    rename_column_if_present(db_, "breakdown_st", "timestamp", "start_ts_ms");
    add_column_if_missing(db_, "breakdown_st", "end_ts_ms INTEGER");
    add_column_if_missing(db_, "machine_st", "name TEXT");
    add_column_if_missing(db_, "machine_st", "serial TEXT");
    add_column_if_missing(db_, "machine_st", "created_ts_ms INTEGER");
    add_column_if_missing(db_, "operator_st", "serial TEXT");
    add_column_if_missing(db_, "product_st", "serial TEXT");
    add_column_if_missing(db_, "product_operation_st", "cycle_time_ms INTEGER");
    add_column_if_missing(db_, "product_operation_st", "breakdown_time_ms INTEGER");

    const char* index_sql =
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_open_suspension_machine "
        "ON suspension_st(machine_id) WHERE end_ts_ms IS NULL;";
    if (sqlite3_exec(db_, index_sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Suspension index creation failed: " << err << "\n";
        sqlite3_free(err);
    }

    const char* breakdown_index_sql =
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_open_breakdown_machine "
        "ON breakdown_st(machine_id) WHERE end_ts_ms IS NULL;";
    if (sqlite3_exec(db_, breakdown_index_sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Breakdown index creation failed: " << err << "\n";
        sqlite3_free(err);
    }

    const char* serial_indexes_sql = R"sql(
        CREATE UNIQUE INDEX IF NOT EXISTS idx_controller_serial ON controller_st(serial);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_machine_serial ON machine_st(serial) WHERE serial IS NOT NULL;
        CREATE UNIQUE INDEX IF NOT EXISTS idx_operator_serial ON operator_st(serial) WHERE serial IS NOT NULL;
        CREATE UNIQUE INDEX IF NOT EXISTS idx_product_serial ON product_st(serial) WHERE serial IS NOT NULL;
    )sql";
    if (sqlite3_exec(db_, serial_indexes_sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Serial index creation failed: " << err << "\n";
        sqlite3_free(err);
    }
}

// ---------------- PREPARED STATEMENTS ----------------
bool TelemetryDB::prepare_statements() {
    if (!db_) return false;
    std::lock_guard<std::mutex> lk(db_mtx_);

    const char* insert_breakdown_sql =
        "INSERT INTO breakdown_st (machine_id, reason, operator_id, start_ts_ms, end_ts_ms) VALUES (?, ?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_breakdown_sql, -1, &stmt_insert_breakdown_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* pull_breakdown_sql =
        "UPDATE breakdown_st SET end_ts_ms = ? WHERE machine_id = ? AND end_ts_ms IS NULL;";
    if (sqlite3_prepare_v2(db_, pull_breakdown_sql, -1, &stmt_pull_breakdown_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare pull_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_command_sql =
        "INSERT INTO commands (machine_id, command, operator_id, reason, timestamp) VALUES (?, ?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_command_sql, -1, &stmt_insert_command_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_command failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_rejection_sql =
        "INSERT INTO rejection_st (machine_id, operator_id, product_id, operation_id, production_count, reason, rejection_ts_ms) "
        "VALUES (?, ?, ?, ?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_rejection_sql, -1, &stmt_insert_rejection_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_rejection failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    // New statements for static data (controllers, machines, operators, products, operations, link_product_operation and suspension)

    const char* insert_controller_sql = "INSERT INTO controller_st (id, name, serial, created_ts_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_controller_sql, -1, &stmt_insert_controller_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_controller failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_machine_sql = "INSERT INTO machine_st (id, controller_id, name, serial, created_ts_ms) VALUES (?, ?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_machine_sql, -1, &stmt_insert_machine_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_machine failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_operator_sql = "INSERT INTO operator_st (id, name, serial, created_ts_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_operator_sql, -1, &stmt_insert_operator_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_operator failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_product_sql = "INSERT INTO product_st (id, name, serial, customer_id, created_ts_ms) VALUES (?, ?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_product_sql, -1, &stmt_insert_product_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_product failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_operation_sql = "INSERT INTO operation_st (id, name) VALUES (?, ?);";
    if(sqlite3_prepare_v2(db_, insert_operation_sql, -1, &stmt_insert_operation_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_operation failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* link_product_operation_sql = "INSERT OR IGNORE INTO product_operation_st (product_id, operation_id, cycle_time_ms, breakdown_time_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, link_product_operation_sql, -1, &stmt_link_product_operation_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare link_product_operation failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }
    
    const char* insert_suspension_sql =
        "INSERT INTO suspension_st (machine_id, reason, start_ts_ms, end_ts_ms) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_suspension_sql, -1, &stmt_insert_suspension_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_suspension failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* pull_suspension_sql =
        "UPDATE suspension_st SET end_ts_ms = ? WHERE machine_id = ? AND end_ts_ms IS NULL;";
    if(sqlite3_prepare_v2(db_, pull_suspension_sql, -1, &stmt_pull_suspension_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare pull_suspension failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_suspension_plan_sql =
        "INSERT INTO suspension_plan_st (id, name, start_hhmm, end_hhmm) VALUES (?, ?, ?, ?);";
    if(sqlite3_prepare_v2(db_, insert_suspension_plan_sql, -1, &stmt_insert_suspension_plan_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_suspension_plan failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_customer_sql =
        "INSERT INTO customer_st (id, name, created_ts_ms) VALUES (?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_customer_sql, -1, &stmt_insert_customer_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_customer failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* link_suspension_plan_machine_sql =
        "INSERT OR IGNORE INTO suspension_plan_machine_st (suspension_plan_id, machine_id) VALUES (?, ?);";
    if(sqlite3_prepare_v2(db_, link_suspension_plan_machine_sql, -1, &stmt_link_suspension_plan_machine_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare link_suspension_plan_machine failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }       
 
    return true;
}

void TelemetryDB::finalize_statements() {
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (stmt_insert_breakdown_) { sqlite3_finalize(stmt_insert_breakdown_); stmt_insert_breakdown_ = nullptr; }
    if (stmt_pull_breakdown_) { sqlite3_finalize(stmt_pull_breakdown_); stmt_pull_breakdown_ = nullptr; }
    if (stmt_insert_command_) { sqlite3_finalize(stmt_insert_command_); stmt_insert_command_ = nullptr; }
    if (stmt_insert_rejection_) { sqlite3_finalize(stmt_insert_rejection_); stmt_insert_rejection_ = nullptr; }
    if (stmt_insert_controller_) { sqlite3_finalize(stmt_insert_controller_); stmt_insert_controller_ = nullptr; }
    if (stmt_insert_machine_) { sqlite3_finalize(stmt_insert_machine_); stmt_insert_machine_ = nullptr; }
    if (stmt_insert_operator_) { sqlite3_finalize(stmt_insert_operator_); stmt_insert_operator_ = nullptr; }
    if (stmt_insert_product_) { sqlite3_finalize(stmt_insert_product_); stmt_insert_product_ = nullptr; }
    if (stmt_insert_operation_) { sqlite3_finalize(stmt_insert_operation_); stmt_insert_operation_ = nullptr; }
    if (stmt_link_product_operation_) { sqlite3_finalize(stmt_link_product_operation_); stmt_link_product_operation_ = nullptr; }
    if (stmt_insert_suspension_) { sqlite3_finalize(stmt_insert_suspension_); stmt_insert_suspension_ = nullptr; }
    if (stmt_pull_suspension_) { sqlite3_finalize(stmt_pull_suspension_); stmt_pull_suspension_ = nullptr; }
    if (stmt_insert_suspension_plan_) { sqlite3_finalize(stmt_insert_suspension_plan_); stmt_insert_suspension_plan_ = nullptr; }
    if (stmt_link_suspension_plan_machine_) {sqlite3_finalize(stmt_link_suspension_plan_machine_); stmt_link_suspension_plan_machine_ = nullptr;}
}

// Static data operations (Controllers, Machines, Operators, Products, Operations, Product-Operation mapping)

bool TelemetryDB::controller_exist(const std::string& controller_id){
    const char* sql = "SELECT 1 FROM controller_st WHERE id = ? LIMIT 1;";
    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        return false;
    }
    sqlite3_bind_text(stmt, 1, controller_id.c_str(), -1, SQLITE_TRANSIENT);

    bool exist = (sqlite3_step(stmt) == SQLITE_ROW);

    sqlite3_finalize(stmt);
    return exist;
}

bool TelemetryDB::insert_controller(const std::string& controller_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_controller_);
    sqlite3_clear_bindings(stmt_insert_controller_);
    
    sqlite3_bind_text(stmt_insert_controller_, 1, controller_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_controller_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_controller_, 3, serial.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_controller_, 4, static_cast<sqlite3_int64>(created_ts_ms));

    const bool ok = sqlite3_step(stmt_insert_controller_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_controller_);
    sqlite3_clear_bindings(stmt_insert_controller_);
    return ok;
}

bool TelemetryDB::machine_exist(const std::string& machine_id){
    const char* sql = "SELECT 1 FROM machine_st WHERE id = ? LIMIT 1;";
    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        return false;
    }
    sqlite3_bind_text(stmt, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);

    bool exist = (sqlite3_step(stmt) == SQLITE_ROW);

    sqlite3_finalize(stmt);
    return exist;
}

bool TelemetryDB::insert_machine(const std::string& machine_id, const std::string& controller_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms){
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_machine_);
    sqlite3_clear_bindings(stmt_insert_machine_);

    sqlite3_bind_text(stmt_insert_machine_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_machine_, 2, controller_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_machine_, 3, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_machine_, 4, serial.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_machine_, 5, static_cast<sqlite3_int64>(created_ts_ms));

    const bool ok = sqlite3_step(stmt_insert_machine_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_machine_);
    sqlite3_clear_bindings(stmt_insert_machine_);
    return ok;
}

bool TelemetryDB::operator_exist(int operator_id){
    const char* sql = "SELECT 1 FROM operator_st WHERE id = ? LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard <std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        return false;
    }
     sqlite3_bind_int(stmt, 1,  operator_id);

     bool exist = (sqlite3_step(stmt) == SQLITE_ROW);

     sqlite3_finalize(stmt);
     return exist;
}

bool TelemetryDB::insert_operator(int operator_id, const std::string& name, const std::string& serial, uint64_t created_ts_ms){

    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_operator_);

    sqlite3_bind_int(stmt_insert_operator_, 1, operator_id);
    sqlite3_bind_text(stmt_insert_operator_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_operator_, 3, serial.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_operator_, 4, static_cast<sqlite3_int64>(created_ts_ms));

    bool ok = sqlite3_step(stmt_insert_operator_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_operator_);
    return ok;
}

bool TelemetryDB::product_exist(int product_id)
{
    const char* sql = "SELECT 1 FROM product_st WHERE id=? LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        return false;

    sqlite3_bind_int(stmt, 1, product_id);

    bool exists = (sqlite3_step(stmt) == SQLITE_ROW);

    sqlite3_finalize(stmt);
    return exists;
}


bool TelemetryDB::insert_product(int product_id, const std::string& name, const std::string& serial,  const std::optional<std::string>& customer_id, uint64_t created_ts_ms){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_product_);
    sqlite3_clear_bindings(stmt_insert_product_);

    sqlite3_bind_int(stmt_insert_product_, 1, product_id);
    sqlite3_bind_text(stmt_insert_product_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_product_, 3, serial.c_str(), -1, SQLITE_TRANSIENT);

    if(customer_id.has_value())
        sqlite3_bind_text(stmt_insert_product_, 4, customer_id->c_str(), -1, SQLITE_TRANSIENT);
    else
        sqlite3_bind_null(stmt_insert_product_, 4);

    sqlite3_bind_int64(stmt_insert_product_, 5, created_ts_ms);

    bool ok = sqlite3_step(stmt_insert_product_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_product_);
    return ok;
}

bool TelemetryDB::operation_exist(int operation_id)
{
    const char* sql = "SELECT 1 FROM operation_st WHERE id=? LIMIT 1;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        return false;

    sqlite3_bind_int(stmt, 1, operation_id);

    bool exists = (sqlite3_step(stmt) == SQLITE_ROW);

    sqlite3_finalize(stmt);
    return exists;
}


bool TelemetryDB::insert_operation(int operation_id, const std::string& name)
{
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_operation_);

    sqlite3_bind_int(stmt_insert_operation_, 1, operation_id);
    sqlite3_bind_text(stmt_insert_operation_, 2, name.c_str(), -1, SQLITE_TRANSIENT);

    bool ok = sqlite3_step(stmt_insert_operation_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_operation_);
    return ok;
}

bool TelemetryDB::customer_exist(const std::string& customer_id){
    const char* sql = "SELECT 1 FROM customer_st WHERE id=? LIMIT 1;";
    
    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        return false;
    }
    sqlite3_bind_text(stmt, 1, customer_id.c_str(), -1, SQLITE_TRANSIENT);
    
    const bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
    sqlite3_finalize(stmt);
    return exists;
}

bool TelemetryDB::insert_customer(const std::string& customer_id, const std::string& name, uint64_t created_ts_ms){

    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_customer_);

    sqlite3_bind_text(stmt_insert_customer_, 1, customer_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_customer_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_customer_, 3, static_cast<sqlite3_int64>(created_ts_ms));

    const bool ok = sqlite3_step(stmt_insert_customer_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_customer_);
    sqlite3_clear_bindings(stmt_insert_customer_);
    return ok;
}

bool TelemetryDB::link_product_operation(int product_id, int operation_id, int cycle_time_ms, int breakdown_time_ms){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_link_product_operation_);
    sqlite3_clear_bindings(stmt_link_product_operation_);

    sqlite3_bind_int(stmt_link_product_operation_, 1, product_id);
    sqlite3_bind_int(stmt_link_product_operation_, 2, operation_id);
    sqlite3_bind_int(stmt_link_product_operation_, 3, cycle_time_ms);
    sqlite3_bind_int(stmt_link_product_operation_, 4, breakdown_time_ms);

    const bool ok = sqlite3_step(stmt_link_product_operation_) == SQLITE_DONE;

    sqlite3_reset(stmt_link_product_operation_);
    sqlite3_clear_bindings(stmt_link_product_operation_);
    
    return ok;
}

bool TelemetryDB::insert_suspension_plan(int id, const std::string& name, int start_hhmm, int end_hhmm){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_suspension_plan_);
    sqlite3_clear_bindings(stmt_insert_suspension_plan_);

    sqlite3_bind_int(stmt_insert_suspension_plan_, 1, id);
    sqlite3_bind_text(stmt_insert_suspension_plan_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_suspension_plan_, 3, start_hhmm);
    sqlite3_bind_int(stmt_insert_suspension_plan_, 4, end_hhmm);

    const bool ok = sqlite3_step(stmt_insert_suspension_plan_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_suspension_plan_);
    sqlite3_clear_bindings(stmt_insert_suspension_plan_);
    
    return ok;
}

bool TelemetryDB::link_suspension_plan_machine(int suspension_plan_id, const std::string& machine_id){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_link_suspension_plan_machine_);
    sqlite3_clear_bindings(stmt_link_suspension_plan_machine_);

    sqlite3_bind_int(stmt_link_suspension_plan_machine_, 1, suspension_plan_id);
    sqlite3_bind_text(stmt_link_suspension_plan_machine_, 2, machine_id.c_str(), -1, SQLITE_TRANSIENT);

    const bool ok = sqlite3_step(stmt_link_suspension_plan_machine_) == SQLITE_DONE;

    sqlite3_reset(stmt_link_suspension_plan_machine_);
    sqlite3_clear_bindings(stmt_link_suspension_plan_machine_);

    return ok;
}

std::vector<ControllerRecord> TelemetryDB::load_controllers(){
    std::vector<ControllerRecord> rows;

    const char* sql = "SELECT id, name, serial, created_ts_ms FROM controller_st ORDER BY id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        std::cerr << "[TelemetryDB] load_controller prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while (sqlite3_step(stmt) == SQLITE_ROW){
    
        ControllerRecord row;
        row.id = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 0));
        row.name = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 1));
        row.serial = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 2));
        row.created_ts_ms = static_cast<uint64_t> (sqlite3_column_int64(stmt, 3));
        rows.push_back(std::move(row));
    }       

    sqlite3_finalize(stmt);
    return rows;
}   

std::vector<MachineRecord> TelemetryDB::load_machines(){
    std::vector<MachineRecord> rows;

    const char* sql = "SELECT id, controller_id, name, serial, created_ts_ms FROM machine_st ORDER BY id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if(sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK){
        std::cerr << "[TelemetryDB] load_machine prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while(sqlite3_step(stmt) == SQLITE_ROW){
        MachineRecord row;
        row.id = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 0));
        row.controller_id = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 1));
        row.name = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 2));
        row.serial = reinterpret_cast<const char*> (sqlite3_column_text(stmt, 3));
        row.created_ts_ms = static_cast<uint64_t> (sqlite3_column_int64(stmt, 4));
        rows.push_back(std::move(row));
    }

    sqlite3_finalize(stmt);
    return rows;
}

std::vector<OperatorRecord> TelemetryDB::load_operators() {
    std::vector<OperatorRecord> rows;
    const char* sql = "SELECT id, name, serial, created_ts_ms FROM operator_st ORDER BY id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] load_operators prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        OperatorRecord row;
        row.id = sqlite3_column_int(stmt, 0);
        row.name = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
        row.serial = sqlite3_column_text(stmt, 2) ? reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2)) : "";
        row.created_ts_ms = static_cast<uint64_t>(sqlite3_column_int64(stmt, 3));
        rows.push_back(std::move(row));
    }

    sqlite3_finalize(stmt);
    return rows;
}

std::vector<ProductRecord> TelemetryDB::load_products() {
    std::vector<ProductRecord> rows;
    const char* sql =
        "SELECT p.id, p.name, p.serial, p.customer_id, COALESCE(c.name, ''), p.created_ts_ms "
        "FROM product_st p "
        "LEFT JOIN customer_st c ON c.id = p.customer_id "
        "ORDER BY p.id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] load_products prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        ProductRecord row;
        row.id = sqlite3_column_int(stmt, 0);
        row.name = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
        row.serial = sqlite3_column_text(stmt, 2) ? reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2)) : "";
        if (sqlite3_column_type(stmt, 3) != SQLITE_NULL) {
            row.customer_id = std::string(reinterpret_cast<const char*>(sqlite3_column_text(stmt, 3)));
        }
        row.customer_name = sqlite3_column_text(stmt, 4) ? reinterpret_cast<const char*>(sqlite3_column_text(stmt, 4)) : "";
        row.created_ts_ms = static_cast<uint64_t>(sqlite3_column_int64(stmt, 5));
        rows.push_back(std::move(row));
    }

    sqlite3_finalize(stmt);
    return rows;
}

std::vector<OperationRecord> TelemetryDB::load_operations() {
    std::vector<OperationRecord> rows;
    const char* sql = "SELECT id, name FROM operation_st ORDER BY id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] load_operations prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        OperationRecord row;
        row.id = sqlite3_column_int(stmt, 0);
        row.name = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
        rows.push_back(std::move(row));
    }

    sqlite3_finalize(stmt);
    return rows;
}

std::vector<ProductOperationRecord> TelemetryDB::load_product_operations() {
    std::vector<ProductOperationRecord> rows;
    const char* sql =
        "SELECT product_id, operation_id, cycle_time_ms, breakdown_time_ms "
        "FROM product_operation_st ORDER BY product_id, operation_id;";

    sqlite3_stmt* stmt = nullptr;
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] load_product_operations prepare failed: " << sqlite3_errmsg(db_) << "\n";
        return rows;
    }

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        ProductOperationRecord row;
        row.product_id = sqlite3_column_int(stmt, 0);
        row.operation_id = sqlite3_column_int(stmt, 1);
        row.cycle_time_ms = sqlite3_column_int(stmt, 2);
        row.breakdown_time_ms = sqlite3_column_int(stmt, 3);
        rows.push_back(std::move(row));
    }

    sqlite3_finalize(stmt);
    return rows;
}

bool TelemetryDB::seed_master_data() {
    const uint64_t now_ms = static_cast<uint64_t>(now_epoch_ms());

    if (!controller_exist("1")) {
        if (!insert_controller("1", "FLOOR_PRO", "170X24024", now_ms)) return false;
    }

    if (!customer_exist("1")) if (!insert_customer("1", "britannia", now_ms)) return false;
    if (!customer_exist("2")) if (!insert_customer("2", "montgomery", now_ms)) return false;
    if (!customer_exist("3")) if (!insert_customer("3", "berkshire", now_ms)) return false;

    if (!machine_exist("1")) if (!insert_machine("1", "1", "housing", "HSE1", now_ms)) return false;
    if (!machine_exist("2")) if (!insert_machine("2", "1", "assembly", "ASM1", now_ms)) return false;
    if (!machine_exist("3")) if (!insert_machine("3", "1", "tightening", "TGT1", now_ms)) return false;
    if (!machine_exist("4")) if (!insert_machine("4", "1", "testing", "TST1", now_ms)) return false;
    if (!machine_exist("5")) if (!insert_machine("5", "1", "name plate", "NPL1", now_ms)) return false;

    if (!operator_exist(1)) if (!insert_operator(1, "Dinesh", "dinesh99", now_ms)) return false;
    if (!operator_exist(2)) if (!insert_operator(2, "Mahesh", "mahesh98", now_ms)) return false;
    if (!operator_exist(3)) if (!insert_operator(3, "Rajesh", "rajesh97", now_ms)) return false;
    if (!operator_exist(4)) if (!insert_operator(4, "Ramesh", "ramesh96", now_ms)) return false;
    if (!operator_exist(5)) if (!insert_operator(5, "Suresh", "suresh95", now_ms)) return false;

    if (!product_exist(1)) if (!insert_product(1, "mango", "aam", std::optional<std::string>{"1"}, now_ms)) return false;
    if (!product_exist(2)) if (!insert_product(2, "apple", "seb", std::optional<std::string>{"2"}, now_ms)) return false;
    if (!product_exist(3)) if (!insert_product(3, "banana", "kela", std::optional<std::string>{"2"}, now_ms)) return false;
    if (!product_exist(4)) if (!insert_product(4, "berry", "jamun", std::optional<std::string>{"3"}, now_ms)) return false;
    if (!product_exist(5)) if (!insert_product(5, "orange", "santra", std::optional<std::string>{"3"}, now_ms)) return false;

    if (!operation_exist(1)) if (!insert_operation(1, "peeling")) return false;
    if (!operation_exist(2)) if (!insert_operation(2, "chopping")) return false;
    if (!operation_exist(3)) if (!insert_operation(3, "blending")) return false;
    if (!operation_exist(4)) if (!insert_operation(4, "processing")) return false;
    if (!operation_exist(5)) if (!insert_operation(5, "packing")) return false;

    link_product_operation(1, 1, 5000, 10000);
    link_product_operation(1, 2, 4000, 7000);
    link_product_operation(1, 3, 3000, 5000);
    link_product_operation(1, 4, 1000, 6000);
    link_product_operation(1, 5, 4000, 6000);
    link_product_operation(2, 1, 9000, 15000);
    link_product_operation(2, 2, 3000, 5000);
    link_product_operation(2, 3, 5000, 8000);
    link_product_operation(2, 4, 1000, 3000);
    link_product_operation(2, 5, 3000, 4000);
    link_product_operation(3, 1, 6000, 7000);
    link_product_operation(3, 2, 5000, 7000);
    link_product_operation(3, 3, 8000, 10000);
    link_product_operation(3, 4, 4000, 6000);
    link_product_operation(3, 5, 2000, 5000);
    link_product_operation(4, 1, 7000, 10000);
    link_product_operation(4, 2, 5000, 8000);
    link_product_operation(4, 3, 7000, 9000);
    link_product_operation(4, 4, 4000, 7000);
    link_product_operation(4, 5, 8000, 14000);
    link_product_operation(5, 1, 20000, 30000);
    link_product_operation(5, 2, 40000, 50000);
    link_product_operation(5, 3, 50000, 60000);
    link_product_operation(5, 4, 60000, 70000);
    link_product_operation(5, 5, 300000, 360000);

    insert_suspension_plan(1, "lunch", 1200, 1300);
    insert_suspension_plan(2, "inspection", 1700, 1800);
    insert_suspension_plan(3, "dinner", 2100, 2200);

    link_suspension_plan_machine(1, "1");
    link_suspension_plan_machine(1, "2");
    link_suspension_plan_machine(1, "3");
    link_suspension_plan_machine(1, "4");
    link_suspension_plan_machine(1, "5");
    link_suspension_plan_machine(2, "4");
    link_suspension_plan_machine(3, "1");
    link_suspension_plan_machine(3, "2");
    link_suspension_plan_machine(3, "3");
    link_suspension_plan_machine(3, "4");
    link_suspension_plan_machine(3, "5");

    return true;
}



// ---------------- HISTORICAL LOGGING ----------------
bool TelemetryDB::has_open_suspension_locked(const std::string& machine_id) {
    const char* sql = "SELECT 1 FROM suspension_st WHERE machine_id = ? AND end_ts_ms IS NULL LIMIT 1;";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare open suspension lookup failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    sqlite3_bind_text(stmt, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    const bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
    sqlite3_finalize(stmt);
    return exists;
}

bool TelemetryDB::has_open_breakdown_locked(const std::string& machine_id) {
    const char* sql = "SELECT 1 FROM breakdown_st WHERE machine_id = ? AND end_ts_ms IS NULL LIMIT 1;";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare open breakdown lookup failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    sqlite3_bind_text(stmt, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    const bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
    sqlite3_finalize(stmt);
    return exists;
}

bool TelemetryDB::put_suspension(const std::string& machine_id, const std::string& reason){
    if(!db_ || !stmt_insert_suspension_) return false;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if (has_open_suspension_locked(machine_id)) {
        std::cerr << "[TelemetryDB] put_suspension rejected: machine already suspended: "
                  << machine_id << "\n";
        return false;
    }

    sqlite3_reset(stmt_insert_suspension_);
    sqlite3_clear_bindings(stmt_insert_suspension_);
    sqlite3_bind_text(stmt_insert_suspension_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_suspension_, 2, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_suspension_, 3, now_epoch_ms());
    sqlite3_bind_null(stmt_insert_suspension_, 4);

    const bool ok = (sqlite3_step(stmt_insert_suspension_) == SQLITE_DONE);
    if (!ok) {
        std::cerr << "[TelemetryDB] put_suspension failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_suspension_);
    sqlite3_clear_bindings(stmt_insert_suspension_);
    return ok;
}

bool TelemetryDB::pull_suspension(const std::string& machine_id){
    if(!db_ || !stmt_pull_suspension_) return false;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if (!has_open_suspension_locked(machine_id)) {
        return false;
    }

    sqlite3_reset(stmt_pull_suspension_);
    sqlite3_clear_bindings(stmt_pull_suspension_);
    sqlite3_bind_int64(stmt_pull_suspension_, 1, now_epoch_ms());
    sqlite3_bind_text(stmt_pull_suspension_, 2, machine_id.c_str(), -1, SQLITE_TRANSIENT);

    const bool ok = (sqlite3_step(stmt_pull_suspension_) == SQLITE_DONE && sqlite3_changes(db_) > 0);
    if (!ok) {
        std::cerr << "[TelemetryDB] pull_suspension failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_pull_suspension_);
    sqlite3_clear_bindings(stmt_pull_suspension_);
    return ok;
}

void TelemetryDB::log_breakdown(const std::string& machine_id, const std::string& reason, int operator_id) {
    if (!db_ || !stmt_insert_breakdown_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_breakdown_);
    sqlite3_clear_bindings(stmt_insert_breakdown_);

    sqlite3_bind_text(stmt_insert_breakdown_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_breakdown_, 2, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_breakdown_, 3, operator_id);
    sqlite3_bind_int64(stmt_insert_breakdown_, 4, now_epoch_ms());
    sqlite3_bind_null(stmt_insert_breakdown_, 5);

    if (sqlite3_step(stmt_insert_breakdown_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_breakdown_);
    sqlite3_clear_bindings(stmt_insert_breakdown_);
}

bool TelemetryDB::pull_breakdown(const std::string& machine_id){
    if (!db_ || !stmt_pull_breakdown_) return false;
    std::lock_guard<std::mutex> lk(db_mtx_);

    if (!has_open_breakdown_locked(machine_id)) {
        return false;
    }

    sqlite3_reset(stmt_pull_breakdown_);
    sqlite3_clear_bindings(stmt_pull_breakdown_);

    sqlite3_bind_int64(stmt_pull_breakdown_, 1, now_epoch_ms());
    sqlite3_bind_text(stmt_pull_breakdown_, 2, machine_id.c_str(), -1, SQLITE_TRANSIENT);

    const bool ok = (sqlite3_step(stmt_pull_breakdown_) == SQLITE_DONE && sqlite3_changes(db_) > 0);
    if (!ok) {
        std::cerr << "[TelemetryDB] pull_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
    }

    sqlite3_reset(stmt_pull_breakdown_);
    sqlite3_clear_bindings(stmt_pull_breakdown_);

    return ok;
}

void TelemetryDB::log_command(const std::string& machine_id, const std::string& command, const std::string& reason, int operator_id) {
    
    if (!db_ || !stmt_insert_command_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_command_);
    sqlite3_clear_bindings(stmt_insert_command_);
    sqlite3_bind_text(stmt_insert_command_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_command_, 2, command.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_command_, 3, operator_id);
    sqlite3_bind_text(stmt_insert_command_, 4, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_command_, 5, now_epoch());
    if (sqlite3_step(stmt_insert_command_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_command failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_command_);
    sqlite3_clear_bindings(stmt_insert_command_);
}

void TelemetryDB::log_rejection(const std::string& machine_id, int operator_id, std::optional<int> product_id, std::optional<int> operation_id, uint64_t production_count, const std::string& reason, uint64_t rejection_ts_ms) {

    if (!db_ || !stmt_insert_rejection_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_rejection_);
    sqlite3_clear_bindings(stmt_insert_rejection_);

    sqlite3_bind_text(stmt_insert_rejection_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_rejection_, 2, operator_id);

    if (product_id.has_value()) sqlite3_bind_int(stmt_insert_rejection_, 3, product_id.value());
    else sqlite3_bind_null(stmt_insert_rejection_, 3);

    if (operation_id.has_value()) sqlite3_bind_int(stmt_insert_rejection_, 4, operation_id.value());
    else sqlite3_bind_null(stmt_insert_rejection_, 4);

    sqlite3_bind_int64(stmt_insert_rejection_, 5, static_cast<sqlite3_int64>(production_count));
    sqlite3_bind_text(stmt_insert_rejection_, 6, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_rejection_, 7, static_cast<sqlite3_int64>(rejection_ts_ms));

    if (sqlite3_step(stmt_insert_rejection_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_rejection failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_rejection_);
    sqlite3_clear_bindings(stmt_insert_rejection_);
}

/* 

1) The feature this server provides is that you have the low level control over the machine, Meaning?
that you can only change the operation_id without changing the product. This is not how an actual machine 
works but this shows the flexibility you can have with this server. To change the product or the operation 
for a machine you have to send them in pair of {"product_id":1, "operaton_id":2}, And this is limited to some 
valid combinations only. Let's say if there are 3 products and total of 5 operation, then there exist 15
combination. Which must be added to the hardDB before using them. 

2) The machines cannot be stated as idle, as they are working on a product which is coming from a conveyer belt. 
which is a logical thing as if on machine input is determined upon the previous one, so if the previous one pauses
in between? then it breaks the whole chain for the machines after his place. But this server is not limited to those 
type of machines.

3) Let's say you want to only change the operations that machine is doing on the products. Then you must put them in
IDLE state, change the operation_id and only then you can resume the machine. same goes for the operation_id,
But changing the "operator_id" doesn't require these steps as changing of that parameter does not affect the machine
in any way. 

TO DO:-


    

    1) Fix "last_update_ts_ms" and "last_config_ts_ms" in the machine_st table as they are not being updated at all
    , The are showing time since epoch instead of the actual last update time and last config change time.
    "last_update_ts_ms" should be updated whenever machine has any change or when simulator publishes telemetry at
    the MQRTT. The "last_config_ts_ms" should be updated whenever there is a change in the machine configuration, 
    such as change in the "product_id", "operation_id" or "operator_id".


Type of EVENTS for a machine : Breakdown and Suspension.

    Breakdown means the machine is down involuntarily due to some issue, and it needs maintenance.
    This is not predicted at all, and it is not in the control of the operator. It will be logged with
    it's own "log_breakdown" command, a specific table for storing the log is also implemented. It'll
    also take the "operator_id" as one of it's parameters, so that we'll know which operator was
    responsible for the machine at the time of breakdown. The return log can be written in core as it
    is the single point of entry for all events and commands, and it can route the breakdown events
    to the "log_event" API with the appropriate parameters.

    Suspension means the machine is intentionally stopped by the operator, maybe for a break, maybe the
    machine needs maintainance or maybe the operator just feels like it. The dedicated API for this event
    is already implemented.

    The "log_command" API can be used for logging the operator commands, such as "start", "stop", "suspend". etc.
    This API can capture the command action and payload effectively, and we can also include the optional operator_id,
    if a command is issued by a specific operator. Similar to the log_event, the log_command can also be routed through
    the "Core" orchestrator, which will allow us to maintain a consistent logging mechanism for all commands and also to
    enrich the commmand logs with the optional contextual IDs when available.
*/
