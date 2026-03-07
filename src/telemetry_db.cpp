#include "telemetry_db.h"
#include <iostream>
#include <chrono>
#include <optional>

using namespace std::chrono;

static long now_epoch() {
    return static_cast<long>(duration_cast<seconds>(system_clock::now().time_since_epoch()).count());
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
        CREATE TABLE IF NOT EXISTS commands (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            action TEXT NOT NULL,
            operator_id INTEGER NOT NULL,
            payload TEXT,
            timestamp INTEGER NOT NULL,
            FOREIGN KEY (operator_id) REFERENCES operator_st(id),
            FOREIGN KEY(machine_id) REFERENCES machine_st(id)
        );
        CREATE TABLE IF NOT EXISTS breakdown_st (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            reason TEXT,
            operator_id INTEGER,
            timestamp INTEGER NOT NULL,
            FOREIGN KEY(machine_id) REFERENCES machine_st(id),
            FOREIGN KEY(operator_id) REFERENCES operator_st(id)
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

    const char* insert_breakdown_sql =
        "INSERT INTO breakdown_st (machine_id, reason, operator_id, timestamp) VALUES (?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_breakdown_sql, -1, &stmt_insert_breakdown_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_command_sql =
        "INSERT INTO commands (machine_id, action, operator_id, payload, timestamp) VALUES (?, ?, ?, ?, ?);";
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
    if (stmt_insert_breakdown_) { sqlite3_finalize(stmt_insert_breakdown_); stmt_insert_breakdown_ = nullptr; }
    if (stmt_insert_command_) { sqlite3_finalize(stmt_insert_command_); stmt_insert_command_ = nullptr; }
    if (stmt_insert_controller_) { sqlite3_finalize(stmt_insert_controller_); stmt_insert_controller_ = nullptr; }
    if (stmt_insert_machine_) { sqlite3_finalize(stmt_insert_machine_); stmt_insert_machine_ = nullptr; }
    if (stmt_insert_operator_) { sqlite3_finalize(stmt_insert_operator_); stmt_insert_operator_ = nullptr; }
    if (stmt_insert_product_) { sqlite3_finalize(stmt_insert_product_); stmt_insert_product_ = nullptr; }
    if (stmt_insert_operation_) { sqlite3_finalize(stmt_insert_operation_); stmt_insert_operation_ = nullptr; }
    if (stmt_link_product_operation_) { sqlite3_finalize(stmt_link_product_operation_); stmt_link_product_operation_ = nullptr; }
    if (stmt_insert_suspension_) { sqlite3_finalize(stmt_insert_suspension_); stmt_insert_suspension_ = nullptr; }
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

bool TelemetryDB::insert_controller(const std::string& controller_id, const std::string& name, const std::string& user, uint64_t created_ts_ms){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_controller_);
    
    sqlite3_bind_text(stmt_insert_controller_, 1, controller_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_controller_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_controller_, 3, user.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_controller_, 4, created_ts_ms);

    bool ok = sqlite3_step(stmt_insert_controller_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_controller_);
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

bool TelemetryDB::insert_machine(const std::string& machine_id, const std::string& controller, const std::string& name){
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_machine_);

    sqlite3_bind_text(stmt_insert_machine_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_machine_, 2, controller.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_machine_, 3, name.c_str(), -1, SQLITE_TRANSIENT);

    bool ok = sqlite3_step(stmt_insert_machine_) == SQLITE_DONE;

    sqlite3_reset(stmt_insert_machine_);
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

bool TelemetryDB::insert_operator(int operator_id, const std::string& name, uint64_t created_ts_ms){

    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_operator_);

    sqlite3_bind_int(stmt_insert_operator_, 1, operator_id);
    sqlite3_bind_text(stmt_insert_operator_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_operator_, 3, created_ts_ms);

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


bool TelemetryDB::insert_product(int product_id, const std::string& name, const std::optional<std::string>& customer_id, uint64_t created_ts_ms){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_insert_product_);

    sqlite3_bind_int(stmt_insert_product_, 1, product_id);
    sqlite3_bind_text(stmt_insert_product_, 2, name.c_str(), -1, SQLITE_TRANSIENT);

    if(customer_id.has_value())
        sqlite3_bind_text(stmt_insert_product_, 3, customer_id->c_str(), -1, SQLITE_TRANSIENT);
    else
        sqlite3_bind_null(stmt_insert_product_, 3);

    sqlite3_bind_int64(stmt_insert_product_, 4, created_ts_ms);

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

bool TelemetryDB::link_product_operation(int product_id, int operation_id){
    
    std::lock_guard<std::mutex> lk(db_mtx_);

    sqlite3_reset(stmt_link_product_operation_);

    sqlite3_bind_int(stmt_link_product_operation_, 1, product_id);
    sqlite3_bind_int(stmt_link_product_operation_, 2, operation_id);

    bool ok = sqlite3_step(stmt_link_product_operation_) == SQLITE_DONE;

    sqlite3_reset(stmt_link_product_operation_);
    return ok;
}


// ---------------- HISTORICAL LOGGING ----------------
void TelemetryDB::log_suspension(const std::string& machine_id, const std::string& reason, uint64_t start_hhmm, uint64_t end_hhmm){
    if(!db_ || !stmt_insert_suspension_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_suspension_);
    sqlite3_bind_text(stmt_insert_suspension_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_suspension_, 2, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_suspension_, 3, start_hhmm);
    sqlite3_bind_int64(stmt_insert_suspension_, 4, end_hhmm);

    if (sqlite3_step(stmt_insert_suspension_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_suspension failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_suspension_);
}

void TelemetryDB::log_breakdown(const std::string& machine_id, const std::string& reason, int operator_id) {
    if (!db_ || !stmt_insert_breakdown_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_breakdown_);
    sqlite3_bind_text(stmt_insert_breakdown_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_breakdown_, 2, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_breakdown_, 3, operator_id);
    sqlite3_bind_int64(stmt_insert_breakdown_, 4, now_epoch());
    if (sqlite3_step(stmt_insert_breakdown_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_breakdown failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_breakdown_);
}

void TelemetryDB::log_event(const std::string& machine_id, const std::string& event_type, const std::string& reason, int operator_id, std::optional<uint64_t> start_hhmm, std::optional<uint64_t> end_hhmm) {
    // Compatibility shim while callers migrate to dedicated APIs.
    if (event_type == "Breakdown" || event_type == "BREAKDOWN" || event_type == "breakdown") {
        log_breakdown(machine_id, reason, operator_id);
    }
    else if(event_type == "Suspension" || event_type == "SUSPENSION" || event_type == "suspension") {
        log_suspension(machine_id, reason, start_hhmm.value_or(now_epoch()), end_hhmm.value_or(0));
    }
    else {
        std::cerr << "[TelemetryDB] log_event received unknown event_type: " << event_type << "\n";
    }

    // This case sensitive will be implemented in the core. Only the "if" statement is important here, so the log_event api is not needed. Or we can do this thing is that,
    // keep the log_event api and use it for routing suspension and breakdown event. but core will only call the log_event for these two events and not for any other event.
    // and then inside the log_event we can have the if statement for capturing the "breakdown" and "suspension" event_type and then log it accordingly.
    // This way we can maintain a single point of entry for all events and also to have a structured logging for breakdown and suspension events.
}


void TelemetryDB::log_command(const std::string& machine_id, const std::string& command, int operator_id, const std::string& payload) {
    if (!db_ || !stmt_insert_command_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_command_);
    sqlite3_bind_text(stmt_insert_command_, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_command_, 2, command.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_command_, 3, operator_id);
    sqlite3_bind_text(stmt_insert_command_, 4, payload.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt_insert_command_, 5, now_epoch());
    if (sqlite3_step(stmt_insert_command_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_command failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_command_);
}


/* TO DO:- 


Now the "log_command" api is used for logging the operator commands. The "log_event" api is used for logging the machine_events 
such as breakdown and suspension, it is the entry point for both the machine events which will exist. The simulator sends the 
status of the machine in ENUMS. So the enums can be mapped with the "Sim_state" ENUM Class inside the core.h file. 


The "log_suspension" API is added to log the machine suspensions with reason and timestamps.
After this API is fully integrated, we can re-route the old "log_event" calls for suspension events from
"HTTPServer" and "MQTTManager" to this new API, which will allow us to have a more structured logging
for suspensions and also to maintain the historical suspension data in a separate table for better analysis.


(After these APIs are completed):- re-route the old "log_command" and "log_event" calls from 
"HTTPServer" and "MQTTManager" to the new "Core" orchestrator,
and then from "Core" to the DB. This way we can have a single point of entry
for all machine status updates and commands, which will allow us to maintain a more
consistent state and also to enrich the events with the optional contextual IDs when available.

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
