#include "telemetry_db.h"
#include <iostream>
#include <chrono>

using namespace std::chrono;

static long now_epoch() {
    return static_cast<long>(duration_cast<seconds>(system_clock::now().time_since_epoch()).count());
}

TelemetryDB::TelemetryDB(const std::string& db_path, bool preload) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] Failed to open DB: " << sqlite3_errmsg(db_) << "\n";
        db_ = nullptr;
        return;
    }
    sqlite3_busy_timeout(db_, 3000); // This will avoid the database getting locked.

    init_schema();
    prepare_statements();

    // This will be used when we want to initiate in dev mode.
    if(preload){
        preload_machines();
    }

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
        CREATE TABLE IF NOT EXISTS machines (
            id INTEGER PRIMARY KEY,
            name TEXT,
            type TEXT,
            installed_on INTEGER
        );
        CREATE TABLE IF NOT EXISTS machine_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id INTEGER,
            event_type TEXT,
            reason TEXT,
            timestamp INTEGER,
            operator_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS commands (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id INTEGER,
            action TEXT,
            payload TEXT,
            timestamp INTEGER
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

    const char* select_machine_meta_sql = "SELECT id, name FROM machines WHERE id = ?;";
    if (sqlite3_prepare_v2(db_, select_machine_meta_sql, -1, &stmt_select_machine_meta_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare select_machine_meta failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    const char* insert_machine_meta_sql = "INSERT OR IGNORE INTO machines (id, name, type, installed_on) VALUES (?, ?, ?, ?);";
    if (sqlite3_prepare_v2(db_, insert_machine_meta_sql, -1, &stmt_insert_machine_meta_, nullptr) != SQLITE_OK) {
        std::cerr << "[TelemetryDB] prepare insert_machine_meta failed: " << sqlite3_errmsg(db_) << "\n";
        return false;
    }

    return true;
}

void TelemetryDB::finalize_statements() {
    std::lock_guard<std::mutex> lk(db_mtx_);
    if (stmt_insert_event_) { sqlite3_finalize(stmt_insert_event_); stmt_insert_event_ = nullptr; }
    if (stmt_insert_command_) { sqlite3_finalize(stmt_insert_command_); stmt_insert_command_ = nullptr; }
    if (stmt_select_machine_meta_) { sqlite3_finalize(stmt_select_machine_meta_); stmt_select_machine_meta_ = nullptr; }
    if (stmt_insert_machine_meta_) { sqlite3_finalize(stmt_insert_machine_meta_); stmt_insert_machine_meta_ = nullptr; }
}

// ---------------- REALTIME CACHE API ----------------
void TelemetryDB::update_realtime(int id, double temperature, double load, double rpm, const std::string& status) {
    // 1. This will updates the cache only

    bool is_new = false;
    {
        std::lock_guard<std::mutex> lk(cache_mtx_);

        //Checks if machine already exists or not.
        if(realtime_cache_.find(id) == realtime_cache_.end()){ 
            is_new = true;
        }
        
        // Creates or updates entry
        MachineRT &m = realtime_cache_[id]; 
        m.temperature = temperature;
        m.load = load;
        m.rpm = rpm;
        m.status = status;  
        m.last_update = now_epoch();
    }
    
    // Logging outside the mutex (IMP)
    if(is_new){
        std::cout << "[TelemetryDB] New machine discovered: " << id << "\n";
    }


    // 2. Inserting metadata seperatly to prevent deadlocks.
    if (db_) {
        std::lock_guard<std::mutex> db_lk(db_mtx_);
        sqlite3_reset(stmt_insert_machine_meta_);
        sqlite3_reset(stmt_insert_machine_meta_);
        sqlite3_bind_int(stmt_insert_machine_meta_, 1, id);
        std::string name = "Machine " + std::to_string(id);
        sqlite3_bind_text(stmt_insert_machine_meta_, 2, name.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt_insert_machine_meta_, 3, "simulated", -1, SQLITE_TRANSIENT);
        sqlite3_bind_int(stmt_insert_machine_meta_, 4, now_epoch());
        sqlite3_step(stmt_insert_machine_meta_);
        sqlite3_reset(stmt_insert_machine_meta_);
        
    }
}

bool TelemetryDB::get_realtime(int id, MachineRT& out) {
    std::lock_guard<std::mutex> lk(cache_mtx_);
    auto it = realtime_cache_.find(id);
    if (it == realtime_cache_.end()) return false;
    out = it->second;
    return true;
}

std::vector<json> TelemetryDB::get_all_machines() {
    std::vector<json> out;
    std::lock_guard<std::mutex> lk(cache_mtx_);
    for (const auto &kv : realtime_cache_) {
        json m;
        m["id"] = kv.first;
        m["temperature"] = kv.second.temperature;
        m["load"] = kv.second.load;
        m["rpm"] = kv.second.rpm;
        m["status"] = kv.second.status;
        m["last_update"] = kv.second.last_update;
        out.push_back(m);
    }
    return out;
}

json TelemetryDB::get_machine_by_id(int id) {
    MachineRT m;
    if (!get_realtime(id, m)) {
        // If not found in cache, try to read metadata from DB to return minimal info
        json res;
        res["error"] = "machine not found";
        return res;
    }
    json j;
    j["id"] = id;
    j["temperature"] = m.temperature;
    j["load"] = m.load;
    j["rpm"] = m.rpm;
    j["status"] = m.status;
    j["last_update"] = m.last_update;
    return j;
}

json TelemetryDB::get_stats() {
    json j;
    int total = 0, running = 0, suspended = 0, idle = 0;
    std::lock_guard<std::mutex> lk(cache_mtx_);
    for (const auto &kv : realtime_cache_) {
        total++;
        std::string s = kv.second.status;
        if (s == "Running") running++;
        else if (s == "Suspended") suspended++;
        else if (s == "Idle") idle++;
    }
    j["total_machines"] = total;
    j["running"] = running;
    j["idle"] = idle;
    j["suspended"] = suspended;
    return j;
}

void TelemetryDB::insert_machine_status(const std::string& machine_id, uint64_t production_count, uint32_t cycle_time_ms, uint64_t timestamp_ms){
    // TEMPORARY STUB
    // Purpose: allow core to operate with strig based identity.
    // Real peristence will be done after the completion of migration.
}

// ----------------Preloaded Metadata for Testing / Dev mode ----------------
void TelemetryDB::preload_machines(){
    //creating 5 fake machines for testing.
    for (int id = 1; id <= 5; id++){
        
        //Realtime cache
        update_realtime(id, 25.0 + id, 50, 1000 + id*100, "Running");

        // Sqlite metadata
        if(db_){
            std::lock_guard<std::mutex> lk(db_mtx_);
            if(stmt_insert_machine_meta_){
                sqlite3_reset(stmt_insert_machine_meta_);
                sqlite3_bind_int(stmt_insert_machine_meta_, 1, id);

                std::string name = "Machine " + std::to_string(id);
                sqlite3_bind_text(stmt_insert_machine_meta_, 2, name.c_str(), -1, SQLITE_TRANSIENT);

                sqlite3_bind_text(stmt_insert_machine_meta_, 3, "test_loader", -1, SQLITE_TRANSIENT);
                sqlite3_bind_int(stmt_insert_machine_meta_, 4, now_epoch());

                sqlite3_step(stmt_insert_machine_meta_);
                sqlite3_reset(stmt_insert_machine_meta_);
            }
        }
    }
    std::cout << "[TelemetryDB] Preloaded 5 test machines.\n";
}

// ---------------- HISTORICAL LOGGING ----------------
void TelemetryDB::log_event(int machine_id, const std::string& event_type, const std::string& reason, int operator_id) {
    if (!db_ || !stmt_insert_event_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_event_);
    sqlite3_bind_int(stmt_insert_event_, 1, machine_id);
    sqlite3_bind_text(stmt_insert_event_, 2, event_type.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_event_, 3, reason.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_event_, 4, now_epoch());
    sqlite3_bind_int(stmt_insert_event_, 5, operator_id);
    if (sqlite3_step(stmt_insert_event_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_event failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_event_);
}

void TelemetryDB::log_command(int machine_id, const std::string& action, const std::string& payload) {
    if (!db_ || !stmt_insert_command_) return;
    std::lock_guard<std::mutex> lk(db_mtx_);
    sqlite3_reset(stmt_insert_command_);
    sqlite3_bind_int(stmt_insert_command_, 1, machine_id);
    sqlite3_bind_text(stmt_insert_command_, 2, action.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt_insert_command_, 3, payload.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt_insert_command_, 4, now_epoch());
    if (sqlite3_step(stmt_insert_command_) != SQLITE_DONE) {
        std::cerr << "[TelemetryDB] log_command failed: " << sqlite3_errmsg(db_) << "\n";
    }
    sqlite3_reset(stmt_insert_command_);
}
