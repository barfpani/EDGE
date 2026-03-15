#include "core.h"
#include "mqtt_manager.h"
#include "telemetry_db.h"
#include "http_server.h"
#include <iostream>
#include <chrono>
#include <thread>

namespace {
const char* state_to_command(Sim_state state) {
    switch (state) {
        case Sim_state::RUNNING:
            return "start";
        case Sim_state::IDLE:
            return "stop";
        case Sim_state::BREAKDOWN:
            return "breakdown";
        case Sim_state::SUSPENSION:
            return "suspend";
    }
    return "unknown";
}
}

// Lifecycle

Core::Core() {
    std::cout << "[Core] Created\n";
}

Core::~Core() {
    std::cout << "[Core] Destroyed\n";
}

bool Core::init() {
    db_ = std::make_unique<TelemetryDB>("telemetry.db");

    //starting the MQTT
    mqtt_ = std::make_unique<MQTTManager>(this, db_.get());
    mqtt_ -> start();

    //starting HTTP server
    http_ = std::make_unique<HTTPServer>(this);
    http_-> start(8080);

    return true;
}

void Core::run() {
    std::cout << "[Core] Running main loop...\n";
    // Placeholder for main event loop (MQTT + HTTP)
    std::cout << "[Core] Server running. Press Ctrl+C to stop.\n";
    while (true) {
        // Sleep loop
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
}

void Core::shutdown() {
    std::cout << "[Core] Shutting down modules...\n";
    http_.reset();
    db_.reset();
    mqtt_.reset();
    std::cout << "[Core] Clean shutdown.\n";
}

//This is a Machine registry, Think of this as a "Invariant Enforcer"

MachineState& Core::get_or_create_machine(
    const std::string& machine_id
) {
    auto it = machines_.find(machine_id);
    if(it == machines_.end()){
        auto res = machines_. emplace(
            machine_id,
            MachineState{machine_id}
        );
        return res.first->second;
    }

    return it->second;
}

//These will be called by MQTTManager

void Core::on_machine_status(
    const std::string& machine_id,
    uint64_t production_count,
    uint32_t cycle_time_ms,
    uint64_t timestamp_ms,
    std::optional<uint32_t> product_id,
    std::optional<uint32_t> operation_id,
    std::optional<uint32_t> operator_id,
    Sim_state state
) {
    std::lock_guard<std::mutex> lock(machine_mtx_);

    MachineState& m = get_or_create_machine(machine_id);

    bool first_seen = !m.seen;
    Sim_state prev_state = m.reported_state;

    if(first_seen){
        m.seen = true;

        if(db_){
            std::string controller_id = "Unknown";
            db_->insert_machine(machine_id, controller_id);
        }
    }

    // Producing is derived from count delta before we overwrite the last value.
    m.producing = production_count > m.production_count;

    m.last_seen_ts_ms = timestamp_ms;
    m.last_cycle_time_ms = cycle_time_ms;
    m.production_count = production_count;
    m.product_id = product_id;
    m.operation_id = operation_id;
    m.operator_id = operator_id;
    m.reported_state = state;

    Sim_state new_state = m.reported_state;

    if(!first_seen && prev_state != new_state){
        if(db_){
            if(new_state == Sim_state::BREAKDOWN && operator_id.has_value()){
                db_->log_breakdown(machine_id, "Machine entered breakdown", static_cast<int>(operator_id.value()));
            } else if(new_state == Sim_state::SUSPENSION){
                db_->log_suspension(machine_id, "Machine entered suspension", timestamp_ms, std::nullopt);
            }
        }

        std::cout << "[Core] State transition " << machine_id << " : "
                  << static_cast<int>(prev_state) << " -> " << static_cast<int>(new_state) << "\n";
    }
}

bool Core::get_machine_state(
    const std::string& machine_id,
    MachineState& out
)   const {
        std::lock_guard<std::mutex> lock(machine_mtx_);

        auto it = machines_.find(machine_id);
        if(it == machines_.end()) {
            return false;
        }

        out = it->second;
        return true;
}

std::vector<MachineState> Core::get_all_machines() const {
    std::lock_guard<std::mutex> lock(machine_mtx_);
    std::vector<MachineState> all;
    for(const auto& kv : machines_){
        all.push_back(kv.second);
    }
    return all;
}

bool Core::issue_command(const std::string& machine_id, const std::string& command, const std::string& reason, int operator_id){
    if(mqtt_){
        mqtt_-> publish("PPTPL/edge/170X24024/" + machine_id + "/command", command, reason);
        std::cout << "[Core] Issued command to " << machine_id << " Command: " << command << " Reason: " << reason << " Operator ID: " << operator_id << "\n";
        return true;
    }
    std::cerr << "[Core] MQTT module not available. Cannot issue command.\n";
    return false;
}

bool Core::suspend_machine(const std::string& machine_id, const std::string& reason, std::optional<uint64_t> start_hhmm, std::optional<uint64_t> end_hhmm){
    if(mqtt_){
        mqtt_ -> publish("PPTPL/edge/170X24024/" + machine_id + "/suspend", R"({"status":"suspended"})", reason);
        std::cout << "[Core] Machine : " << machine_id << " suspended. Reason : " << reason << "\n";    
        (void)start_hhmm;
        (void)end_hhmm;
        return true;
    }
    std::cerr << "[Core] MQTT module not available. Cannot suspend machine.\n";
    return false;
}

void Core::register_pending_state_change(const std::string& request_id, const std::string& machine_id, Sim_state target_state, const std::string& reason, int operator_id) {
    std::lock_guard<std::mutex> lock(pending_mtx_);
    pending_state_changes_[request_id] = PendingStateChange{machine_id, target_state, reason, operator_id};
}

void Core::on_state_change_response(const std::string& request_id, bool accepted, std::optional<Sim_state> result_state, const std::string& message) {
    PendingStateChange pending;
    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        const auto it = pending_state_changes_.find(request_id);
        if (it == pending_state_changes_.end()) {
            std::cerr << "[Core] Unknown state change response request_id: " << request_id << "\n";
            return;
        }
        pending = it->second;
        pending_state_changes_.erase(it);
    }

    if (!accepted) {
        std::cerr << "[Core] State change rejected for " << pending.machine_id
                  << " request_id = " << request_id << " message = " << message << "\n";
        return;
    }

    if (result_state.has_value()) {
        std::lock_guard<std::mutex> lock(machine_mtx_);
        auto it = machines_.find(pending.machine_id);
        if (it != machines_.end()) {
            it->second.reported_state = result_state.value();
        }
    }

    if (db_) {
        if (result_state.has_value() && result_state.value() == Sim_state::SUSPENSION) {
            db_->log_suspension(pending.machine_id, pending.reason, std::nullopt, std::nullopt);
        } else if (pending.operator_id >= 0) {
            db_->log_command(pending.machine_id, state_to_command(pending.target_state), pending.reason, pending.operator_id);
        }
    }

    std::cout << "[Core] Confirmed state change for " << pending.machine_id
              << " request_id=" << request_id << " message=" << message << "\n";
}

void Core::on_breakdown_reason(const std::string& machine_id, const std::string& reason) {
    std::optional<int> operator_id;
    {
        std::lock_guard<std::mutex> lock(machine_mtx_);
        const auto it = machines_.find(machine_id);
        if (it != machines_.end() && it->second.operator_id.has_value()) {
            operator_id = static_cast<int>(it->second.operator_id.value());
        }
    }

    if (!db_) {
        return;
    }

    db_->log_breakdown(machine_id, reason, operator_id.value_or(-1));
}
