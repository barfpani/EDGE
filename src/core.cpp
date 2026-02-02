#include "core.h"
#include "mqtt_manager.h"
#include "telemetry_db.h"
#include "http_server.h"

#include <iostream>
#include <chrono>
#include <thread>

// Lifecycle

Core::Core() {
    std::cout << "[Core] Created\n";
}

Core::~Core() {
    std::cout << "[Core] Destroyed\n";
}

bool Core::init() {
    db_ = std::make_unique<TelemetryDB>("telemetry.db", false);          // The second parameter indicates that there will be no preloaded machines, In simulation MODE.

    //starting the MQTT
    mqtt_ = std::make_unique<MQTTManager>(this, db_.get());
    mqtt_ -> start();

    //starting HTTP server
    http_ = std::make_unique<HTTPServer>(db_.get(), mqtt_.get());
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
    std::lock_guard<std::mutex> lock(machine_mtx_);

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
    std::optional<Sim_state> state
) {
    std::lock_guard<std::mutex> lock(machine_mtx_);

    // Get or create machine memory slot.
    MachineState& m = get_or_create_machine(machine_id);

    //code invariants
    m.seen = true;
    m.last_seen_ts_ms = timestamp_ms;
    
    //derived producing logic
    //Producing is true only if production count is increased
    if(production_count > m.production_count){
        m.producing = true;
    }
    else{
        m.producing = false;
    }

    //update telemetry (last known)
    m.production_count = production_count;
    m.last_cycle_time_ms = static_cast<int32_t>(cycle_time_ms);

    // Optional ID propagation (NON-DESTRUCTIVE)
    // Only update when present, Nullopt means "no change".
    if(product_id.has_value()){
        m.product_id = product_id;
    }

    if(operation_id.has_value()){
        m.operation_id = operation_id;
    }

    if(operator_id.has_value()){
        m.operator_id = operator_id;
    }

    //Simulator reported state update (if present)
    if(state.has_value()){
        m.reported_state = state.value();
    }

    //persistence (semantic, temporary right now)
    if(db_){
        db_->insert_machine_status(
            machine_id,
            production_count,
            cycle_time_ms,
            timestamp_ms
        );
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