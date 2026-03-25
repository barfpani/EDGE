#include "core.h"
#include "mqtt_manager.h"
#include "telemetry_db.h"
#include "http_server.h"
#include <nlohmann/json.hpp>
#include <iostream>
#include <chrono>
#include <thread>
#include <atomic>

namespace {
using json = nlohmann::json;

std::optional<Sim_state> command_to_target_state(const std::string& command) {
    if (command == "start" || command == "resume") {
        return Sim_state::RUNNING;
    }
    if (command == "stop") {
        return Sim_state::IDLE;
    }
    if (command == "suspend") {
        return Sim_state::SUSPENSION;
    }
    return std::nullopt;
}

std::string build_state_change_request_id() {
    static std::atomic<uint64_t> sequence{0};
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    return "03CPP" + std::to_string(now_ms) + "_" + std::to_string(sequence.fetch_add(1, std::memory_order_relaxed));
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
    if (!load_metadata_from_db()) {
        std::cerr << "[Core] Failed to load metadata from TelemetryDB\n";
        return false;
    }
    
    //starting HTTP server
    http_ = std::make_unique<HTTPServer>(this);
    http_-> start(8080);
    
    //starting the MQTT
    mqtt_ = std::make_unique<MQTTManager>(this, db_.get());
    mqtt_ -> start();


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

bool Core::load_metadata_from_db(){
    if(!db_) {
        return false;
    }

    const auto controllers = db_-> load_controllers();
    const auto machines = db_-> load_machines();

    std::lock_guard<std::mutex> lock(meta_mtx_);

    controllers_by_id_.clear();
    controller_id_by_serial_.clear();
    machines_by_id_.clear();
    machine_id_by_serial_.clear();

    for(const auto& controller : controllers){
        ControllerMeta meta{
            controller.id,
            controller.name,
            controller.serial
        };
        controllers_by_id_[meta.controller_id] = meta;
        controller_id_by_serial_[meta.serial] = meta.controller_id;
    }

    for(const auto& machine : machines){
        MachineMeta meta{
            machine.id,
            machine.name,
            machine.serial,
            machine.controller_id
        };
        machines_by_id_[meta.machine_id] = meta;
        machine_id_by_serial_[meta.serial] = meta.machine_id;
    }

    return !controllers_by_id_.empty() && ! machines_by_id_.empty();

}

std::optional<MachineMeta> Core::resolve_machine_meta(const std::string& machine_ref) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);

    auto by_id = machines_by_id_.find(machine_ref);
    if (by_id != machines_by_id_.end()) {
        return by_id->second;
    }

    const auto serial_it = machine_id_by_serial_.find(machine_ref);
    if (serial_it == machine_id_by_serial_.end()) {
        return std::nullopt;
    }

    by_id = machines_by_id_.find(serial_it->second);
    if (by_id == machines_by_id_.end()) {
        return std::nullopt;
    }

    return by_id->second;
}

std::optional<ControllerMeta> Core::resolve_controller_meta(const std::string& controller_id) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);
    const auto it = controllers_by_id_.find(controller_id);
    if (it == controllers_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

MachineState& Core::get_or_create_machine(
    const MachineMeta& meta
) {
    auto it = machines_.find(meta.serial);
    if(it == machines_.end()){
        auto res = machines_. emplace(
            meta.serial,
            MachineState{}
        );
        MachineState& machine = res.first->second;
        machine.machine_id = meta.machine_id;
        machine.machine_serial = meta.serial;
        machine.machine_name = meta.name;
        machine.controller_id = meta.controller_id;
        if (auto controller = resolve_controller_meta(meta.controller_id); controller.has_value()) {
            machine.controller_serial = controller->serial;
        }
        return machine;
    }

    it->second.machine_id = meta.machine_id;
    it->second.machine_serial = meta.serial;
    it->second.machine_name = meta.name;
    it->second.controller_id = meta.controller_id;
    if (auto controller = resolve_controller_meta(meta.controller_id); controller.has_value()) {
        it->second.controller_serial = controller->serial;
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

    const auto meta = resolve_machine_meta(machine_id);
    if (!meta.has_value()) {
        std::cerr << "[Core] Ignoring telemetry for unknown machine: " << machine_id << "\n";
        return;
    }

    MachineState& m = get_or_create_machine(meta.value());

    bool first_seen = !m.seen;
    Sim_state prev_state = m.reported_state;

    if(first_seen){
        m.seen = true;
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

std::shared_ptr<PendingStateChange> Core::create_pending_state_change(
    const std::string& request_id,
    const std::string& machine_id,
    Sim_state target_state,
    const std::string& reason,
    int operator_id
) {
    auto pending = std::make_shared<PendingStateChange>();
    pending->machine_id = machine_id;
    pending->target_state = target_state;
    pending->reason = reason;
    pending->operator_id = operator_id;

    std::lock_guard<std::mutex> lock(pending_mtx_);
    pending_state_changes_[request_id] = pending;
    return pending;
}

bool Core::issue_command(const std::string& machine_id, const std::string& command, const std::string& reason, int operator_id){
    const auto target_state = command_to_target_state(command);
    if (!target_state.has_value()) {
        std::cerr << "[Core] Unsupported command for state change: " << command << "\n";
        return false;
    }

    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        std::cerr << "[Core] Unknown machine for command dispatch: " << machine_id << "\n";
        return false;
    }

    const auto controller_meta = resolve_controller_meta(machine_meta->controller_id);
    if (!controller_meta.has_value()) {
        std::cerr << "[Core] Unknown controller metadata for machine: " << machine_id << "\n";
        return false;
    }

    Sim_state previous_state = Sim_state::IDLE;
    {
        std::lock_guard<std::mutex> lock(machine_mtx_);
        const auto it = machines_.find(machine_meta->serial);
        if (it != machines_.end()) {
            previous_state = it->second.reported_state;
        }
    }

    if(mqtt_){
        const std::string request_id = build_state_change_request_id();
        auto pending = create_pending_state_change(request_id, machine_id, target_state.value(), reason, operator_id);

        json payload{
            {"request_id", request_id},
            {"state_enum", static_cast<int>(target_state.value())}
        };

        const std::string topic =
            "PPTPL/edge/" + controller_meta->serial + "/" + machine_meta->serial + "/config_request";
        mqtt_->publish(topic, payload.dump(), reason);
        std::cout << "[Core] Issued state change of " << machine_meta->serial
                  << " to command: " << command
                  << " Reason: " << reason
                  << " Operator ID: " << operator_id
                  << " Request ID: " << request_id << "\n";

        std::unique_lock<std::mutex> wait_lock(pending->mutex);
        const bool completed = pending->cv.wait_for(
            wait_lock,
            std::chrono::seconds(5),
            [&]() { return pending->completed; }
        );
        wait_lock.unlock();

        {
            std::lock_guard<std::mutex> lock(pending_mtx_);
            pending_state_changes_.erase(request_id);
        }

        if (!completed) {
            std::cerr << "[Core] Timed out waiting for config response. Request ID: " << request_id << "\n";
            return false;
        }

        if (!pending->accepted) {
            std::cerr << "[Core] State change rejected for " << machine_meta->serial
                      << " Request ID: " << request_id
                      << " Message: " << pending->message << "\n";
            return false;
        }

        const Sim_state confirmed_state = pending->result_state.value_or(target_state.value());

        {
            std::lock_guard<std::mutex> lock(machine_mtx_);
            auto it = machines_.find(machine_meta->serial);
            if (it != machines_.end()) {
                it->second.reported_state = confirmed_state;
            }
        }

        if (db_) {
            if (confirmed_state == Sim_state::SUSPENSION) {
                db_->put_suspension(machine_meta->serial, reason);
            } else if (previous_state == Sim_state::SUSPENSION) {
                db_->pull_suspension(machine_meta->serial);
            }
            if (operator_id >= 0) {
                db_->log_command(machine_meta->serial, command, reason, operator_id);
            }
        }

        return true;
    }
    std::cerr << "[Core] MQTT module not available. Cannot issue command.\n";
    return false;
}

bool Core::suspend_machine(const std::string& machine_id, const std::string& reason, int operator_id){
    return issue_command(machine_id, "suspend", reason, operator_id);
}

void Core::on_state_change_response(const std::string& request_id, bool accepted, std::optional<Sim_state> result_state, const std::string& message) {
    std::shared_ptr<PendingStateChange> pending;
    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        const auto it = pending_state_changes_.find(request_id);
        if (it == pending_state_changes_.end()) {
            std::cout << "[Core] Ignoring unmatched retained state change response. Request ID: "
                      << request_id << "\n";
            return;
        }
        pending = it->second;
    }

    {
        std::lock_guard<std::mutex> wait_lock(pending->mutex);
        pending->completed = true;
        pending->accepted = accepted;
        pending->message = message;
        pending->result_state = result_state.has_value() ? result_state : std::optional<Sim_state>(pending->target_state);
    }
    pending->cv.notify_all();
}

void Core::on_breakdown_reason(const std::string& machine_id, const std::string& reason) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        std::cerr << "[Core] Ignoring breakdown for unknown machine: " << machine_id << "\n";
        return;
    }

    std::optional<int> operator_id;
    {
        std::lock_guard<std::mutex> lock(machine_mtx_);
        const auto it = machines_.find(machine_meta->serial);
        if (it != machines_.end() && it->second.operator_id.has_value()) {
            operator_id = static_cast<int>(it->second.operator_id.value());
        }
    }

    if (!db_) {
        return;
    }

    db_->pull_suspension(machine_meta->serial);

    if (operator_id.has_value()) {
        db_->log_breakdown(machine_meta->serial, reason, operator_id.value());
    }
}
