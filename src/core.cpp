#include "core.h"

#include "http_server.h"
#include "mqtt_manager.h"
#include "telemetry_db.h"
#include "auth_manager.h"

#include <cstdlib>
#include <chrono>
#include <iostream>
#include <nlohmann/json.hpp>
#include <thread>

namespace {
using json = nlohmann::json;

std::string build_request_id(const char* prefix) {
    static std::atomic<uint64_t> sequence{0};
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return std::string(prefix) + "CPP" + std::to_string(now_ms) + "_" +
           std::to_string(sequence.fetch_add(1, std::memory_order_relaxed));
}

std::string product_operation_key(int product_id, int operation_id) {
    return std::to_string(product_id) + ":" + std::to_string(operation_id);
}
}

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

    // Read Google Client ID from environment variable
    const char* client_id_env = std::getenv("GOOGLE_CLIENT_ID");
    std::string google_client_id = client_id_env ? client_id_env : "";
    if (google_client_id.empty()) {
        std::cerr << "[Core] WARNING: GOOGLE_CLIENT_ID env var not set. "
                     "All auth token audience checks will fail.\n";
    }
    auth_ = std::make_unique<AuthManager>(google_client_id);

    // Bootstrap initial admin if INITIAL_ADMIN_EMAIL is set
    const char* admin_email_env = std::getenv("INITIAL_ADMIN_EMAIL");
    if (admin_email_env && std::strlen(admin_email_env) > 0) {
        db_->bootstrap_admin(admin_email_env);
    }

    http_ = std::make_unique<HTTPServer>(this, db_.get(), auth_.get());
    http_->start(8080);

    mqtt_ = std::make_unique<MQTTManager>(this, db_.get());
    mqtt_->start();
    return true;
}

void Core::run() {
    std::cout << "[Core] Running main loop...\n";
    std::cout << "[Core] Server running. Press Ctrl+C to stop.\n";
    while (true) {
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

bool Core::load_metadata_from_db() {
    if (!db_) {
        return false;
    }

    const auto controllers = db_->load_controllers();
    const auto machines = db_->load_machines();
    const auto operators = db_->load_operators();
    const auto products = db_->load_products();
    const auto operations = db_->load_operations();
    const auto product_operations = db_->load_product_operations();

    std::lock_guard<std::mutex> lock(meta_mtx_);
    controllers_by_id_.clear();
    controller_id_by_serial_.clear();
    machines_by_id_.clear();
    machine_id_by_serial_.clear();
    operators_by_id_.clear();
    products_by_id_.clear();
    operations_by_id_.clear();
    product_operations_by_key_.clear();

    for (const auto& controller : controllers) {
        ControllerMeta meta{controller.id, controller.name, controller.serial};
        controllers_by_id_[meta.controller_id] = meta;
        controller_id_by_serial_[meta.serial] = meta.controller_id;
    }

    for (const auto& machine : machines) {
        std::string controller_serial;
        const auto controller_it = controllers_by_id_.find(machine.controller_id);
        if (controller_it != controllers_by_id_.end()) {
            controller_serial = controller_it->second.serial;
        }
        MachineMeta meta{machine.id, machine.name, machine.serial, machine.controller_id, controller_serial};
        machines_by_id_[meta.machine_id] = meta;
        machine_id_by_serial_[meta.serial] = meta.machine_id;
    }

    for (const auto& op : operators) {
        operators_by_id_[op.id] = OperatorMeta{op.id, op.name, op.serial};
    }

    for (const auto& product : products) {
        products_by_id_[product.id] = ProductMeta{
            product.id, product.name, product.serial, product.customer_name};
    }

    for (const auto& operation : operations) {
        operations_by_id_[operation.id] = OperationMeta{operation.id, operation.name};
    }

    for (const auto& mapping : product_operations) {
        product_operations_by_key_[product_operation_key(mapping.product_id, mapping.operation_id)] =
            ProductOperationMeta{
                mapping.product_id,
                mapping.operation_id,
                mapping.cycle_time_ms,
                mapping.breakdown_time_ms};
    }

    return !controllers_by_id_.empty() && !machines_by_id_.empty();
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

std::optional<OperatorMeta> Core::resolve_operator_meta(int operator_id) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);
    const auto it = operators_by_id_.find(operator_id);
    if (it == operators_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<ProductMeta> Core::resolve_product_meta(int product_id) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);
    const auto it = products_by_id_.find(product_id);
    if (it == products_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<OperationMeta> Core::resolve_operation_meta(int operation_id) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);
    const auto it = operations_by_id_.find(operation_id);
    if (it == operations_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<ProductOperationMeta> Core::resolve_product_operation_meta(int product_id, int operation_id) const {
    std::lock_guard<std::mutex> lock(meta_mtx_);
    const auto it = product_operations_by_key_.find(product_operation_key(product_id, operation_id));
    if (it == product_operations_by_key_.end()) {
        return std::nullopt;
    }
    return it->second;
}

MachineState& Core::get_or_create_machine(const MachineMeta& meta) {
    auto it = machines_.find(meta.serial);
    if (it == machines_.end()) {
        auto inserted = machines_.emplace(meta.serial, MachineState{});
        it = inserted.first;
    }

    it->second.machine_id = meta.machine_id;
    it->second.machine_serial = meta.serial;
    it->second.machine_name = meta.name;
    it->second.controller_id = meta.controller_id;
    it->second.controller_serial = meta.controller_serial;
    return it->second;
}

MachineState Core::get_effective_machine_state(const std::string& machine_ref) const {
    MachineState out;
    if (get_machine_state(machine_ref, out)) {
        return out;
    }
    return out;
}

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
    const auto meta = resolve_machine_meta(machine_id);
    if (!meta.has_value()) {
        std::cerr << "[Core] Ignoring telemetry for unknown machine: " << machine_id << "\n";
        return;
    }

    std::lock_guard<std::mutex> lock(machine_mtx_);
    MachineState& machine = get_or_create_machine(meta.value());
    const bool first_seen = !machine.seen;
    const Sim_state prev_state = machine.reported_state;

    machine.seen = true;
    machine.producing = production_count > machine.production_count;
    machine.last_seen_ts_ms = timestamp_ms;
    machine.last_cycle_time_ms = cycle_time_ms;
    machine.production_count = production_count;
    machine.product_id = product_id;
    machine.operation_id = operation_id;
    machine.operator_id = operator_id;
    machine.reported_state = state;

    if (!first_seen && prev_state != state) {
        std::cout << "[Core] State transition " << machine.machine_serial << " : "
                  << static_cast<int>(prev_state) << " -> " << static_cast<int>(state) << "\n";
    }
}

bool Core::get_machine_state(const std::string& machine_id, MachineState& out) const {
    const auto meta = resolve_machine_meta(machine_id);
    if (!meta.has_value()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(machine_mtx_);
    const auto it = machines_.find(meta->serial);
    if (it != machines_.end()) {
        out = it->second;
        return true;
    }

    out = MachineState{};
    out.machine_id = meta->machine_id;
    out.machine_serial = meta->serial;
    out.machine_name = meta->name;
    out.controller_id = meta->controller_id;
    out.controller_serial = meta->controller_serial;

    out.reported_state = Sim_state::SUSPENSION;
    out.seen = false;
    out.producing = false;
    out.production_count = 0;
    out.last_cycle_time_ms = 0;
    out.last_seen_ts_ms = 0;
    return true;
}

bool Core::has_machine(const std::string& machine_ref) const {
    return resolve_machine_meta(machine_ref).has_value();
}

std::vector<MachineState> Core::get_all_machines() const {
    std::vector<MachineState> all;

    std::vector<MachineMeta> machine_meta_rows;
    {
        std::lock_guard<std::mutex> meta_lock(meta_mtx_);
        machine_meta_rows.reserve(machines_by_id_.size());
        for (const auto& kv : machines_by_id_) {
            machine_meta_rows.push_back(kv.second);
        }
    }

    all.reserve(machine_meta_rows.size());
    for (const auto& meta : machine_meta_rows) {
        MachineState state;
        if (get_machine_state(meta.machine_id, state)) {
            all.push_back(std::move(state));
        }
    }

    return all;
}

std::vector<RecentMqttMessage> Core::get_recent_mqtt_messages() const {
    if (!mqtt_) {
        return {};
    }
    return mqtt_->get_recent_messages();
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

bool Core::send_state_change_request(const MachineMeta& machine_meta, Sim_state target_state, const std::string& reason, int operator_id) {
    if (!mqtt_) {
        std::cerr << "[Core] MQTT module not available. Cannot issue state change.\n";
        return false;
    }

    const auto controller_meta = resolve_controller_meta(machine_meta.controller_id);
    if (!controller_meta.has_value()) {
        std::cerr << "[Core] Unknown controller metadata for machine: " << machine_meta.machine_id << "\n";
        return false;
    }

    const std::string request_id = build_request_id("03");
    auto pending = create_pending_state_change(request_id, machine_meta.serial, target_state, reason, operator_id);

    const json payload{
        {"request_id", request_id},
        {"state_enum", static_cast<int>(target_state)}
    };

    const std::string topic =
        "PPTPL/edge/" + controller_meta->serial + "/" + machine_meta.serial + "/config_request";
    mqtt_->publish(topic, payload.dump(), reason);

    std::unique_lock<std::mutex> wait_lock(pending->mutex);
    const bool completed = pending->cv.wait_for(
        wait_lock,
        std::chrono::seconds(5),
        [&]() { return pending->completed; });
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
        std::cerr << "[Core] State change rejected for " << machine_meta.serial
                  << " Request ID: " << request_id
                  << " Message: " << pending->message << "\n";
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(machine_mtx_);
        MachineState& machine = get_or_create_machine(machine_meta);
        machine.reported_state = pending->result_state.value_or(target_state);
    }

    return true;
}

bool Core::send_operator_change_request(const MachineMeta& machine_meta, int operator_id) {
    if (!mqtt_) {
        std::cerr << "[Core] MQTT module not available. Cannot issue operator change.\n";
        return false;
    }

    const auto controller_meta = resolve_controller_meta(machine_meta.controller_id);
    const auto operator_meta = resolve_operator_meta(operator_id);
    if (!controller_meta.has_value() || !operator_meta.has_value()) {
        return false;
    }

    const std::string request_id = build_request_id("02");
    auto pending = create_pending_state_change(request_id, machine_meta.serial, get_effective_machine_state(machine_meta.serial).reported_state, "operator_change", operator_id);

    const json payload{
        {"request_id", request_id},
        {"operator_id", operator_meta->operator_id},
        {"operator_name", operator_meta->name}
    };

    const std::string topic =
        "PPTPL/edge/" + controller_meta->serial + "/" + machine_meta.serial + "/config_request";
    mqtt_->publish(topic, payload.dump(), "operator_change");

    std::unique_lock<std::mutex> wait_lock(pending->mutex);
    const bool completed = pending->cv.wait_for(
        wait_lock,
        std::chrono::seconds(5),
        [&]() { return pending->completed; });
    wait_lock.unlock();

    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        pending_state_changes_.erase(request_id);
    }

    if (!completed || !pending->accepted) {
        return false;
    }

    std::lock_guard<std::mutex> lock(machine_mtx_);
    MachineState& machine = get_or_create_machine(machine_meta);
    machine.operator_id = static_cast<uint32_t>(operator_id);
    return true;
}

bool Core::send_product_change_request(const MachineMeta& machine_meta, int product_id, int operation_id) {
    if (!mqtt_) {
        std::cerr << "[Core] MQTT module not available. Cannot issue product change.\n";
        return false;
    }

    const auto controller_meta = resolve_controller_meta(machine_meta.controller_id);
    const auto product_meta = resolve_product_meta(product_id);
    const auto operation_meta = resolve_operation_meta(operation_id);
    const auto mapping_meta = resolve_product_operation_meta(product_id, operation_id);
    if (!controller_meta.has_value() || !product_meta.has_value() ||
        !operation_meta.has_value() || !mapping_meta.has_value()) {
        return false;
    }

    const std::string request_id = build_request_id("01");
    auto pending = create_pending_state_change(request_id, machine_meta.serial, get_effective_machine_state(machine_meta.serial).reported_state, "product_change", -1);

    const json payload{
        {"request_id", request_id},
        {"product_id", product_meta->product_id},
        {"product_name", product_meta->name},
        {"product_serial", product_meta->serial},
        {"product_cycle_time_ms", mapping_meta->cycle_time_ms},
        {"product_breakdown_time_ms", mapping_meta->breakdown_time_ms},
        {"product_customer_name", product_meta->customer_name},
        {"operation_id", operation_meta->operation_id},
        {"operation_name", operation_meta->name}
    };

    const std::string topic =
        "PPTPL/edge/" + controller_meta->serial + "/" + machine_meta.serial + "/config_request";
    mqtt_->publish(topic, payload.dump(), "product_change");

    std::unique_lock<std::mutex> wait_lock(pending->mutex);
    const bool completed = pending->cv.wait_for(
        wait_lock,
        std::chrono::seconds(5),
        [&]() { return pending->completed; });
    wait_lock.unlock();

    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        pending_state_changes_.erase(request_id);
    }

    if (!completed || !pending->accepted) {
        return false;
    }

    std::lock_guard<std::mutex> lock(machine_mtx_);
    MachineState& machine = get_or_create_machine(machine_meta);
    machine.product_id = static_cast<uint32_t>(product_id);
    machine.operation_id = static_cast<uint32_t>(operation_id);
    return true;
}

bool Core::change_product(const std::string& machine_id, int product_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state == Sim_state::BREAKDOWN || !machine.operation_id.has_value()) {
        return false;
    }

    return send_product_change_request(machine_meta.value(), product_id, static_cast<int>(machine.operation_id.value()));
}

bool Core::change_product_operation(const std::string& machine_id, int product_id, int operation_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state == Sim_state::BREAKDOWN) {
        return false;
    }

    return send_product_change_request(machine_meta.value(), product_id, operation_id);
}

bool Core::change_operator(const std::string& machine_id, int operator_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state == Sim_state::BREAKDOWN || machine.reported_state == Sim_state::SUSPENSION) {
        return false;
    }

    return send_operator_change_request(machine_meta.value(), operator_id);
}

bool Core::change_operation(const std::string& machine_id, int operation_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state == Sim_state::BREAKDOWN || !machine.product_id.has_value()) {
        return false;
    }

    return send_product_change_request(machine_meta.value(), static_cast<int>(machine.product_id.value()), operation_id);
}

bool Core::change_status(const std::string& machine_id, Sim_state target_state, const std::string& reason, int operator_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (target_state == Sim_state::RUNNING && machine.reported_state != Sim_state::IDLE) {
        return false;
    }
    if (target_state == Sim_state::IDLE && machine.reported_state != Sim_state::RUNNING) {
        return false;
    }

    const Sim_state previous_state = machine.reported_state;
    if (!send_state_change_request(machine_meta.value(), target_state, reason, operator_id)) {
        return false;
    }

        if (db_) {
            if (target_state == Sim_state::SUSPENSION) {
                db_->put_suspension(machine_meta->machine_id, reason);
            } else if (previous_state == Sim_state::SUSPENSION) {
                db_->pull_suspension(machine_meta->machine_id);
            }
            if (operator_id >= 0) {
                db_->log_command(machine_meta->machine_id, target_state == Sim_state::RUNNING ? "start" : "stop", reason, operator_id);
            }
        }
    return true;
}

bool Core::suspend_machine(const std::string& machine_id, const std::string& reason, int operator_id) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state != Sim_state::RUNNING) {
        return false;
    }

    if (!send_state_change_request(machine_meta.value(), Sim_state::SUSPENSION, reason, operator_id)) {
        return false;
    }

    if (db_) {
        db_->put_suspension(machine_meta->machine_id, reason);
        if (operator_id >= 0) {
            db_->log_command(machine_meta->machine_id, "suspend", reason, operator_id);
        }
    }
    return true;
}

bool Core::pull_suspension(const std::string& machine_id, int product_id, int operation_id, int operator_id, const std::string& reason) {
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state != Sim_state::SUSPENSION) {
        return false;
    }

    if (!send_product_change_request(machine_meta.value(), product_id, operation_id)) {
        return false;
    }
    if (!send_operator_change_request(machine_meta.value(), operator_id)) {
        return false;
    }
    if (!send_state_change_request(machine_meta.value(), Sim_state::RUNNING, reason, operator_id)) {
        return false;
    }

    if (db_) {
        db_->pull_suspension(machine_meta->machine_id);
        db_->log_command(machine_meta->machine_id, "pull_suspension", reason, operator_id);
    }
    return true;
}

bool Core::pull_breakdown(const std::string& machine_id, int operator_id, const std::string& reason){
    const auto machine_meta = resolve_machine_meta(machine_id);
    if (!machine_meta.has_value()) {
        return false;
    }

    const MachineState machine = get_effective_machine_state(machine_id);
    if (machine.reported_state != Sim_state::BREAKDOWN) {
        return false;
    }

    if (!send_state_change_request(machine_meta.value(), Sim_state::RUNNING, reason, operator_id)) {
        return false;
    }

    if (db_) {
        if (!db_->pull_breakdown(machine_meta->machine_id)) {
            return false;
        }
        db_->log_command(machine_meta->machine_id, "pull_breakdown", reason, operator_id);
    }
    return true;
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
        pending->result_state = result_state.has_value()
            ? result_state
            : std::optional<Sim_state>(pending->target_state);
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

    db_->pull_suspension(machine_meta->machine_id);
    if (operator_id.has_value()) {
        db_->log_breakdown(machine_meta->machine_id, reason, operator_id.value());
    }
}
