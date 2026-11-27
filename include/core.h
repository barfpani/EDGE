#pragma once

#include <memory>
#include <string>
#include <unordered_map>
#include <mutex>
#include <condition_variable>
#include <cstdint>
#include <optional>
#include <vector>


//Forward declarations

class MQTTManager;
class TelemetryDB;
class HTTPServer;
class AuthManager;

// State Enum
enum class Sim_state : uint8_t {
    RUNNING   = 0,
    IDLE      = 1,
    BREAKDOWN = 2, 
    SUSPENSION   = 3
};

struct ControllerMeta {
    std::string controller_id;
    std::string name;
    std::string serial;
};

struct MachineMeta {
    std::string machine_id;
    std::string name;
    std::string serial;
    std::string controller_id;
    std::string controller_serial;
};

struct OperatorMeta {
    int operator_id = 0;
    std::string name;
    std::string serial;
};

struct ProductMeta {
    int product_id = 0;
    std::string name;
    std::string serial;
    std::string customer_name;
};

struct OperationMeta {
    int operation_id = 0;
    std::string name;
};

struct ProductOperationMeta {
    int product_id = 0;
    int operation_id = 0;
    int cycle_time_ms = 0;
    int breakdown_time_ms = 0;
};

struct RecentMqttMessage {
    uint64_t received_ts_ms = 0;
    std::string topic;
    std::string machine_serial;
    std::string kind;
    std::string payload;
};

//Machine runtime state
struct MachineState{

    // Identity
    std::string machine_id;
    std::string machine_serial;
    std::string machine_name;
    std::string controller_id;
    std::string controller_serial;

    // Telemetry (Last-known, partial updates allowed here)
    uint64_t production_count = 0;
    uint64_t last_seen_ts_ms = 0;

    // Time awareness
    uint32_t last_cycle_time_ms = 0;

    //What the simulator CLAIMS the machine is doing (This is temporary, and will be changed before the trials)
    Sim_state reported_state = Sim_state::IDLE;

    // Contextual IDs may legitimately be absent in some states, such as suspension.
    std::optional<uint32_t> product_id;
    std::optional<uint32_t> operation_id;
    std::optional<uint32_t> operator_id;

    // Derived
    bool seen = false;           // ever seen on the wire.
    bool producing = false;      // Derived from payload overtime. (Not a raw payload field).

    // Construction
    MachineState() = default;
    explicit MachineState(const std::string& machine_ref)
        : machine_id(machine_ref),
          machine_serial(machine_ref) {}
};

struct PendingStateChange {
    std::string machine_id;
    Sim_state target_state = Sim_state::IDLE;
    std::string reason;
    int operator_id = -1;
    bool completed = false;
    bool accepted = false;
    std::string message;
    std::optional<Sim_state> result_state;
    std::mutex mutex; 
    std::condition_variable cv;
};

// Core Orchestrator

class Core {
public:
    Core();
    ~Core();

    bool init();
    void run();
    void shutdown();

    //Entry point for "MQTTManager"
    void on_machine_status(
        const std::string& machine_id,
        uint64_t production_count,
        uint32_t cycle_time_ms,
        uint64_t timestamp_ms,
        std::optional<uint32_t> product_id,
        std::optional<uint32_t> operation_id,
        std::optional<uint32_t> operator_id,
        Sim_state state
    );

    bool get_machine_state(const std::string& machine_id, MachineState& out) const;
    bool has_machine(const std::string& machine_ref) const;
    std::vector<MachineState> get_all_machines() const;
    std::vector<RecentMqttMessage> get_recent_mqtt_messages() const;

    bool change_product(const std::string& machine_id, int product_id);
    bool change_operator(const std::string& machine_id, int operator_id);
    bool change_operation(const std::string& machine_id, int operation_id);
    bool change_status(const std::string& machine_id, Sim_state target_state, const std::string& reason, int operator_id);
    bool change_product_operation(const std::string& machine_id, int product_id, int operation_id);
    bool suspend_machine(const std::string& machine_id, const std::string& reason, int operator_id);
    bool pull_suspension(const std::string& machine_id, int product_id, int operation_id, int operator_id, const std::string& reason);
    bool pull_breakdown(const std::string& machine_id, int operator_id, const std::string& reason);
    
    void on_state_change_response(const std::string& request_id, bool accepted, std::optional<Sim_state> result_state, const std::string& message);
    void on_breakdown_reason(const std::string& machine_id, const std::string& reason);


private:

    bool load_metadata_from_db();
    std::optional<MachineMeta> resolve_machine_meta(const std::string& machine_ref) const;
    std::optional<ControllerMeta> resolve_controller_meta(const std::string& controller_id) const;
    std::optional<OperatorMeta> resolve_operator_meta(int operator_id) const;
    std::optional<ProductMeta> resolve_product_meta(int product_id) const;
    std::optional<OperationMeta> resolve_operation_meta(int operation_id) const;
    std::optional<ProductOperationMeta> resolve_product_operation_meta(int product_id, int operation_id) const;
    MachineState get_effective_machine_state(const std::string& machine_ref) const;
    bool send_state_change_request(const MachineMeta& machine_meta, Sim_state target_state, const std::string& reason, int operator_id);
    bool send_operator_change_request(const MachineMeta& machine_meta, int operator_id);
    bool send_product_change_request(const MachineMeta& machine_meta, int product_id, int operation_id);

    // Machine registry
    MachineState& get_or_create_machine(const MachineMeta& meta);
    std::shared_ptr<PendingStateChange> create_pending_state_change(
        const std::string& request_id,
        const std::string& machine_id,
        Sim_state target_state,
        const std::string& reason,
        int operator_id
    );

    // Owned modules
    std::unique_ptr<MQTTManager> mqtt_;
    std::unique_ptr<TelemetryDB> db_;
    std::unique_ptr<HTTPServer>  http_;
    std::unique_ptr<AuthManager> auth_;

    //Domain memory
    mutable std::mutex machine_mtx_;
    std::unordered_map<std::string, MachineState> machines_;

    mutable std::mutex meta_mtx_;
    std::unordered_map<std::string, ControllerMeta> controllers_by_id_;
    std::unordered_map<std::string, std::string> controller_id_by_serial_;
    std::unordered_map<std::string, MachineMeta> machines_by_id_;
    std::unordered_map<std::string, std::string> machine_id_by_serial_;
    std::unordered_map<int, OperatorMeta> operators_by_id_;
    std::unordered_map<int, ProductMeta> products_by_id_;
    std::unordered_map<int, OperationMeta> operations_by_id_;
    std::unordered_map<std::string, ProductOperationMeta> product_operations_by_key_;

    mutable std::mutex pending_mtx_;
    std::unordered_map<std::string, std::shared_ptr<PendingStateChange>> pending_state_changes_;
};
