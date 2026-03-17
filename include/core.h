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

// State Enum
enum class Sim_state : uint8_t {
    RUNNING   = 0,
    IDLE      = 1,
    BREAKDOWN = 2, 
    SUSPENSION   = 3
};

//Machine runtime state
struct MachineState{

    // Identity
    std::string machine_id;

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
    explicit MachineState(const std::string& id)
        : machine_id(id){}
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
    std::vector<MachineState> get_all_machines() const;

    bool issue_command(const std::string& machine_id, const std::string& command, const std::string& reason, int operator_id);
    bool suspend_machine(const std::string& machine_id, const std::string& reason, std::optional<uint64_t> start_hhmm, std::optional<uint64_t> end_hhmm);
    
    void on_state_change_response(const std::string& request_id, bool accepted, std::optional<Sim_state> result_state, const std::string& message);
    void on_breakdown_reason(const std::string& machine_id, const std::string& reason);


private:

    // Machine registry
    MachineState& get_or_create_machine(
        const std::string& machine_id
    );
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
    std::unique_ptr<HTTPServer> http_;

    //Domain memory
    mutable std::mutex machine_mtx_;
    std::unordered_map<std::string, MachineState> machines_;

    mutable std::mutex pending_mtx_;
    std::unordered_map<std::string, std::shared_ptr<PendingStateChange>> pending_state_changes_;
};
