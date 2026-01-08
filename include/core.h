#pragma once

#include <memory>
#include <string>
#include <unordered_map>
#include <mutex>
#include <cstdint>


//Forward declarations

class MQTTManager;
class TelemetryDB;
class HTTPServer;


//Machine runtime state
struct MachineState{
    
    std::string machine_id;

    uint64_t production_count = 0;
    uint64_t last_seen_ts_ms = 0;
    uint32_t last_cycle_time_ms = 0;

    bool running = false;
};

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
        uint64_t timestamp_ms
    );

    bool get_machine_state(const std::string& machine_id, MachineState& out ) const; 

private:

    // Machine registry
    MachineState& get_or_create_machine(
        const std::string& mahcine_id
    );

    // Owned modules
    std::unique_ptr<MQTTManager> mqtt_;
    std::unique_ptr<TelemetryDB> db_;
    std::unique_ptr<HTTPServer> http_;

    //Domain memory
    mutable std::mutex machine_mtx_;
    std::unordered_map<std::string, MachineState> machines_;
};
