#pragma once

#include <core.h>
#include "telemetry_db.h"

#include <mqtt/async_client.h>

#include <string>
#include <thread>
#include <atomic>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <optional>


//Event sink interface for MQTT callbacks

class IMachineEventSink{
    public:

        virtual void on_machine_status(
            const std::string machine_id,
            uint64_t production_count,
            uint32_t cycle_time_ms, 
            uint64_t timestamp_ms,
            std::optional<uint32_t> product_id,
            std::optional<uint32_t> operation_id,
            std::optional<uint32_t> operator_id,
            Sim_state state
        ) = 0;

        virtual ~IMachineEventSink() = default;
};

class MQTTManager {
public:
     MQTTManager(Core* core, TelemetryDB* db, IMachineEventSink* sink = nullptr, const std::string& address = "tcp://localhost:1883", const std::string& client_id = "EDGE_SERVER");

    ~MQTTManager();

    //Lifecycle

    void start();                       // non-blocking start (connects to broker)
    void stop();                        // stop & disconnect

    //convenience
    bool connect();                     // blocking connect attempt
    void disconnect();                  // blocking disconnect

    //runtime API
    void subscribe(const std::string& topic);
    void publish(const std::string& topic, const std::string& payload, const std::string& reason);
    std::vector<RecentMqttMessage> get_recent_messages() const;

    // wiring to DB
    void set_db(TelemetryDB* db) { db_ = db; }


private:

    // Raw mqtt message (Transport only)

    struct RawMqttMessage {
        std::string payload;
        std::string topic;
    };

    // Worker loop (Does all the processing)

    void process_loop();

    //MQTT internal helpers

    bool connect_loop();                //reconnect loop will run in background thread
    void setup_callbacks();
    void setup_subscriptions();
    void push_recent_message(const RawMqttMessage& msg, const std::string& machine_id, const std::string& kind);

    // simulator helpers

    static bool extract_machine_id(const std::string& topic, std::string& out_machine_id);

    //Core wiring (non-owning)

    Core* core_ = nullptr;                          // not owned, used for authoritative state updates and event sinking
    TelemetryDB* db_ = nullptr;                     // not owned, used for optional direct DB updates (legacy, non-authoritative, will be removed in future)
    IMachineEventSink* event_sink_ = nullptr;       // not owned, optional generic event sink for MQTT events (e.g. for testing or future extensions)
    
    //MQTT clients

    std::string address_;
    std::string client_id_;

    mqtt::async_client client_;
    mqtt::connect_options conn_opts_;

    std::atomic<bool> connected_;
    std::atomic<bool> running_;

    // Worker/reconnect thread + queue

    std::unique_ptr<std::thread> worker_thread_;            // process_loop thread
    std::unique_ptr<std::thread> reconnect_thread_;         // reconnect_loop thread

    std::mutex queue_mtx_;
    std::condition_variable queue_cv_;
    std::deque<RawMqttMessage> queue_;

    mutable std::mutex recent_messages_mtx_;
    std::deque<RecentMqttMessage> recent_messages_;
    static constexpr std::size_t kMaxRecentMessages = 100;

    //callback object (non-static)
    class Callback;
    std::unique_ptr<Callback> callback_;
};
