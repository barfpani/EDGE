#pragma once

#include "telemetry_db.h"
#include <iostream>
#include <string>
#include <thread>
#include <atomic>
#include <mqtt/async_client.h>

//Event sink interface for MQTT callbacks

class IMachineEventSink(){
    public:
        virtual ~IMachineEventSink() = default;

        virtual void on_machine_status(
            const std::string machine_id,
            uint64_t production_count,
            uint32_t cycle_time_ms, 
            uint64_t timestamp_ms
        ) = 0;
};

class MQTTManager {
public:
     MQTTManager(TelemetryDB* db, IMachineEventSink* sink, 
        const std::string& address = "tcp://localhost:1883", 
        const std::string& client_id = "EDGE_SERVER"
    );

    ~MQTTManager();

    //Lifecycle

    void start();                       // non-blocking start (connects to broker)
    void stop();                        // stop & disconnect

    //convenience
    bool connect();                     // blocking connect attempt
    void disconnect();                  // blocking disconnect

    //runtime API
    void subscribe(const std::string& topic);
    void publish(const std::string& topic, const std::string& payload, std::string& reason);

    // wiring to DB
    void set_db(TelemetryDB* db) { db_ = db; }


private:

    //internal helpers
    bool connect_loop();                //reconnect loop will run in background thread
    void setup_callbacks();
    void setup_subscriptions();

    // simulator helpers
    void handle_status_message(const std::string topic, const std::string payload);
    static bool extract_machine_id(const std::string topic, std::string& out_machine_id);

    //members
    TelemetryDB* db_ = nullptr;         //not owned
    IMachineEventSink* event_sink_ = nullptr;       //not owned 

    std::string address_;
    std::string client_id_;

    mqtt::async_client client_;
    mqtt::connect_options conn_opts_;

    std::atomic<bool> connected_;
    std::atomic<bool> running_;
    std::unique_ptr<std::thread> worker_thread_;

    //callback object (non-static)
    class Callback;
    std::unique_ptr<Callback> callback_;
};
