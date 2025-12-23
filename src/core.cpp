#include "core.h"
#include "mqtt_manager.h"
#include "telemetry_db.h"
#include "http_server.h"
#include <iostream>
#include <chrono>
#include <thread>

Core::Core() {
    std::cout << "[Core] Created\n";
}

Core::~Core() {
    std::cout << "[Core] Destroyed\n";
}

bool Core::init() {
    db_ = std::make_unique<TelemetryDB>("telemetry.db", true);          // The second parameter indicates that there will be preloaded metadata, The server is in Dev mode.
    mqtt_ = std::make_unique<MQTTManager>(db_.get());

    //starting the MQTT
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
    mqtt_.reset();
    db_.reset();
    http_.reset();
    std::cout << "[Core] Clean shutdown.\n";
}
