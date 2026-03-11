#ifndef HTTP_SERVER_H
#define HTTP_SERVER_H

#include <thread>
#include <atomic>
#include <httplib.h>
#include "telemetry_db.h"
#include "mqtt_manager.h"

class HTTPServer {
public:
    HTTPServer(TelemetryDB* db, MQTTManager* mqtt);
    ~HTTPServer();

    bool start(int port);
    void stop();

private:
    Core* core_;                    // non owning
    std::atomic<bool> running_;
    std::thread server_thread_;
    httplib::Server svr;
};

#endif