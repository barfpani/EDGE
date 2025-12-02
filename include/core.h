#pragma once
#include <memory>
#include <string>

class MQTTManager;
class TelemetryDB;
class HTTPServer;

class Core {
public:
    Core();
    ~Core();

    bool init();
    void run();
    void shutdown();

private:
    std::unique_ptr<MQTTManager> mqtt_;
    std::unique_ptr<TelemetryDB> db_;
    std::unique_ptr<HTTPServer> http_;
};
