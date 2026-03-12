#ifndef HTTP_SERVER_H
#define HTTP_SERVER_H

#include <thread>
#include <atomic>
#include <httplib.h>

class Core;

class HTTPServer {
public:
    HTTPServer(Core* core);
    ~HTTPServer();

    bool start(int port);
    void stop();

private:
    Core* core_;                    // non owning
    std::atomic<bool> running_{false};

    std::thread server_thread_;
    httplib::Server svr;

    void register_routes();
};

#endif