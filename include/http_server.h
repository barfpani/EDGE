#ifndef HTTP_SERVER_H
#define HTTP_SERVER_H

#include <thread>
#include <atomic>
#include <httplib.h>
#include <functional>
#include "auth_manager.h"

class Core;
class TelemetryDB;

class HTTPServer {
public:
    HTTPServer(Core* core, TelemetryDB* db, AuthManager* auth);
    ~HTTPServer();

    bool start(int port);
    void stop();

private:
    Core*        core_;         // non-owning
    TelemetryDB* db_;           // non-owning – for user/role lookup
    AuthManager* auth_;         // non-owning – for token verification

    std::atomic<bool> running_{false};
    std::thread server_thread_;
    httplib::Server svr;

    void register_routes();

    // Returns true if the request carries a valid token with at least
    // `required` role.  On failure writes a 401/403 JSON error to `res`.
    bool require_role(const httplib::Request& req,
                      httplib::Response&      res,
                      Role                   required,
                      AuthUser*              out_user = nullptr);
};

#endif
