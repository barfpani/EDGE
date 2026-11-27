#include "http_server.h"

#include "core.h"
#include "telemetry_db.h"
#include "auth_manager.h"

#include <iostream>
#include <nlohmann/json.hpp>
#include <optional>

using json = nlohmann::json;

// ─── anonymous helpers ───────────────────────────────────────────────────────
namespace {

void set_json(httplib::Response& res, const json& body, int status = 200) {
    res.status = status;
    res.set_content(body.dump(), "application/json");
}

void set_json_error(httplib::Response& res, int status, const std::string& message) {
    set_json(res, json{{"error", message}}, status);
}

json machine_summary_json(const MachineState& machine) {
    return json{
        {"serial", machine.machine_serial},
        {"status", static_cast<int>(machine.reported_state)}
    };
}

json machine_detail_json(const MachineState& machine) {
    return json{
        {"machine_id",        machine.machine_id},
        {"machine_serial",    machine.machine_serial},
        {"machine_name",      machine.machine_name},
        {"controller_id",     machine.controller_id},
        {"controller_serial", machine.controller_serial},
        {"production_count",  machine.production_count},
        {"cycle_time_ms",     machine.last_cycle_time_ms},
        {"last_seen_ts_ms",   machine.last_seen_ts_ms},
        {"status",            static_cast<int>(machine.reported_state)},
        {"seen",              machine.seen},
        {"producing",         machine.producing},
        {"product_id",        machine.product_id},
        {"operation_id",      machine.operation_id},
        {"operator_id",       machine.operator_id}
    };
}

json mqtt_message_json(const RecentMqttMessage& message) {
    return json{
        {"received_ts_ms", message.received_ts_ms},
        {"topic",          message.topic},
        {"machine_serial", message.machine_serial},
        {"kind",           message.kind},
        {"payload",        message.payload}
    };
}

json user_json(const UserRecord& u) {
    return json{
        {"google_subject", u.google_subject},
        {"email",          u.email},
        {"role",           u.role},
        {"active",         u.active},
        {"created_ts_ms",  u.created_ts_ms},
        {"updated_ts_ms",  u.updated_ts_ms}
    };
}

} // anonymous namespace

// ─── Constructor / destructor ────────────────────────────────────────────────

HTTPServer::HTTPServer(Core* core, TelemetryDB* db, AuthManager* auth)
    : core_(core), db_(db), auth_(auth), running_(false) {}

HTTPServer::~HTTPServer() {
    stop();
}

// ─── RBAC gate ───────────────────────────────────────────────────────────────

bool HTTPServer::require_role(const httplib::Request& req,
                               httplib::Response&      res,
                               Role                   required,
                               AuthUser*              out_user) {
    // 1. Extract Bearer token
    std::string auth_header = req.get_header_value("Authorization");
    if (auth_header.rfind("Bearer ", 0) != 0) {
        set_json_error(res, 401, "Missing or malformed Authorization header");
        return false;
    }
    std::string token = auth_header.substr(7);  // strip "Bearer "

    // 2. Verify JWT signature + claims
    AuthUser user;
    std::string err;
    if (!auth_->verify_id_token(token, user, err)) {
        std::cerr << "[Auth] Token verification failed: " << err << "\n";
        set_json_error(res, 401, "Invalid token: " + err);
        return false;
    }

    // 3. Register or look up user in DB
    // Unknown users are registered with role='pending' and active=false (NO viewer access).
    UserRecord record = db_->register_or_update_user(user.google_subject, user.email);

    if (!record.active) {
        set_json_error(res, 403, "Account pending approval or deactivated. Contact an administrator.");
        return false;
    }

    auto role_opt = role_from_str(record.role);
    if (!role_opt.has_value()) {
        set_json_error(res, 403, "Account has no valid role assigned. Contact an administrator.");
        return false;
    }
    user.role = role_opt.value();

    // 4. Check permission level
    if (!role_at_least(user.role, required)) {
        std::cerr << "[Auth] " << user.email << " role=" << record.role
                  << " denied (needs >= " << role_to_str(required) << ")\n";
        set_json_error(res, 403,
            std::string("Insufficient permissions. Required: ") + role_to_str(required));
        return false;
    }

    if (out_user) *out_user = user;
    return true;
}

// ─── Routes ──────────────────────────────────────────────────────────────────

void HTTPServer::register_routes() {
    svr.set_default_headers({
        {"Access-Control-Allow-Origin",  "*"},
        {"Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"},
        {"Access-Control-Allow-Headers", "Content-Type, Authorization"}
    });

    svr.Options(R"(.*)", [](const httplib::Request&, httplib::Response& res) {
        res.status = 204;
    });

    // ── viewer routes ────────────────────────────────────────────────────────

    svr.Get("/ping", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::viewer)) return;
        set_json(res, json{{"status", "ok"}});
    });

    svr.Get("/machines", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::viewer)) return;
        json out = json::array();
        for (const auto& machine : core_->get_all_machines()) {
            out.push_back(machine_summary_json(machine));
        }
        set_json(res, out);
    });

    svr.Get(R"(/machines/([\w-]+))", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::viewer)) return;
        MachineState machine;
        if (!core_->get_machine_state(req.matches[1], machine)) {
            set_json_error(res, 404, "Machine not found");
            return;
        }
        set_json(res, machine_detail_json(machine));
    });

    svr.Get("/mqtt/messages", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::viewer)) return;
        json out = json::array();
        for (const auto& message : core_->get_recent_mqtt_messages()) {
            out.push_back(mqtt_message_json(message));
        }
        set_json(res, out);
    });

    // GET /me – any authenticated user
    svr.Get("/me", [this](const httplib::Request& req, httplib::Response& res) {
        AuthUser user;
        if (!require_role(req, res, Role::viewer, &user)) return;
        auto record = db_->get_user(user.google_subject);
        if (!record) {
            set_json_error(res, 404, "User not found");
            return;
        }
        set_json(res, user_json(*record));
    });

    // ── operator routes ──────────────────────────────────────────────────────

    svr.Put(R"(/machines/([\w-]+)/product)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::op)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("new_product_id") || !body["new_product_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid new_product_id");
                return;
            }
            const int new_product_id = body["new_product_id"].get<int>();
            if (!core_->change_product(machine_ref, new_product_id)) {
                set_json_error(res, 409, "Product change denied");
                return;
            }
            set_json(res, json{
                {"message",        "Product change confirmed"},
                {"machine_id",     machine_ref},
                {"new_product_id", new_product_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Put(R"(/machines/([\w-]+)/operation)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::op)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("new_operation_id") || !body["new_operation_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid new_operation_id");
                return;
            }
            const int new_operation_id = body["new_operation_id"].get<int>();
            if (!core_->change_operation(machine_ref, new_operation_id)) {
                set_json_error(res, 409, "Operation change denied");
                return;
            }
            set_json(res, json{
                {"message",          "Operation change confirmed"},
                {"machine_id",       machine_ref},
                {"new_operation_id", new_operation_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Put(R"(/machines/([\w-]+)/operator)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::op)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("new_operator_id") || !body["new_operator_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid new_operator_id");
                return;
            }
            if (!core_->change_operator(machine_ref, body["new_operator_id"].get<int>())) {
                set_json_error(res, 409, "Operator change denied");
                return;
            }
            set_json(res, json{
                {"message",          "Operator change confirmed"},
                {"machine_id",       machine_ref},
                {"new_operator_id",  body["new_operator_id"].get<int>()}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Post(R"(/machines/([\w-]+)/suspend)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::op)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = req.body.empty() ? json::object() : json::parse(req.body);
            const std::string reason = body.value("reason", std::string("operator"));
            const int operator_id = body.value("operator_id", -1);
            if (!core_->suspend_machine(machine_ref, reason, operator_id)) {
                set_json_error(res, 409, "Suspension denied");
                return;
            }
            set_json(res, json{
                {"message",     "Machine suspended"},
                {"machine_id",  machine_ref},
                {"reason",      reason},
                {"operator_id", operator_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Post(R"(/machines/([\w-]+)/pull_suspension)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::op)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("product_id")  || !body["product_id"].is_number_integer()  ||
                !body.contains("operation_id") || !body["operation_id"].is_number_integer() ||
                !body.contains("operator_id")  || !body["operator_id"].is_number_integer()) {
                set_json_error(res, 400, "missing product_id, operation_id or operator_id");
                return;
            }
            const int product_id   = body["product_id"].get<int>();
            const int operation_id = body["operation_id"].get<int>();
            const int operator_id  = body["operator_id"].get<int>();
            const std::string reason = body.value("reason", std::string("pull_suspension"));
            if (!core_->pull_suspension(machine_ref, product_id, operation_id, operator_id, reason)) {
                set_json_error(res, 409, "Pull suspension denied");
                return;
            }
            set_json(res, json{
                {"message",      "Machine pulled from suspension"},
                {"machine_id",   machine_ref},
                {"product_id",   product_id},
                {"operation_id", operation_id},
                {"operator_id",  operator_id},
                {"reason",       reason}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    // ── supervisor routes ────────────────────────────────────────────────────

    svr.Post(R"(/machines/([\w-]+)/pull_breakdown)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::supervisor)) return;
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("operator_id") || !body["operator_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid operator_id");
                return;
            }
            const int operator_id = body["operator_id"].get<int>();
            const std::string reason = body.value("reason", std::string("pull_breakdown"));
            if (!core_->pull_breakdown(machine_ref, operator_id, reason)) {
                set_json_error(res, 409, "Pull breakdown denied");
                return;
            }
            set_json(res, json{
                {"message",     "Machine pulled from breakdown"},
                {"machine_id",  machine_ref},
                {"operator_id", operator_id},
                {"reason",      reason}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    // ── admin routes ─────────────────────────────────────────────────────────

    svr.Get("/users", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::admin)) return;
        json out = json::array();
        for (const auto& u : db_->list_users()) {
            out.push_back(user_json(u));
        }
        set_json(res, out);
    });

    svr.Put(R"(/users/([\w\-\.@]+)/role)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::admin)) return;
        try {
            const std::string subject = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("role") || !body["role"].is_string()) {
                set_json_error(res, 400, "missing or invalid role");
                return;
            }
            const std::string new_role = body["role"].get<std::string>();
            if (!role_from_str(new_role)) {
                set_json_error(res, 400,
                    "unknown role '" + new_role + "'. Valid: viewer, operator, supervisor, admin");
                return;
            }
            if (!db_->set_user_role(subject, new_role)) {
                set_json_error(res, 404, "User not found: " + subject);
                return;
            }
            // If active was false, also activate the user when assigning a valid role
            db_->set_user_active(subject, true);

            set_json(res, json{
                {"message",        "Role updated and user activated"},
                {"google_subject", subject},
                {"role",           new_role},
                {"active",         true}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Put(R"(/users/([\w\-\.@]+)/status)", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::admin)) return;
        try {
            const std::string subject = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("active") || !body["active"].is_boolean()) {
                set_json_error(res, 400, "missing or invalid active flag (boolean expected)");
                return;
            }
            bool active = body["active"].get<bool>();
            if (!db_->set_user_active(subject, active)) {
                set_json_error(res, 404, "User not found: " + subject);
                return;
            }
            set_json(res, json{
                {"message",        active ? "User activated" : "User deactivated"},
                {"google_subject", subject},
                {"active",         active}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Delete(R"(/users/([\w\-\.@]+))", [this](const httplib::Request& req, httplib::Response& res) {
        if (!require_role(req, res, Role::admin)) return;
        const std::string subject = req.matches[1];
        if (!db_->deactivate_user(subject)) {
            set_json_error(res, 404, "User not found: " + subject);
            return;
        }
        set_json(res, json{
            {"message",        "User deactivated"},
            {"google_subject", subject}
        });
    });
}

// ─── Lifecycle ───────────────────────────────────────────────────────────────

bool HTTPServer::start(int port) {
    if (running_) {
        std::cerr << "[HTTP] Server already running\n";
        return false;
    }

    running_ = true;
    register_routes();

    server_thread_ = std::thread([this, port]() {
        std::cout << "[HTTP] Server starting on port " << port << "\n";
        svr.listen("0.0.0.0", port);
    });

    return true;
}

void HTTPServer::stop() {
    if (!running_) return;

    running_ = false;
    std::cout << "[HTTP] Server stopping...\n";
    svr.stop();

    if (server_thread_.joinable()) {
        server_thread_.join();
    }
    std::cout << "[HTTP] Server stopped\n";
}

