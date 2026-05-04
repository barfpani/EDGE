#include "http_server.h"

#include "core.h"

#include <iostream>
#include <nlohmann/json.hpp>
#include <optional>

using json = nlohmann::json;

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
        {"machine_id", machine.machine_id},
        {"machine_serial", machine.machine_serial},
        {"machine_name", machine.machine_name},
        {"controller_id", machine.controller_id},
        {"controller_serial", machine.controller_serial},
        {"production_count", machine.production_count},
        {"cycle_time_ms", machine.last_cycle_time_ms},
        {"last_seen_ts_ms", machine.last_seen_ts_ms},
        {"status", static_cast<int>(machine.reported_state)},
        {"seen", machine.seen},
        {"producing", machine.producing},
        {"product_id", machine.product_id},
        {"operation_id", machine.operation_id},
        {"operator_id", machine.operator_id}
    };
}

json mqtt_message_json(const RecentMqttMessage& message) {
    return json{
        {"received_ts_ms", message.received_ts_ms},
        {"topic", message.topic},
        {"machine_serial", message.machine_serial},
        {"kind", message.kind},
        {"payload", message.payload}
    };
}
}

HTTPServer::HTTPServer(Core* core)
    : core_(core), running_(false) {}

HTTPServer::~HTTPServer() {
    stop();
}

void HTTPServer::register_routes() {
    svr.set_default_headers({
        {"Access-Control-Allow-Origin", "*"},
        {"Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS"},
        {"Access-Control-Allow-Headers", "Content-Type"}
    });

    svr.Options(R"(.*)", [](const httplib::Request&, httplib::Response& res) {
        res.status = 204;
    });

    svr.Get("/ping", [](const httplib::Request&, httplib::Response& res) {
        set_json(res, json{{"status", "ok"}});
    });

    svr.Get("/machines", [this](const httplib::Request&, httplib::Response& res) {
        json out = json::array();
        for (const auto& machine : core_->get_all_machines()) {
            out.push_back(machine_summary_json(machine));
        }
        set_json(res, out);
    });

    svr.Get(R"(/machines/([\w-]+))", [this](const httplib::Request& req, httplib::Response& res) {
        MachineState machine;
        if (!core_->get_machine_state(req.matches[1], machine)) {
            set_json_error(res, 404, "Machine not found");
            return;
        }
        set_json(res, machine_detail_json(machine));
    });

    svr.Get("/mqtt/messages", [this](const httplib::Request&, httplib::Response& res) {
        json out = json::array();
        for (const auto& message : core_->get_recent_mqtt_messages()) {
            out.push_back(mqtt_message_json(message));
        }
        set_json(res, out);
    });

    /*
    svr.Put(R"(/machines/([\w-]+)/product)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("product_id") || !body["product_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid product_id");
                return;
            }
            if (!core_->change_product(machine_ref, body["product_id"].get<int>())) {
                set_json_error(res, 409, "Product change denied");
                return;
            }
            set_json(res, json{
                {"message", "Product change confirmed"},
                {"machine_id", machine_ref},
                {"product_id", body["product_id"].get<int>()}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });
    
    
    svr.Put(R"(/machines/([\w-]+)/operation)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("operation_id") || !body["operation_id"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid operation_id");
                return;
            }
            if (!core_->change_operation(machine_ref, body["operation_id"].get<int>())) {
                set_json_error(res, 409, "Operation change denied");
                return;
            }
            set_json(res, json{
                {"message", "Operation change confirmed"},
                {"machine_id", machine_ref},
                {"operation_id", body["operation_id"].get<int>()}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });
    */

    svr.Put(R"(/machines/([\w-]+)/product)", [this](const httplib::Request& req, httplib::Response& res) {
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
                {"message", "Product change confirmed"},
                {"machine_id", machine_ref},
                {"new_product_id", new_product_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Put(R"(/machines/([\w-]+)/operation)", [this](const httplib::Request& req, httplib::Response& res) {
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
                {"message", "Operation change confirmed"},
                {"machine_id", machine_ref},
                {"new_operation_id", new_operation_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Put(R"(/machines/([\w-]+)/operator)", [this](const httplib::Request& req, httplib::Response& res) {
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
                {"message", "Operator change confirmed"},
                {"machine_id", machine_ref},
                {"new_operator_id", body["new_operator_id"].get<int>()}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });


    /* svr.Put(R"(/machines/([\w-]+)/status)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("status") || !body["status"].is_number_integer()) {
                set_json_error(res, 400, "missing or invalid status");
                return;
            }

            const int status = body["status"].get<int>();
            if (status != static_cast<int>(Sim_state::RUNNING) &&
                status != static_cast<int>(Sim_state::IDLE)) {
                set_json_error(res, 400, "status must be RUNNING(0) or IDLE(1)");
                return;
            }

            const std::string reason = body.value("reason", std::string("No reason provided"));
            const int operator_id = body.value("operator_id", -1);
            if (!core_->change_status(machine_ref, static_cast<Sim_state>(status), reason, operator_id)) {
                set_json_error(res, 409, "Status change denied");
                return;
            }

            set_json(res, json{
                {"message", "Status change confirmed"},
                {"machine_id", machine_ref},
                {"status", status},
                {"reason", reason},
                {"operator_id", operator_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });
    */

    svr.Post(R"(/machines/([\w-]+)/suspend)", [this](const httplib::Request& req, httplib::Response& res) {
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
                {"message", "Machine suspended"},
                {"machine_id", machine_ref},
                {"reason", reason},
                {"operator_id", operator_id}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });

    svr.Post(R"(/machines/([\w-]+)/pull_suspension)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string machine_ref = req.matches[1];
            const auto body = json::parse(req.body);
            if (!body.contains("product_id") || !body["product_id"].is_number_integer() ||
                !body.contains("operation_id") || !body["operation_id"].is_number_integer() ||
                !body.contains("operator_id") || !body["operator_id"].is_number_integer()) {
                set_json_error(res, 400, "missing product_id, operation_id or operator_id");
                return;
            }

            const int product_id = body["product_id"].get<int>();
            const int operation_id = body["operation_id"].get<int>();
            const int operator_id = body["operator_id"].get<int>();
            const std::string reason = body.value("reason", std::string("pull_suspension"));

            if (!core_->pull_suspension(machine_ref, product_id, operation_id, operator_id, reason)) {
                set_json_error(res, 409, "Pull suspension denied");
                return;
            }

            set_json(res, json{
                {"message", "Machine pulled from suspension"},
                {"machine_id", machine_ref},
                {"product_id", product_id},
                {"operation_id", operation_id},
                {"operator_id", operator_id},
                {"reason", reason}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });
    
    svr.Post(R"(/machines/([\w-]+)/pull_breakdown)", [this](const httplib::Request& req, httplib::Response& res) {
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
                {"message", "Machine pulled from breakdown"},
                {"machine_id", machine_ref},
                {"operator_id", operator_id},
                {"reason", reason}
            });
        } catch (const std::exception& e) {
            set_json_error(res, 400, std::string("Invalid JSON: ") + e.what());
        }
    });
}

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
    if (!running_) {
        return;
    }

    running_ = false;
    std::cout << "[HTTP] Server stopping...\n";
    svr.stop();

    if (server_thread_.joinable()) {
        server_thread_.join();
    }

    std::cout << "[HTTP] Server stopped\n";
}
