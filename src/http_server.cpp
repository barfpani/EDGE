#include "http_server.h"
#include <nlohmann/json.hpp>

using json = nlohmann::json;

HTTPServer::HTTPServer(TelemetryDB* db, MQTTManager* mqtt)
    : db_(db), mqtt_(mqtt), running_(false) {}

HTTPServer::~HTTPServer() { stop(); }

bool HTTPServer::start(int port) {
    running_ = true;
    server_thread_ = std::thread([this, port]() {

        // -----/ping-----
        svr.Get("/ping", [](const httplib::Request&, httplib::Response& res) {
            res.set_content(R"({"status":"ok"})", "application/json");
        });

        // -----/machines   (list all)-----
        svr.Get("/machines", [this](const httplib::Request&, httplib::Response& res) {
            auto machines = db_->get_all_machines();
            json j = machines;
            res.set_content(j.dump(), "application/json");
        });

        // -----/machines/:id   (single machine)-----
        svr.Get("/machines/:id", [this](const httplib::Request& req, httplib::Response& res) {
            try{
                int id = std::stoi(req.path_params.at("id"));
                auto machine = db_->get_machine_by_id(id);
                res.set_content(machine.dump(), "application/json");
            }
            catch(const json::exception& e){
                res.status = 400;
                json err = { {"error", "invalid_json"}, {"msg", e.what()} };
                res.set_content(err.dump(), "application/json");
            }
        });

        // -----/command (publish -> update realtime -> log)-----
        svr.Post("/command", [this](const httplib::Request& req, httplib::Response& res){
            try{
                auto j = json::parse(req.body);

                if(!j.contains("machine_id") || !j.contains("action")){
                    res.status = 400;
                    res.set_content(R"({"error":"missing machine_id or action"})", "application/json");
                    return;
                }

                int machine_id = j["machine_id"];
                std::string action = j["action"];
                std::string reason = j.value("reason", "operator");

                //publish via MQTT
                std::string topic = "factory/machine/" + std::to_string(machine_id) + "/command. Reason: " + std::string(reason);
                mqtt_->publish(topic, j.dump(), reason);

                //------Realtime update------
                if(action == "start" || action == "resume") {
                    db_-> update_realtime(machine_id, 0.0, 0.0, 0.0, "Running");
                    db_->log_event(machine_id, "resume", j.value("reason", "operator"));
                }
                if(action == "stop"){
                    db_-> update_realtime(machine_id, 0.0, 0.0, 0.0, "Idle");
                    db_-> log_event(machine_id, "stop", j.value("reason", "operator"));
                }
                
                //--------Log command into the SQLite--------0
                db_-> log_command(machine_id, action, j.dump());

                json resp{
                    {"status", "command_sent"},
                    {"machine_id", machine_id},
                    {"action", action}
                };

                res.set_content(resp.dump(), "application/json");
            }  
            catch(const json::exception& e){
                res.status = 400;
                json err = { {"error", "invalid_json"}, {"msg", e.what()} };
                res.set_content(err.dump(), "application/json");
            }
        });

        // -----/suspend/:id-----
        svr.Post("/suspend/:id", [this](const httplib::Request& req, httplib::Response& res){
            try {
                int id = std::stoi(req.path_params.at("id"));
                std::string reason = "Unspecified";

                if (!req.body.empty()){
                    try{
                        auto j = json::parse(req.body);
                        reason = j.value("reason", reason);
                    }
                    catch(const json::exception& e){
                        res.status = 400;
                        json err = { {"error", "invalid_json"}, {"msg", e.what()} };
                        res.set_content(err.dump(), "application/json");
                    }
                }
                db_->update_realtime(id, 0.0, 0.0, 0.0, "Suspended");
                db_->log_event(id, "Suspend", reason);

                res.set_content(R"({"Status":"machine_suspended})", "application/json");
                
                std::string topic = "factory/machine/" + std::to_string(id) + "/suspend. Reason: " + std::string(reason);
                mqtt_->publish(topic, R"({"status":"suspended"})", reason);

            }
            catch (const json::exception& e){
                res.status = 400;
                json err = { {"error","invalid_json"}, {"msg", e.what()} };
                res.set_content(err.dump(), "application/json");
            }
        });
 
        // -----stats-----
        svr.Get("/stats", [this](const httplib::Request&, httplib::Response& res) {
            auto stats = db_->get_stats();
            res.set_content(stats.dump(), "application/json");
        });

        // Start server
        std::cout << "[HTTP] Server listening on port " << port << "\n";
        svr.listen("0.0.0.0", port);
    });

    return true;
}

void HTTPServer::stop() {
    if (running_) {
        running_ = false;
        std::cout << "[HTTP] Stopping server...\n";

        // This will stop the server (Unblocks listen())
        svr.stop();

        // Joining the thread safely
        if (server_thread_.joinable()){
            server_thread_.join();
        }
    }
}
