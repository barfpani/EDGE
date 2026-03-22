#include "http_server.h"
#include "core.h"
#include "nlohmann/json.hpp"
#include "iostream"

using json = nlohmann::json;

namespace {
bool machine_exists(Core* core, const std::string& machine_id) {
    MachineState machine(machine_id);
    return core && core->get_machine_state(machine_id, machine);
}
}

HTTPServer::HTTPServer(Core* core)
    :core_(core), running_(false) {}

HTTPServer::~HTTPServer(){
    stop();
}

void HTTPServer::register_routes(){

    //----------------/ping-----------------
    svr.Get("/ping", [](const httplib::Request&, httplib::Response& res) {
        res.set_content(R"({"Status":"OK"})", "application/json");
    });

    //---------------/Machines--------------
    svr.Get("/machines", [this](const httplib::Request&, httplib::Response& res){

        json out = json::array();

        auto machines = core_-> get_all_machines();

        for(const auto& m : machines){
            json j;

            j["machine_id"] = m.machine_id;
            j["production_count"] = m.production_count;
            j["cycle_time_ms"] = m.last_cycle_time_ms;
            j["last_seen_ts_ms"] = m.last_seen_ts_ms;
            j["state"] = static_cast<int>(m.reported_state);

            j["product_id"] = m.product_id;
            j["operation_id"] = m.operation_id;
            j["operator_id"] = m.operator_id;

            out.push_back(j);
        }

        res.set_content(out.dump(), "application/json");
    });


    //----------------/Machines/ID------------------
    svr.Get(R"(/machines/(\w+))", [this](const httplib::Request& req, httplib::Response& res){

        const std::string& machine_id = req.matches[1];

        MachineState m(machine_id);

        if(!core_->get_machine_state(machine_id, m)){
            res.status = 404;
            res.set_content(R"({"error":"Machine not found"})", "application/json");
            return;
        }

        json j;

        j["machine_id"] = m.machine_id;
        j["production_count"] = m.production_count;
        j["cycle_time_ms"] = m.last_cycle_time_ms;
        j["last_seen_ts_ms"] = m.last_seen_ts_ms;
        j["state"] = static_cast<int>(m.reported_state);

        j["product_id"] = m.product_id;
        j["operation_id"] = m.operation_id;
        j["operator_id"] = m.operator_id;

        res.set_content(j.dump(), "application/json");
    });

    //---------------/Machines/ID/command------------------
    svr.Post("/command", [this] (const httplib::Request& req, httplib::Response& res){

        try{

            auto j = json::parse(req.body);

            if(!j.contains("machine_id") || !j.contains("command")){
                res.status = 400;
                res.set_content(R"({"error":"missing machine_id or command"})", "application/json");
                return;

            }

            std::string machine_id = j["machine_id"];
            std::string command = j["command"];
            std::string reason = j.value("reason", "No reason provided");
            int operator_id = j.value("operator_id", operator_id);

            if(!machine_exists(core_, machine_id)){
                res.status = 404;
                res.set_content(R"({"error":"Machine not found"})", "application/json");
                return;
            }

            if(!core_->issue_command(machine_id, command, reason, operator_id)){
                res.status = 502;
                res.set_content(R"({"error":"Failed to dispatch command"})", "application/json");
                return;
            }

            json resp{
                {"status", "Command issued"},
                {"machine_id", machine_id},
                {"command", command},
                {"reason", reason},
                {"operator_id", operator_id}
            };

            res.set_content(resp.dump(), "application/json");
        } 
        catch(const std::exception& e) {
            res.status = 400;

            json err{{"error", std::string("Invalid JSON: ") + e.what()}};
            res.set_content(err.dump(), "application/json");
        }
    });
        
    //----------------/Suspend/:id------------------
    svr.Post("/suspend/:id", [this] (const httplib::Request& req, httplib::Response& res){
        try{

            const std::string& machine_id = req.path_params.at("id");
            

            std::string reason = "operator";
            int operator_id = -1;

            if(!req.body.empty()){
                auto j = json::parse(req.body);
                reason = j.value("reason", reason);
                operator_id = j.value("operator_id", operator_id);
            }

            if(!machine_exists(core_, machine_id)){
                res.status = 404;
                res.set_content(R"({"error":"Machine not found"})", "application/json");
                return;
            }

            if(!core_->suspend_machine(machine_id, reason, operator_id)){
                res.status = 502;
                res.set_content(R"({"error":"Failed to dispatch suspension request"})", "application/json");
                return;
            }
            json resp {
                {"status: ", "Machine suspended"},
                {"reason: ", reason},
                {"operator_id: ", operator_id}
            };

            res.set_content(resp.dump(), "application/json");
        }
        catch(const std::exception& e){
            
            res.status = 400;

            json err{{"error", std::string("Invalid JSON: ") + e.what()}};
            res.set_content(err.dump(), "application/json");
        }
    });
}

bool HTTPServer::start(int port){
    
    if(running_){
        std::cerr << "[HTTP] Server already running\n";
        return false;
    }

    running_ = true;

    register_routes();

    server_thread_ = std::thread([this, port](){
        std::cout << "[HTTP] Server starting on port " << port << "\n";
        svr.listen("0.0.0.0", port);
    });
    return true;
}

void HTTPServer::stop(){
    
    if(!running_){
        std::cerr << "[HTTP] Server not running\n";
        return;
    }
    running_ = false;

    std::cout << "[HTTP] Server stopping...\n";
    svr.stop();

    if(server_thread_.joinable()){
        server_thread_.join();
    }

    std::cout << "[HTTP] Server stopped\n";
}
