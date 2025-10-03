// A simple C++ REST server using cpp-httplib and nlohmann json libraries.
// It also integrates MQTT (PAHO) for receiving telemetry data from machines
// and SQLite for persisting telemetry history.

//-------------------- Includes --------------------

#include "httplib.h"                                    // cpp-httplib library
#include <nlohmann/json.hpp>                            // nlohmann json library       
#include <iostream> 
#include <unordered_map>                                // unordered map for in-memory store
#include <mutex>                                        // mutex for thread safety
#include <sqlite3.h>
#include <mqtt/async_client.h>                          // PAHO mqtt
#include <ctime>                                        // for timestamps

using json = nlohmann::json;

// --------------------In-memory store and mutex--------------------
std::unordered_map<std::string, json> simple_store;
std::mutex store_mtx;

//---------------------SQLite Database Setup---------------------
sqlite3* db = nullptr;

bool init_db(){
    int rc = sqlite3_open_v2("telemetry.db", &db, SQLITE_OPEN_FULLMUTEX | SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE, nullptr);
    if(rc){
        std::cerr << "cant't open thde database: " << sqlite3_errmsg(db) << std::endl;
        return false;
    }

    const char* create_sql = R"(
        CREATE TABLE IF NOT EXISTS telemetry_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT,
            status TEXT,
            temperature REAL,
            ts DATETIME DEFAULT CURRENT_TIMESTAMP
        );
    )";

    char* errMsg = nullptr;
    rc = sqlite3_exec(db, create_sql, nullptr, nullptr, &errMsg);
    if (rc != SQLITE_OK){
        std::cerr << "SQL error: " << errMsg << std::endl;
        sqlite3_free(errMsg);
        return false;
    }
    return true;
}

std::mutex db_mtx;
void insert_history(const std::string& machine_id, const std::string& status, double temperature){
    const char* insert_sql = "INSERT INTO telemetry_history (machine_id, status, temperature) VALUES (?, ?, ?);";
    sqlite3_stmt* stmt;
    sqlite3_prepare_v2(db, insert_sql, -1, &stmt, nullptr);
    sqlite3_bind_text(stmt, 1, machine_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, status.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_double(stmt, 3, temperature);
    sqlite3_step(stmt);
    sqlite3_finalize(stmt);
}

// ----------------------MQTT Setup----------------------

std::shared_ptr<mqtt::async_client> mqtt_client;

class mqtt_callback :public virtual mqtt::callback {
public:
    void message_arrived(mqtt::const_message_ptr msg) override {
        try {
            auto j = json::parse(msg-> to_string());
            if(!j.contains("machine_id")) return;

            std::string id = j["machine_id"];
            std::string status = j.value("status", "unknown");
            double temperature = j.value("temperature", 0.0);

            // Updating in-memory store
            {
                std::scoped_lock lock(store_mtx);
                simple_store[id] = j;
            }

            //logging into the SQLite history table

            insert_history(id, status, temperature);

            std::cout <<"MQTT Recieved telemetry from: " << id << " Status: " << status << " Temp: " << temperature << std::endl;

        } catch (std::exception& e){
            std::cerr << "MQTT Error parsing JSON" << e.what() << std::endl;
        }
    }
};

bool start_mqtt(){
    std::string address = "tcp://localhost:1883";
    std::string client_id = "cpp-edge-server";
    std::string topic = "machines/telemetry";

    mqtt_client = std::make_shared<mqtt::async_client>(address, client_id);
    static mqtt_callback cb;
    mqtt_client->set_callback(cb);

    mqtt::connect_options connOpts;
    try{
        mqtt_client->connect(connOpts)->wait();
        mqtt_client->subscribe(topic, 1)->wait();
        std::cout << "[MQTT] Subscribed to topic: " << topic << std::endl;
        return true; 
    }
    catch (const mqtt::exception& e){
        std::cerr << "[MQTT] Connection error: " << e.what() << std::endl;
        return false;
    }
}

// Publishing commmands back to the machines.

void send_command(const std::string& machine_id, const std::string& cmd){
    if(!mqtt_client){
        return;
    }
    std::string topic = "machines/" + machine_id + "/commands";
    json j = { {"command", cmd}, {"issued_at", std::time(nullptr)}};

    auto msg = mqtt::make_message(topic, j.dump());
    msg->set_qos(1);
    mqtt_client-> publish(msg);
    std::cout << "[MQTT] Sent command to " << machine_id << ": " << cmd << std::endl;
};

//----------------------- REST Server -----------------------

int main() {
    if(!init_db()){
        return 1;                   // This is a fail safe if the DB initialization fails
    }

    httplib::Server svr;

    //--------------------Health check endpoint--------------------

    svr.Get("/ping", [](const httplib::Request&, httplib::Response& res) {
        json j = { {"status", "ok"}, {"server", "cpp-httplib (json demo)"} };
        res.set_content(j.dump(), "application/json");
    });

    //--------------------Echo endpoint--------------------

    svr.Post("/echo", [](const httplib::Request& req, httplib::Response& res) {
        try {
            // parse request body as JSON
            auto j = json::parse(req.body);

            // reply with the same json, pretty simple echo.
            res.set_content(j.dump(), "application/json");

        } catch (const json::parse_error &e) {
            // invalid JSON -> 400
            res.status = 400;
            json err = { {"error", "invalid_json"}, {"msg", e.what()} };
            res.set_content(err.dump(), "application/json");
        }
    });


    //---------------Storing machine telemetry in runime + SQlite---------------------

    svr.Post("/telemetry", [](const httplib::Request& req, httplib::Response& res) {
        try {
            auto j = json::parse(req.body);

            if (!j.contains("machine_id") || !j.contains("status") || !j.contains("temperature")) {
                res.status = 400;
                res.set_content(json{ {"error","missing_field"} }.dump(), "application/json");
                return;
            }

            std::string id = j["machine_id"];
            std::string status = j.value("status", "unknown");
            double temperature = j.value("temperature", 0.0);

            {   // update in-memory runtime store
                std::scoped_lock lock(store_mtx);
                simple_store[id] = j;
            }

            //insert it into the SQLite history table
            insert_history(id, status, temperature);


            res.set_content(json({ {"ok", true}, {"machine_id", id} }).dump(), "application/json");
        } catch (const json::parse_error &e) {
            res.status = 400;
            res.set_content(json({ {"error","invalid_json"}, {"msg", e.what()} }).dump(),
                            "application/json");
        } catch (const std::exception &e) {
            res.status = 500;
            res.set_content(json({ {"error","server_error"}, {"msg", e.what()} }).dump(),
                            "application/json");
        }
    });


    //--------------------List all machines--------------------

    svr.Get("/machines", [](const httplib::Request& req, httplib::Response& res){
        std::string output = "[\n";
        {
            std::scoped_lock lock(store_mtx);
            bool first = true;
            for (auto &p : simple_store){
                if(!first) output += ",\n";      // <-- This will add a comma and newline between machines.
                output += p.second.dump();       // <-- This will dump the JSON data in compact form.
                first = false;        
            }
        }
        output += "\n]";
        res.set_content(output, "application/json");
    });

    //-------------Get single machine telemetry by id--------------------

    svr.Get(R"(/machines/(\w+))", [](const httplib::Request& req, httplib::Response& res){
        std::string id = req.matches[1];
        std::scoped_lock lock(store_mtx);
        if(simple_store.find(id) != simple_store.end()){
            res.set_content(simple_store[id].dump(), "application/json");
        } else {
            res.status = 404;
            res.set_content(json({ {"error", "not_found"}, {"machine_id", id} }).dump(), "application/json");
        }
    });


    //--------------------Update machine by id--------------------

    svr.Put(R"(/machines/(\w+))", [](const httplib::Request& req, httplib::Response& res){
        std::string id = req.matches[1];
        
            try{
                auto j = json::parse(req.body);
                
                std::scoped_lock lock(store_mtx);
                if(simple_store.find(id) != simple_store.end()){
                
                // Merging the new machine data into the runtime DB
                    for(auto& [key, value] : j.items()){
                    simple_store[id][key] = value;
                    }

                    // logging the new data into the SQLite history table if relevant fields are present.
                    std::string status = simple_store[id].value("status", "unknown");
                    double temp = simple_store[id].value("temperature", 0.0);
                    insert_history(id, status, temp);

                res.set_content(json{{"ok", true}, {"Updated_machine_id", simple_store[id]} }.dump(), "application/json");
                }

                else {
                    res.status = 404;
                    res.set_content(json{{"error", "not_found"}, {"machine_id", id} }.dump(), "application/json");
                }

            } catch (const json::parse_error &e){
                res.status = 400;
                res.set_content(json{{"error", "invalid_json"}, {"msg", e.what()} }.dump(), "application/json");
            }
        
    });

    //--------------------Delete by machine id--------------------

    svr.Delete(R"(/machines/(\w+))", [](const httplib::Request &req, httplib::Response &res){
        std::string id = req.matches[1];
        std::scoped_lock lock(store_mtx); 
        if(simple_store.erase(id)) {

            insert_history(id, "deleted", 0.0); // logging the deletion event in SQlite

            res.set_content(json{ {"ok", true}, {"Deleted_machine_id", id} }.dump(), "application/json");

        }
        else {
            res.status = 404;
            res.set_content(json{ {"error", "not_found"}, {"machine_id", id} }.dump(), "application/json");
        }
    });

    // ---------------------GET /histpry{id} (SQLite)----------------------

    svr.Get(R"(/history/(\w+))", [](const httplib::Request& req, httplib::Response& res){
        std::string id = req.matches[1];
        const char* query_sql = "SELECT id, machine_id, status, temperature, ts FROM telemetry_history WHERE machine_id = ? ORDER BY ts DESC;";

        sqlite3_stmt* stmt;
        sqlite3_prepare_v2(db, query_sql, -1, &stmt, nullptr);
        sqlite3_bind_text(stmt, 1, id.c_str(), -1, SQLITE_TRANSIENT);

        json arr = json::array();
        while (sqlite3_step(stmt) == SQLITE_ROW){
            json row = {
                {"id", sqlite3_column_int(stmt, 0)},
                {"machine_id", (const char*)sqlite3_column_text(stmt, 1)},
                {"status", (const char*)sqlite3_column_text(stmt, 2)},
                {"temperature", sqlite3_column_double(stmt, 3)},
                {"ts", (const char*)sqlite3_column_text(stmt, 4)}
            };
            arr.push_back(row);
        }
        sqlite3_finalize(stmt);

        res.set_content(arr.dump(), "application/json");
    });

    // ---------------------POST /command/{id} (Send command to machine via MQTT)----------------------

    svr.Post(R"(/command/(\w+))", [](const httplib::Request &req, httplib::Response &res){
        std::string id = req.matches[1];
        try{
            auto j = json::parse(req.body);
            if(!j.contains("command")){
                res.status = 400;
                res.set_content(json{{"error", "missing_field"}, {"field", "command"}}.dump(), "application/json");
                return;
            }
            std::string cmd = j["command"];
            send_command(id, cmd);
            res.set_content(json{{"ok", true}, {"machine_id", id}, {"command", cmd}}.dump(), "application/json");
        }
        catch (const json::parse_error &e){
            res.status = 400;
            res.set_content(json{{"error", "invalid_json"}}.dump(), "application/json");
        }
    });

    if(!start_mqtt()){
        std::cerr << "Failed to start MQTT client. Exiting." << std::endl;
        return 1;
    };

    // ----------------------Server Setup----------------------

    std::cout << "Server listening on http://localhost:8080\n";
    svr.listen("0.0.0.0", 8080);
    return 0;
}
