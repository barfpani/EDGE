#include "mqtt_manager.h"
#include "telemetry_db.h"
#include <nlohmann/json.hpp>
#include <chrono>
#include <thread>
#include <optional>

using json = nlohmann::json;

//----------------- Callback Implementation -------------------
class MQTTManager::Callback : public virtual mqtt::callback, public virtual mqtt::iaction_listener {
    public:
        Callback(MQTTManager* parent) : parent_(parent) {}

        //iaction_listener
        void on_failure(const mqtt::token&) override{
            std::cout << "[MQTT] Callback action failure\n";
        }
        void on_success(const mqtt::token&) override{
            // no operation
        }

        //mqtt::callback
        void connection_lost(const std::string& cause) override {
            std::cerr << "[MQTT] Connection lost: " << cause << "\n";
            // marking disconnected. And letting the connect_loop() handle reconnecting
            parent_ -> connected_ = false;
        }

        void message_arrived(mqtt::const_message_ptr msg) override{
            
            if(!msg) return;

            try{

                //This is just an temporary step until full migration is completed.
                const std::string payload = msg->to_string();
                auto j = json::parse(payload);
                
                //Temporary: extracting machine id from payload as well to not break existing server
                int id = j.contains("machine_id")
                 ? j["machine_id"].get<int>()
                 : j.value("machineId", -1);

                // Here the optional attributes are extracted if present.
                std::optional<uint32_t> product_id;
                std::optional<uint32_t> operation_id;
                std::optional<uint32_t> operator_id;

                if(j.contains("product_id") && !j["product_id"].is_null()){
                    product_id = j["product_id"].get<uint32_t>();
                }

                if(j.contains("operation_id") && !j["operation_id"].is_null()){
                    operation_id = j["operation_id"].get<uint32_t>();
                }

                if(j.contains("operator_id") && !j["operator_id"].is_null()){
                    operator_id = j["operator_id"].get<uint32_t>();
                }

                // Here the extracting of machine id from topic is done.
                const std::string topic = msg->get_topic();

                std::cout << "[MQTT] Message arrived from topic: " << topic << "\n";

                // Splitting topic to extract machine id.
                std::stringstream ss(topic);
                std::string part;
                std::vector<std::string> parts;

                while (std::getline(ss, part, '/')) {
                    parts.push_back(part);
                }                   
                // Validate topic shape before extracting machine id
                // <tenant>/edge/<controller>/<machine>/<suffix>

                if (parts.size() >5 && parts[1] != "edge") {
                    // Not a simulator topic, ignore.
                }

                const std::string machine_id = parts[3];
                std::cout << "[MQTT] Telemetry received from machine: " << machine_id << "\n";
                
                if(!parent_-> db_){
                    //Eat 5star and do nothing, just log.
                    return;
                }

                //Return if no valid machine id
                if(id < 0) return;

                // Standard telemetry expected fields: machine_id, temperature, load, rpm status
                double temperature = j.value("temperature", 0.0);
                double load = j.value("load", 0.0);
                double rpm = j.value("rpm", 0.0);
                std::string status = j.value("status", std::string("Idle"));

                //Updating realtime DB
                parent_->db_->update_realtime(id, temperature, load, rpm, status);

                //if the message contains an explicit event like suspension, then we'll log it.
                if(j.contains("event")){
                    std::string ev = j["event"].get<std::string>();
                    std::string reason = j.value("reason", std::string(""));
                    parent_->db_->log_event(id, ev, reason);
                }
            }
            catch(const json::parse_error& e){
                std::cerr << "[MQTT CALLBACK] JSON parse error:" << e.what() << "\n";
            }
            catch(const json::exception& e){
                std::cerr << "[MQTT CALLBACK] exception: " << e.what() << "\n";
            }
        }
        void delivery_complete(mqtt::delivery_token_ptr) override{
            // no operation
        }

    private:
        MQTTManager* parent_;
};

//----------------Constructor/Destructor----------------

MQTTManager::MQTTManager(TelemetryDB* db, IMachineEventSink* sink, const std::string& address, const std::string& client_id)
    : db_(db),
      event_sink_(sink),
      address_(address),
      client_id_(client_id),
      client_(address, client_id),
      connected_(false), 
      running_(false)
{
    conn_opts_.set_clean_session(true);
    // setup_callback will be called in start() and not here, as we want to control the lifecycle
}

MQTTManager::~MQTTManager(){
    stop();
}

void MQTTManager::setup_callbacks(){
    callback_ = std::make_unique<Callback>(this);
    client_.set_callback(*callback_);
}

void MQTTManager::setup_subscriptions(){

    try{

        //client_.subscribe("factory/machine/+/status", 1)->wait();         
        //clinet_.subscribe("factory/machine/+/telemetry", 1)->wait();      // <- These are for testing with the pre-loaded machines.
        //std::cout << "[MQTT] Subscribed to localtopics for testing \n";


        client_.subscribe("+/edge/+/+/+", 1)->wait();                       // This is for the simulator.
        std::cout << "[MQTT] Subscribed to EDGE simulator topics \n";
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] Subscribe error: " << e.what() << "\n"; 
    }
}

bool MQTTManager::connect(){
    try{
        std::cout << "[MQTT] Connecting to " << address_ << ".\n";
        client_.connect(conn_opts_)-> wait();
        connected_ = true;
        std::cout << "[MQTT] Connected successfully\n";

        setup_subscriptions(); // This will subscribe to the topics on initial connection.

        return true;
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] connect exception: " << e.what() << "\n";
        connected_ = false;
        return false;
    }
}

bool MQTTManager::connect_loop(){
    int attempts = 0;
    const int max_attempts = 10; //this means 20 seconds total.

    while(!connected_ && attempts < max_attempts){
        try {
            std::cout << "[MQTT] Reconnecting... attempt number " << attempts + 1 << "\n";
            client_.connect(conn_opts_)-> wait();
            connected_ = true;

            setup_subscriptions(); // Resubscribe to the topics upon reconnection.

            std::cout << "[MQTT] Reconnected successfully.\n";
            return true;
        }
        catch(const mqtt::exception& e){
            std::cerr << "[MQTT] Reconnect error: " << e.what() << "\n";
        }
        catch(const std::exception& e){
            std::cerr << "[MQTT] Unexpected std::exception: " << e.what() << "\n";
        }
        
        attempts++;
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
    std::cout << "[MQTT] Reconnection failed after 10 attempts. Shutting MQTT down.\n";
    running_ = false;
    return false;
}
void MQTTManager::start(){
    if(running_) return;

    setup_callbacks();          // Setup callback is used first so that we can handle retained messages on initial connection
    connect();                  // Initial connect

    running_ = true;

    //this will start background connect loop
    worker_thread_ = std::make_unique<std::thread>([this](){
        while(running_){
            if(!connected_){
                connect_loop();
            }
            std::this_thread::sleep_for(std::chrono::seconds(2));
        }
    });
}

void MQTTManager::stop(){
    running_ = false;
    if(worker_thread_ && worker_thread_ -> joinable()){
        worker_thread_->join();
    }
    disconnect();
}

void MQTTManager::disconnect(){
    if(!connected_) return;
    try{
        client_.disconnect()->wait();
        connected_ = false;
        std::cout << "[MQTT] Disconnected\n";
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] disconnect error: " << e.what() << "\n";
    }
}

void MQTTManager::subscribe(const std::string& topic){
    if(!connected_){
        std::cerr << "[MQTT] subscribe: not connected\n";
        return;
    }
    try{
        client_.subscribe(topic, 1)->wait();
        std::cout << "[MQTT] Subscribed: " << topic << "\n";
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] Subcribe failed: " << e.what() << "\n"; 
    }
}

void MQTTManager::publish(const std::string& topic, const std::string& payload, std::string& reason){
    if(!connected_){
        std::cerr << "[MQTT] Publish failed: not connected\n";
        return;
    }
    try{
        auto msg = mqtt::make_message(topic, payload);
        msg->set_qos(1);
        client_.publish(msg);
        std::cout << "[MQTT] Published to " << topic << "Reason: " << reason << ".\n";
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] Publish error: " << e.what() << "\n";
    }
}