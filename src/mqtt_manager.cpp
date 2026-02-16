#include "mqtt_manager.h"
#include "telemetry_db.h"
#include <nlohmann/json.hpp>
#include "core.h"
#include <chrono>
#include <thread>
#include <optional>
#include <atomic>
#include <sstream>
#include <vector>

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
            
            if(!msg || !parent_) return;

            // NOT PARSING, NOT LOGGING, NOT PROCESSING HERE
            // Just enqueueing the raw message for the worker thread to process.

            MQTTManager::RawMqttMessage raw;
            raw.topic = msg->get_topic();
            raw.payload = msg->to_string();

            {
                std::lock_guard<std::mutex> lock(parent_->queue_mtx_);
                parent_->queue_.emplace_back(std::move(raw));
            }

            parent_->queue_cv_.notify_one();
        }
        void delivery_complete(mqtt::delivery_token_ptr) override{
            // no operation
        }

    private:
        MQTTManager* parent_;
};

//----------------Constructor/Destructor----------------

MQTTManager::MQTTManager(Core* core, TelemetryDB* db, IMachineEventSink* sink, const std::string& address, const std::string& client_id)
    : core_(core),
      db_(db),
      event_sink_(sink),
      address_(address),
      client_id_(client_id),
      client_(address, client_id),
      connected_(false), 
      running_(false)
{
    conn_opts_.set_clean_session(false);
    // setup_callback will be called in start() and not here, as we want to control the lifecycle
}

MQTTManager::~MQTTManager(){
    std::cerr << "[MQTT] Destructor called\n";
    stop();
}

//---------------- MQTT Lifecycle ----------------

void MQTTManager::setup_callbacks(){ 
    callback_ = std::make_unique<Callback>(this);
    client_.set_callback(*callback_);
}

void MQTTManager::setup_subscriptions(){
    
    try{

        //client_.subscribe("factory/machine/+/status", 1)->wait();         
        //clinet_.subscribe("factory/machine/+/telemetry", 1)->wait();      // <- These are for testing with the pre-loaded machines.
        //std::cout << "[MQTT] Subscribed to localtopics for testing \n";

        client_.subscribe("PPTPL/edge/+/+/status", 1)->wait();                       // This is for the simulator.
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

        setup_subscriptions();      // This will subscribe to the topics on initial connection.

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

bool MQTTManager::extract_machine_id(const std::string& topic, int& out_machine_id){
    std::stringstream ss(topic);
    std::string part;
    std::vector<std::string> parts;

    while(std::getline(ss, part, '/')) {
        parts.push_back(part);
    }

    if(parts.size() < 5 || parts[1] != "edge"){
        return false;
    }

    try{
        size_t consumed = 0;
        int machine_id = std::stoi(parts[3], &consumed);
        if(consumed != parts[3].size()){
            return false;
        }
        out_machine_id = machine_id;
        return true;
    }
    catch(const std::exception&){
        return false;
    }
}

// --------The main working loop--------

void MQTTManager::process_loop(){
    while(running_){
        RawMqttMessage msg;

        // wait for work
        {
            std::unique_lock<std::mutex> lock(queue_mtx_);
            queue_cv_.wait(lock, [&]() {
                return !queue_.empty() || !running_;
            });

            if(!running_) {
                std::cerr << "[WORKER] breaking loop, running_ = false\n";
                break;
            }

            msg = std::move(queue_.front());
            queue_.pop_front();
        }

        // Old message arrived work, with new string based "machine_id" and the legacy ones.

        try{
            const std:: string topic = msg.topic;
            const std:: string payload = msg.payload;

            auto j = json::parse(payload);

            // Legacy payload ID (temporary)
            int id = j.contains("machine_id")
            ? j["machine_id"].get<int>()
            : j.value("machineId", -1);

            // Extracting machine_id from the topic
            int machine_id = -1;
            if(!extract_machine_id(topic, machine_id)){
                std::cerr << "[MQTT] Invalid topic: " << topic << "\n";
                continue; // ignoring invalid topic
            }
            std::cout << "[MQTT] Message from: " << machine_id << " Topic: " << topic << "\n";

            // Optional based IDs
            std::optional<uint32_t> product_id;
            std::optional<uint32_t> operation_id;
            std::optional<uint32_t> operator_id;

            if(j.contains("product_id") && !j["product_id"].is_null())
                product_id = j["product_id"].get<uint32_t>();
            
            if(j.contains("operation_id") && !j["operation_id"].is_null())
                operation_id = j["operation_id"].get<uint32_t>();

            if(j.contains("operator_id") && !j["operator_id"].is_null())
                operator_id = j["operator_id"].get<uint32_t>();


            // (Simulator ENUM based) machine state extraction   
            std::optional<Sim_state> state;
            if(j.contains("status") && j["status"].is_number_integer()){
                uint8_t raw = j["status"].get<uint8_t>();
                switch(raw){
                    case 0: state = Sim_state::RUNNING;     break;
                    case 1: state = Sim_state::IDLE;        break;
                    case 2: state = Sim_state::BREAKDOWN;   break;
                    case 3: state = Sim_state::SUSPEND;     break;
                    default: break;
                }
            }
            
            uint64_t production_count = 
                j.value("production_count", uint64_t(0));
            uint64_t cycle_time_ms = 
                j.value("last_cycle_time_ms", uint64_t(0));
            uint64_t timestamp_ms = 
                j.value("last_update_ts_ms", 
                uint64_t(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch()
                    ).count()
                )
            );

            // CORE (Authoritative)
            if(core_) {
                core_->on_machine_status(
                    std::to_string(machine_id),
                    production_count,
                    cycle_time_ms,
                    timestamp_ms,
                    product_id,                             //These are grey bcz they are optional IDs
                    operation_id,
                    operator_id,
                    state
                );
            }

            // Legacy DB path (temporary)
            if(db_ && id >= 0){
                db_->update_realtime(
                    id,
                    j.value("temperature", 0.0),
                    j.value("load", 0.0),
                    j.value("rpm", 0.0),
                    j.value("status", std::string("idle"))
                );

                if(j.contains("event")) {
                    db_->log_event(
                        id,
                        j["event"].get<std::string>(),
                        j.value("reason", std::string(""))
                    );
                }
            }
        }
        catch(const std::exception& e){
            std::cerr << "[MQTT] JSON error: " << e.what() << "\n";
        }
    }
}

void MQTTManager::start(){
    if(running_) return;

    setup_callbacks();          // Setup callback is used first so that we can handle retained messages on initial connection
    connect();                  // Initial connect


    running_ = true;

    // The main process loop which'll process incoming messages inside the message queue.
    worker_thread_ = std::make_unique<std::thread>(&MQTTManager::process_loop, this);

    // this will start background connect loop
    reconnect_thread_ = std::make_unique<std::thread>([this](){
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

    queue_cv_.notify_all();     // This will unblock the "worker_thread" and the "reconnect_thread" if waiting.

    if(worker_thread_ && worker_thread_ -> joinable()){
        worker_thread_->join();
    }
    if(reconnect_thread_ && reconnect_thread_->joinable()){
        reconnect_thread_->join();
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
