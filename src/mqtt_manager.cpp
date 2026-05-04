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

namespace {
enum class TopicKind {
    Status,
    ConfigResponse,
    BreakdownReason,
    Unknown,
};

std::string extract_topic_suffix(const std::string& topic) {
    const auto pos = topic.rfind('/');
    if (pos == std::string::npos || pos + 1 >= topic.size()) {
        return {};
    }
    return topic.substr(pos + 1);
}

TopicKind classify_topic(const std::string& topic) {
    const std::string suffix = extract_topic_suffix(topic);
    if (suffix == "status") {
        return TopicKind::Status;
    }
    if (suffix == "config_response") {
        return TopicKind::ConfigResponse;
    }
    if (suffix == "breakdown_reason") {
        return TopicKind::BreakdownReason;
    }
    return TopicKind::Unknown;
}

const char* topic_kind_name(TopicKind kind) {
    switch (kind) {
        case TopicKind::Status: return "status";
        case TopicKind::ConfigResponse: return "config_response";
        case TopicKind::BreakdownReason: return "breakdown_reason";
        case TopicKind::Unknown: return "unknown";
    }
    return "unknown";
}

uint64_t now_epoch_ms_u64() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}
}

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


        client_.subscribe("PPTPL/edge/170X24024/+/status", 1)->wait();
        client_.subscribe("PPTPL/edge/170X24024/+/config_response", 1)->wait();
        client_.subscribe("PPTPL/edge/170X24024/+/breakdown_reason", 1)->wait();

        // client_.subscribe("PPTPL/edge/170X24024/HSE1/+", 1)->wait();
        // client_.subscribe("PPTPL/edge/170X24024/ASM1/+", 1)->wait();                       // This is for the simulator.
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

bool MQTTManager::extract_machine_id(const std::string& topic, std::string& out_machine_id){
    
    std::stringstream ss(topic);
    std::string part;
    std::vector<std::string> parts;

    while(std::getline(ss, part, '/')) {
        parts.push_back(part);
    }

    if(parts.size() < 5 || parts[1] != "edge"){
        return false;
    }

    out_machine_id = parts[3];
    return true;
}

void MQTTManager::push_recent_message(const RawMqttMessage& msg, const std::string& machine_id, const std::string& kind) {
    std::lock_guard<std::mutex> lock(recent_messages_mtx_);
    recent_messages_.push_back(RecentMqttMessage{
        now_epoch_ms_u64(),
        msg.topic,
        machine_id,
        kind,
        msg.payload
    });

    while (recent_messages_.size() > kMaxRecentMessages) {
        recent_messages_.pop_front();
    }
}

std::vector<RecentMqttMessage> MQTTManager::get_recent_messages() const {
    std::lock_guard<std::mutex> lock(recent_messages_mtx_);
    return std::vector<RecentMqttMessage>(recent_messages_.begin(), recent_messages_.end());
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

        // Message processing

        try{
            const std:: string topic = msg.topic;
            const std:: string payload = msg.payload;
            const TopicKind kind = classify_topic(topic);

            std::string machine_id;
            if (!extract_machine_id(topic, machine_id)) {
                machine_id = "";
            }

            push_recent_message(msg, machine_id, topic_kind_name(kind));

            auto j = json::parse(payload);

            if (machine_id.empty()) {
                std::cerr << "[MQTT] Invalid topic: " << topic << "\n";
                continue;
            }

            switch (kind) {
                case TopicKind::ConfigResponse: {
                    const std::string request_id = j.value("request_id", std::string{});
                    const int response_code = j.value("response", -1);
                    const std::string remarks = j.value("remarks", std::string{});
                    std::cout << "[MQTT] Config response from: " << machine_id
                              << " Request ID: " << request_id
                              << " Response: " << response_code
                              << " Remarks: " << remarks << "\n";
                    if (core_) {
                        core_->on_state_change_response(
                            request_id,
                            response_code == 0,
                            std::nullopt,
                            remarks
                        );
                    }
                    continue;
                }
                case TopicKind::BreakdownReason: {
                    const std::string reason = j.value("reason", std::string{});
                    std::cout << "[MQTT] Breakdown reason from: " << machine_id
                              << " Reason: " << reason << "\n";
                    if (core_ && !reason.empty()) {
                        core_->on_breakdown_reason(machine_id, reason);
                    }
                    continue;
                }
                case TopicKind::Unknown:
                    std::cerr << "[MQTT] Ignoring unsupported topic: " << topic << "\n";
                    continue;
                case TopicKind::Status:
                    break;
            }

            std::cout << "[MQTT] Status message from: " << machine_id << " Payload: " << payload << "\n";

            // (Simulator ENUM based) machine state extraction
            Sim_state state = Sim_state::IDLE;
            uint8_t raw = j["status"].get<uint8_t>();
            switch(raw){
                case 0: state = Sim_state::RUNNING;     break;
                case 1: state = Sim_state::IDLE;        break;
                case 2: state = Sim_state::BREAKDOWN;   break;
                case 3: state = Sim_state::SUSPENSION;  break;
                default: state = Sim_state::IDLE;       break;
            }

            auto parse_optional_id = [&](const char* key) -> std::optional<uint32_t> {
                if(!j.contains(key) || j[key].is_null()) {
                    return std::nullopt;
                }
                return j[key].get<uint32_t>();
            };

            std::optional<uint32_t> product_id = parse_optional_id("product_id");
            std::optional<uint32_t> operation_id = parse_optional_id("operation_id");
            std::optional<uint32_t> operator_id = parse_optional_id("operator_id");

            const bool ids_present =
                product_id.has_value() &&
                operation_id.has_value() &&
                operator_id.has_value();

            // Suspension legitimately clears the contextual IDs. Running/breakdown should not.
            if(state == Sim_state::RUNNING || state == Sim_state::BREAKDOWN) {
                if(!ids_present) {
                    std::cerr << "[MQTT] Invalid payload for state " << static_cast<int>(state)
                              << ": required IDs are null. Topic: " << topic << "\n";
                    continue;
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
                    machine_id,
                    production_count,
                    cycle_time_ms,
                    timestamp_ms,
                    product_id,
                    operation_id,
                    operator_id,
                    state
                );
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

void MQTTManager::publish(const std::string& topic, const std::string& payload, const std::string& reason){
    if(!connected_){
        std::cerr << "[MQTT] Publish failed: not connected\n";
        return;
    }
    try{
        auto msg = mqtt::make_message(topic, payload);
        msg->set_qos(1);
        client_.publish(msg);
        std::cout << "[MQTT] Published to " << topic << " Reason: " << reason << ".\n";
    }
    catch(const mqtt::exception& e){
        std::cerr << "[MQTT] Publish error: " << e.what() << "\n";
    }
}
