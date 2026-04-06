# standard imports
import argparse
import enum
import hashlib
import json
import logging
import os
import queue
import random
import sys
import threading
import time
import tomllib
import typing

# internal imports
# from source.apps.edgesim import metadata

# module imports
# from source.modules.utils import logger
# from source.modules.utils.error import ERC

# external imports
from paho.mqtt import client as paho_mqtt_client
from paho.mqtt.client import MQTTMessage as paho_msg_struct

# utilities
def get_current_time_ms() -> int:
    return round(time.time() * 1000)


class ERC(enum.Enum):
    # [000 to 099] > GENERAL ERRORS
    SUCCESS                       = 0
    WARNING                       = 1
    FAILURE                       = 2
    EXCEPTION                     = 3
    INVALID_VALUE                 = 4
    THREAD_ALLOC_FAILURE          = 5
    THREAD_START_STOP_FAILURE     = 6
    PROCESS_ALLOC_FAILURE         = 7
    PROCESS_START_STOP_FAILURE    = 8
    MEMORY_ALLOC_OVERFLOW_FAILURE = 9
    IO_READ_WRITE_FAILURE         = 10
    OS_PROCESS_FAILURE            = 11
    TYPE_ERROR                    = 12
    LOOKUP_ERROR                  = 13
    SYSTEM_BUSY                   = 14
    # [100 to 199] > CONFIG ERRORS
    EDGE_CONFIG_UNKNOWN    = 100
    EDGE_CONFIG_DENIED     = 101
    EDGE_CONFIG_MALFORMED  = 102
    EDGE_CONFIG_INCOMPLETE = 103
    # [200 to 299] > MQTT ERRORS
    MQTT_CONNECTION_FAILURE   = 200
    MQTT_RECONNECTION_FAILURE = 201
    MQTT_AUTH_ERROR           = 202
    MQTT_BROKER_UNRESPONSIVE  = 203
    MQTT_INVALID_CLIENT       = 204
    MQTT_SUBSCRIPTION_INVALID = 205
    MQTT_SUBSCRIPTION_FAILURE = 206
    MQTT_PUBLISH_INVALID      = 207
    MQTT_PUBLISH_FAILURE      = 208
    # [300 to 399] > REJECTION ERRORS
    REJECT_DENIED   = 300


class metadata:
    NAME = "EDGESIM"
    AUTH = "PPTPL"
    VERS = "1.0.0"


class logger:

    @staticmethod
    def trace(message: str, logger: str = "") -> None:
        logging.getLogger(logger).log(5, message)

    @staticmethod
    def debug(message: str, logger: str = "") -> None:
        logging.getLogger(logger).debug(message)

    @staticmethod
    def info(message: str, logger: str = "") -> None:
        logging.getLogger(logger).info(message)

    @staticmethod
    def warn(message: str, logger: str = "") -> None:
        logging.getLogger(logger).warning(message)

    @staticmethod
    def error(message: str, logger: str = "") -> None:
        logging.getLogger(logger).error(message)

    @staticmethod
    def fatal(message: str, logger: str = "") -> None:
        logging.getLogger(logger).critical(message)


g_reject_reasons = [
    "has a scratch",
    "has loose assembly",
    "has misplaced nameplate",
    "because I say so",
    "oops",
]

g_breakdown_reasons = [
    "overheating",
    "overreacting",
    "literally",
    "operator was new",
    "act of god"
]


class Configurator:

    def setup(self, config_path: str) -> ERC:
        is_config_ok = True
        remarks: typing.Set[str] = set()

        try:
            print(f"{self.__log_head} reading config at - {config_path}")
            self.__data = tomllib.load(open(config_path, mode="rb"))
        except Exception as e:
            is_config_ok = False
            remarks.add(f"Config setup fail because - {e}")

        if is_config_ok:
            is_config_ok, inspection_remarks = self.__inspect()
            remarks.update(inspection_remarks)

        for remark in remarks:
            log_type = "[W]" if is_config_ok else "[E]"
            print(f"{self.__log_head} {log_type} {remark}")
        
        return ERC.SUCCESS if is_config_ok else ERC.FAILURE
    
    # --------------------------------------------------------------------------
    # SIMULATOR CONFIG
    # --------------------------------------------------------------------------

    def get_user(self) -> str:
        return self.__data["EDGE"]["user"]
    

    def get_instance(self) -> str:
        return self.__data["EDGE"]["instance"]


    def get_log_config(self) -> typing.Dict:
        return self.__data["EDGE"]["log"]

    # --------------------------------------------------------------------------
    # CONTROLLER CONFIG
    # --------------------------------------------------------------------------
    
    def get_controller_name(self) -> str:
        return self.__data["EDGE"]["name"]
    

    def get_controller_serial(self) -> str:
        return self.__data["EDGE"]["serial"]
    

    def get_controller_mqtt_config(self) -> typing.Dict:
        return self.__data["EDGE"]["mqtt"]
    
    # --------------------------------------------------------------------------
    # MACHINE CONFIG
    # --------------------------------------------------------------------------
    
    def get_machine_index(self) -> typing.List[str]:
        return list(self.__data.get("MACHINE", {}).keys())
    
    def get_machine_name(self, serial: str) -> str:
        return self.__data["MACHINE"][serial]["name"]
    
    def get_machine_skew_pct(self, serial: str) -> str:
        return self.__data["MACHINE"][serial]["cycle_time_skew_pct"]

    def get_machine_mqtt_config(self, serial: str) -> typing.Dict[str, typing.Dict]:
        mqtt_raw = self.__data["MACHINE"][serial]["mqtt"]
        return {
            "connection" : {
                "id"           : f"EDGE_{serial}",
                "host"         : mqtt_raw["host"],
                "port"         : mqtt_raw["port"],
                "is_clean"     : mqtt_raw["clean"],
                "username"     : mqtt_raw["username"],
                "password"     : mqtt_raw["password"],
                "keep_alive_s" : mqtt_raw["timeout_s"]
            },
            "status_pub" : {
                "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/status" if mqtt_raw["status"]["topic"] == "auto" else mqtt_raw["status"]["topic"],
                "qos"     : mqtt_raw["status"]["qos"],
                "retain"  : mqtt_raw["status"]["retain"],
                "hash"    : mqtt_raw["status"]["hash"],
                "freq_ms" : mqtt_raw["status"]["freq_ms"]
            },
            "reject_pub" : {
                "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/reject" if mqtt_raw["reject"]["topic"] == "auto" else mqtt_raw["reject"]["topic"],
                "qos"     : mqtt_raw["status"]["qos"],
                "retain"  : mqtt_raw["status"]["retain"]
            },
            # "reject_reason_pub" : {
            #     "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/reject_reason" if mqtt_raw["reject_reason"]["topic"] == "auto" else mqtt_raw["reject_reason"]["topic"],
            #     "qos"     : mqtt_raw["status"]["qos"],
            #     "retain"  : mqtt_raw["status"]["retain"]
            # },
            "breakdown_reason_pub" : {
                "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/breakdown_reason" if mqtt_raw["breakdown_reason"]["topic"] == "auto" else mqtt_raw["breakdown_reason"]["topic"],
                "qos"     : mqtt_raw["status"]["qos"],
                "retain"  : mqtt_raw["status"]["retain"]
            },
            "config_req_sub" : {
                "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/config_request" if mqtt_raw["config_request"]["topic"] == "auto" else mqtt_raw["config_request"]["topic"],
                "qos"     : mqtt_raw["status"]["qos"],
                "retain"  : mqtt_raw["status"]["retain"]
            },
            "config_res_pub" : {
                "topic"   : f"{self.get_user()}/edge/{self.get_controller_serial()}/{serial}/config_response" if mqtt_raw["config_response"]["topic"] == "auto" else mqtt_raw["config_response"]["topic"],
                "qos"     : mqtt_raw["status"]["qos"],
                "retain"  : mqtt_raw["status"]["retain"]   
            },
        }
    
    # --------------------------------------------------------------------------
    # INTERNAL METHODS
    # --------------------------------------------------------------------------

    def __init__(self):
        self.__log_head = "CONFIG    : [MAIN]"
        self.__data = {}


    def __inspect(self) -> typing.Tuple[ERC, typing.Set[str]]:
        return (ERC.SUCCESS, set())




class MQTT_Message:
    mid     = 0
    qos     = 0
    topic   = ""
    retain  = False
    payload = ""

    def __init__(self, msg: paho_msg_struct = None):
        if msg is not None:
            self.mid     = int(msg.mid)
            self.qos     = int(msg.qos)
            self.topic   = str(msg.topic)
            self.retain  = bool(msg.retain)
            self.payload = msg.payload.decode("utf-8")




class MQTT_Client:
    
    # connects to the remote mqtt broker, sets up callback msgs (not on_message)
    # and starts the network loop
    def connect(self,
        host: str,
        port: int,
        username: str = "",
        password: str = "",
        keepalive_s: int = 60
    ) -> int:
        # disconnect from previous connection, if any
        status = self.disconnect(force = True)

        if status == ERC.SUCCESS:
            self.__agent.on_connect    = self.__on_connect_cb
            self.__agent.on_disconnect = self.__on_disconnect_cb
            self.__agent.on_publish    = self.__on_publish_cb
            # self.__agent.on_message    = self.__on_receive_cb   # disabled due to presence of subscription specific callbacks
            self.__agent.on_subscribe  = self.__on_subscribe_cb
            self.__agent.on_unsubscribe= self.__on_unsubscribe_cb

            try:
                logger.debug(f"{self.__NAME} : [{self.__id}] connencting to {host}:{port}")
                self.__agent.connect(host, port, keepalive_s)
                self.__agent.loop_start()
            except TimeoutError:
                raise TimeoutError(f"{self.__NAME} : [{self.__id}] connection FAILURE with broker at {host}:{port}")

            # we could've initiated connection as async but that would require us to
            # take nap on this current thread or wait before we start using the network.
            # That is a hit-n-trial approach, using just connect() is more direct and
            # stable in my opinion. Namaste!

            # update, we still need to nap despite connecting sync or async way
            # however, we can sleep for less if used sync as compared to async
            time.sleep(0.5)

        return status
    

    # disconnects gracefully from broker with reason code 0 and stops network loop
    def disconnect(self, force: bool) -> ERC:
        if self.is_connected():
            logger.debug(f"{self.__NAME} : [{self.__id}] disconnecting")
            self.__agent.disconnect(reasoncode = ERC.SUCCESS.value)           # RC is success because we are the once closing it
            self.__agent.loop_stop(force)
        return ERC.SUCCESS
    

    # docs ..
    def is_connected(self) -> bool:
        return self.__agent.is_connected()
    

    # publishes a message to the broker if connected
    def publish(self, message: MQTT_Message) -> ERC:
        if self.is_connected():
            rc = self.__agent.publish(message.topic, message.payload, message.qos, message.retain)
            return ERC.SUCCESS if rc is not None else ERC.WARNING
        else:
            return ERC.MQTT_CONNECTION_FAILURE
        

    # subscribes to a topic on a broker and allows us to set a callback here
    # directly so that we can mount custom callback functions for specific topics
    # directly here. It avoids us from having an ordeal of setting up a generic
    # on_message callback handler, which then calls appropriate function depending
    # on the subscription topic. This is the reason why I have not mapped on_message
    # in self.connect()
    def subscribe(self, topic, qos, callback) -> ERC:
        if self.is_connected():
            rc = self.__agent.subscribe(topic, qos)
            self.__agent.message_callback_add(topic, callback)
            logger.debug(f"{self.__NAME} : [{self.__id}] subscribe request sent with mid: {rc[1]} for topic: {topic}, qos: {qos}")
            time.sleep(0.1)
            return ERC.SUCCESS
        else:
            return ERC.MQTT_CONNECTION_FAILURE
        

    # --------------------------------------------------------------------------
    # Many of the following callbacks 'can be' shortened into single-line lambda
    # functions. Not doing right now as that would be a pre-mature optimization.
    # --------------------------------------------------------------------------
    
    # The following function gets called when the client successfully establishes
    # connection with the broker
    # --------------------------------------------------------------------------
    def __on_connect_cb(self, client, userdata, flags, rc):
        if not self.__is_silent:
            logger.debug(f"{self.__NAME} : [{self.__id}] connected to broker with rc: {rc}")


    # The following function gets called whenever client disconnects from the
    # broker. Using the reason code we can also determine the nature of the
    # disconnection. This gives us an opportunity to write functionality for
    # reconnecting to broker upon unexpected disconnection
    # --------------------------------------------------------------------------
    def __on_disconnect_cb(self, client, userdata, rc):
        if not self.__is_silent:
            if rc == 0:
                logger.debug(f"{self.__NAME} : [{self.__id}] diconnected from broker with rc: {rc}")
            else:
                logger.debug(f"{self.__NAME} : [{self.__id}] unexpected disconnection from broker with rc: {rc}")


    # docs
    # --------------------------------------------------------------------------
    def __on_publish_cb(self, client: paho_mqtt_client, userdata, mid):
        if not self.__is_silent:
            pass #logger.trace(f"{self.__NAME} : [{self.__id}] published message with mid: {int(mid)}")

    # docs
    # --------------------------------------------------------------------------
    def __on_subscribe_cb(self, client, userdata, mid, granted_qos):
        if not self.__is_silent:
            logger.debug(f"{self.__NAME} : [{self.__id}] subscribe SUCCESS with mid: {mid} and granted qos: {granted_qos[0]}")

    # docs
    # --------------------------------------------------------------------------
    def __on_unsubscribe_cb(self, client, userdata, mid):
        if not self.__is_silent:
            logger.debug(f"{self.__NAME} : [{self.__id}] unsubscribe SUCCESS with mid: {mid}")


    def __init__(self, 
        client_id: str, 
        clean_session: bool, 
        be_silent: bool = False
    ):
        self.__NAME: str = "MQTT"
        self.__is_silent   = be_silent
        self.__id        = client_id
        self.__agent     = paho_mqtt_client.Client(
            client_id = client_id,
            clean_session = clean_session
        )



class Machine:
    
    class State(enum.Enum):
        RUNNING   = 0
        IDLE      = 1
        BREAKDOWN = 2
        SUSPEND   = 3

        @classmethod
        def has_value(cls, value):
            return value in cls._value2member_map_ 


    def get_operator_id(self):
        return self.__operator_id
    

    def set_operator_id(self, operator_id: int):
        if operator_id > 0:
            self.__operator_id = operator_id

    def set_operator_name(self, name: str):
        if len(name) > 0:
            self.__operator_name = name

    def get_operator_name(self) -> str:
        return self.__operator_name

    
    def get_operation_id(self):
        return self.__operation_id
    

    def set_operation_id(self, operation_id: int):
        if operation_id > 0:
            self.__operation_id = operation_id


    def set_operation_name(self, name: str):
        if len(name) > 0:
            self.__operation_name = name


    def get_operation_name(self):
        return self.__operation_name

    
    def get_product_id(self):
        return self.__product_id
    

    def set_product_id(self, product_id: int):
        if product_id > -1:
            self.__product_id = product_id


    def get_product_name(self) -> str:
        return self.__product_name
    

    def set_product_name(self, name: str) -> str:
        if len(name) > 0:
            self.__product_name = name

    
    def get_customer_name(self) -> str: 
        return self.__customer_name


    def set_customer_name(self, customer_name: str):
        if len(customer_name) > 0:
            self.__customer_name = customer_name


    def get_production_count(self) -> int:
        return self.__production_count
    

    def set_production_count(self, production_count: int):
        if production_count > -1:
            self.__production_count = production_count


    def get_cycle_time(self):
        return self.__production_count
    

    def set_cycle_time(self, cycle_time_ms: int):
        if cycle_time_ms > -1:
            self.__cycle_time_ms = cycle_time_ms
            self.__minimum_cycle_time_ms = max(cycle_time_ms - 500, 100)


    def get_breakdown_time(self):
        return self.__breakdown_time_ms
    

    def set_breakdown_time(self, breakdown_time_ms: int):
        if breakdown_time_ms > self.__cycle_time_ms:
            self.__breakdown_time_ms = breakdown_time_ms


    def get_state(self) -> State:
        return self.__state
    

    def set_state(self, state: State):
        self.__state = state


    def set_last_config_timestamp_ms(self, timestamp_ms: int):
        self.__last_config_timepoint_ms = timestamp_ms


    def get_last_config_timestamp_ms(self):
        return self.__last_config_timepoint_ms
    

    def get_last_production_delta_ms(self):
        return self.__last_production_delta_ms
    

    def get_last_production_timestamp_ms(self):
        return self.__last_update_timepoint_ms


    def set_last_production_timestamp_ms(self, timestamp_ms: int):
        if timestamp_ms >= 0:
            self.__last_update_timepoint_ms = timestamp_ms


    def update(self):
        if not all([
            self.__operator_id,
            self.__operation_id,
            self.__product_id,
            self.__cycle_time_ms,
            self.__breakdown_time_ms
        ]): 
            return
        
        if self.__last_update_timepoint_ms == 0:
            self.__last_update_timepoint_ms = get_current_time_ms()
            return
        
        timeout_point_ms    = self.__last_update_timepoint_ms + self.__future_production_delta_ms
        current_time_ms     = get_current_time_ms()
        production_delta_ms = current_time_ms - self.__last_update_timepoint_ms

        # basically only proceed if there is a production
        if current_time_ms < timeout_point_ms:
            return
        
        # if the machine is suspended or under breakdown, ignore the production
        if self.__state in [self.State.SUSPEND, self.State.BREAKDOWN]:
            return
        
        # if it wasn't under breakdown, but now exceeds breakdown
        # transition into breakdown and return by updating the breakdown causing delta
        if production_delta_ms >= self.__breakdown_time_ms:
            logger.debug(f"machine under breakdown because {production_delta_ms} & {self.__breakdown_time_ms}")
            self.__state = self.State.BREAKDOWN
            self.__last_production_delta = production_delta_ms
            self.__last_update_timepoint_ms = current_time_ms
            return

        elif production_delta_ms > self.__cycle_time_ms:
            self.__state = self.State.IDLE
        else:    
            self.__state = self.State.RUNNING
        
        self.__production_count += 1
        self.__last_production_delta_ms = production_delta_ms
        self.__last_update_timepoint_ms = current_time_ms
        self.__future_production_delta_ms = self.__compute_next_production_delta()

        # TODO : add simulation for BREAKDOWN and IDLE state transitions


    def __compute_next_production_delta(self):
        min_val = self.__minimum_cycle_time_ms
        max_val = self.__breakdown_time_ms
        skewpct = self.__production_delta_skew_pct

        if skewpct <= -1:  return min_val
        elif skewpct >= 1: return max_val
        
        mid_point  = (max_val - min_val) / 2
        skew_delta = (max_val - mid_point) * skewpct
        skew_point = mid_point + skew_delta
        return random.triangular(min_val, max_val, skew_point)


    # representative of working single-depth working memory
    def __init__(self, skew_pct: float):
        self.__state                      = self.State.SUSPEND
        self.__operator_id                = None
        self.__operator_name              = ""
        self.__operation_id               = None
        self.__operation_name             = ""
        self.__customer_name              = ""
        self.__production_count           = 0
        self.__product_id                 = None
        self.__product_name               = ""
        self.__cycle_time_ms              = -1
        self.__minimum_cycle_time_ms      = -1
        self.__breakdown_time_ms          = -1
        self.__last_production_delta_ms   = -1
        self.__last_update_timepoint_ms   = -1
        self.__last_config_timepoint_ms   = -1
        self.__future_production_delta_ms = 0
        self.__production_delta_skew_pct  = skew_pct




class App:

    def start(self) -> ERC:
        status = self.__process_command_line_args()
        
        if status == ERC.SUCCESS:
            status = self.__config_object.setup(self.__config_file)
        
        if status == ERC.SUCCESS:
            status = self.__setup_logging()
        
        if status == ERC.SUCCESS:
            logger.info(f"starting {self.__config_object.get_instance()} v{metadata.VERS}")
            status = self.__setup_core()

        if status == ERC.SUCCESS:
            status = self.__start_core()
        
        if status == ERC.SUCCESS:
            logger.info("running")
            self.__interrupt.wait()
            status = self.__stop_core()
        
        logger.info("stopped")
        return status


    def stop(self) -> ERC:
        logger.info("stopping")
        self.__interrupt.set()


    def __setup_core(self) -> ERC:
        status = self.__setup_mqtt()
        if status == ERC.SUCCESS:
            status = self.__setup_routines()
        return status


    def __start_core(self) -> ERC:
        status = self.__start_mqtt()
        if status == ERC.SUCCESS:
            status = self.__start_routines()
        return status


    def __stop_core(self) -> ERC:
        status = self.__stop_routines()
        if status == ERC.SUCCESS:
            status = self.__stop_mqtt()
        return status


    def __setup_routines(self) -> ERC:
        
        for machine_serial in self.__config_object.get_machine_index():
            if machine_serial not in self.__machines:
                self.__machines[machine_serial] = Machine(
                    skew_pct = self.__config_object.get_machine_skew_pct(
                        machine_serial
                    )
                )
                self.__rejection_set[machine_serial] = set()
                self.__rejection_queue[machine_serial] = queue.Queue()

            mqtt_config = self.__config_object.get_machine_mqtt_config(machine_serial)["config_req_sub"]

            self.__mqtt_clients[machine_serial].subscribe(
                topic    = mqtt_config["topic"],
                qos      = mqtt_config["qos"],
                callback = lambda client, userdata, message, serial = machine_serial:
                    self.__handle_config_request(serial, MQTT_Message(message))
            )

            # create a thread that keeps an eye on this machine
            self.__routines[machine_serial] = threading.Thread(
                target = self.__routine, 
                args   = [machine_serial]
            )

        return ERC.SUCCESS    


    def __start_routines(self) -> ERC:
        for routine in self.__routines.values():
            routine.start()
        return ERC.SUCCESS


    def __stop_routines(self) -> ERC:
        for routine in self.__routines.values():
            try:
                routine.join(timeout = 1)
            except Exception:
                pass # detach?
        return ERC.SUCCESS


    def __setup_mqtt(self) -> ERC:
        for machine_serial in self.__config_object.get_machine_index():
            config = self.__config_object.get_machine_mqtt_config(machine_serial)["connection"]
            if machine_serial not in self.__mqtt_clients:
                self.__mqtt_clients[machine_serial] = MQTT_Client(
                    client_id     = config["id"],
                    clean_session = config["is_clean"]
                )
                # need to connect during setup since following routine setup
                # subscribes to several topics that requires client to be connected
                self.__mqtt_clients[machine_serial].connect(
                    host        = config["host"],
                    port        = config["port"],
                    username    = config["username"],
                    password    = config["password"],
                    keepalive_s = config["keep_alive_s"]
                )

        return ERC.SUCCESS


    def __start_mqtt(self) -> ERC:
        return ERC.SUCCESS


    def __stop_mqtt(self) -> ERC:
        for client in self.__mqtt_clients.values():
            client.disconnect()
        return ERC.SUCCESS


    def __routine(self, 
        serial: str
    ) -> ERC:
        
        machine     = self.__machines[serial]          # reference
        mqtt_client = self.__mqtt_clients[serial]      # ..
        rejections  = self.__rejection_queue[serial]
        mqtt_config = self.__config_object.get_machine_mqtt_config(serial)["status_pub"]

        status_msg           = MQTT_Message()
        status_msg.topic     = mqtt_config["topic"]
        status_msg.retain    = mqtt_config["retain"]
        status_msg.qos       = mqtt_config["qos"]
        status_msg_last_hash = ""

        brkdwn_msg        = MQTT_Message()
        brkdwn_msg.topic  = self.__config_object.get_machine_mqtt_config(serial)["breakdown_reason_pub"]["topic"]
        brkdwn_msg.retain = self.__config_object.get_machine_mqtt_config(serial)["breakdown_reason_pub"]["retain"]
        brkdwn_msg.qos    = self.__config_object.get_machine_mqtt_config(serial)["breakdown_reason_pub"]["qos"]

        reject_msg        = MQTT_Message()
        reject_msg.topic  = self.__config_object.get_machine_mqtt_config(serial)["reject_pub"]["topic"]
        reject_msg.retain = self.__config_object.get_machine_mqtt_config(serial)["reject_pub"]["retain"]
        reject_msg.qos    = self.__config_object.get_machine_mqtt_config(serial)["reject_pub"]["qos"]

        while not self.__interrupt.is_set():
            machine.update()
            status_msg.payload = json.dumps({
	            "status"             : machine.get_state().value,
	            "product_id"         : machine.get_product_id(),
	            "operation_id"       : machine.get_operation_id(),
	            "production_count"   : machine.get_production_count(),
	            "operator_id"        : machine.get_operator_id(),
	            "last_cycle_time_ms" : machine.get_last_production_delta_ms(),
	            "last_config_ts_ms"  : machine.get_last_config_timestamp_ms(),
                "last_update_ts_ms"  : machine.get_last_production_timestamp_ms()
            })

            if mqtt_config["hash"]:
                current_payload_hash = hashlib.md5(status_msg.payload.encode()).hexdigest()
                if status_msg_last_hash != current_payload_hash:
                    mqtt_client.publish(status_msg)
                    status_msg_last_hash = current_payload_hash
            else:
                mqtt_client.publish(status_msg)

            try:
                rejection_package  = rejections.get(False)
                reject_msg.payload = json.dumps(rejection_package)
                mqtt_client.publish(reject_msg)
            except queue.Empty:
                pass

            if machine.get_state() == Machine.State.BREAKDOWN:
                if serial not in self.__breakdown_set:
                    brkdwn_msg.payload = json.dumps({
                        "operation_id"     : machine.get_operation_id(),
	                    "operator_id"      : machine.get_operator_id(),
	                    "product_id"       : machine.get_product_id(),
	                    "production_count" : machine.get_production_count(),
	                    "reason"           : random.choice(g_breakdown_reasons),
	                    "timestamp_ms"     : get_current_time_ms()
                    })
                    mqtt_client.publish(brkdwn_msg)
                    self.__breakdown_set.add(serial)

            if machine.get_state() != Machine.State.BREAKDOWN:
                if serial in self.__breakdown_set:
                    self.__breakdown_set.discard(serial)

            time.sleep(mqtt_config["freq_ms"] / 1000)


    def __handle_config_request(self, 
        machine_serial: str, 
        message: MQTT_Message
    ):
        status = ERC.SUCCESS
        remark = ""

        response = MQTT_Message()
        response_config = self.__config_object.get_machine_mqtt_config(machine_serial)["config_res_pub"]

        response.topic  = response_config["topic"]
        response.qos    = response_config["qos"]
        response.retain = response_config["retain"]

        # TODO - wrap the following in a try block
        request_body = json.loads(message.payload)
        request_type = int(request_body["request_id"][:2])

        match(request_type):
            case 1: status, remark = self.__handle_product_change_request(machine_serial, request_body)
            case 2: status, remark = self.__handle_operator_change_request(machine_serial, request_body)
            case 3: status, remark = self.__handle_state_change_request(machine_serial, request_body)
            case 4: status, remark = self.__handle_production_override_request(machine_serial, request_body)
            
            # temporary hack allowing rejections to come from server
            case 5: status, remark = self.__handle_rejection_request(machine_serial, request_body)
            case _:
                status = ERC.EDGE_CONFIG_UNKNOWN
                remark = f"unknown request type - {request_type} specified"

        response.payload = json.dumps({
            "request_id" : request_body["request_id"],
            "response"   : status.value,
            "remarks"    : remark
        })
        self.__mqtt_clients[machine_serial].publish(response)
        # TODO : add retry loop in confirmation publish


    def __handle_product_change_request(
        self,
        serial: str, 
        request: typing.Dict
    ) -> typing.Tuple[ERC, str]:
        
        status = ERC.SUCCESS
        remark = ""

        for required_param in [
            "product_id",
            "product_name",
            "product_serial",
            "product_cycle_time_ms",
            "product_breakdown_time_ms",
            "product_customer_name",
            "operation_id",
            "operation_name"
            # ..
        ]:
            if required_param not in request.keys():
                status = ERC.EDGE_CONFIG_INCOMPLETE
                remark = f"The request payload didn't have required parameter '{required_param}'"
                break

        # TODO : add setter invalidators and generate proper status code and remark
        if status == ERC.SUCCESS:
            self.__machines[serial].set_product_id(request["product_id"])
            self.__machines[serial].set_product_name(request["product_name"])
            self.__machines[serial].set_operation_id(request["operation_id"])
            self.__machines[serial].set_operation_name(request["operation_name"])
            self.__machines[serial].set_cycle_time(request["product_cycle_time_ms"])
            self.__machines[serial].set_breakdown_time(request["product_breakdown_time_ms"])
            self.__machines[serial].set_customer_name(request["product_customer_name"])
            self.__machines[serial].set_last_config_timestamp_ms(get_current_time_ms())
            logger.debug(f"MCIN : [{serial}] product changeover SUCCESS as request {json.dumps(request, indent = 4)}")

        return (status, remark)
    

    def __handle_operator_change_request(
        self, 
        serial: str,
        request: typing.Dict
    ) -> typing.Tuple[ERC, str]:
        
        status = ERC.SUCCESS
        remark = ""

        for required_param in [
            "operator_id",
            "operator_name"
            # ..
        ]:
            if required_param not in request.keys():
                status = ERC.EDGE_CONFIG_INCOMPLETE
                remark = f"The request payload didn't have required parameter '{required_param}'"
                break

        if status == ERC.SUCCESS:
            self.__machines[serial].set_operator_id(request["operator_id"])
            self.__machines[serial].set_operator_name(request["operator_name"])
            self.__machines[serial].set_last_config_timestamp_ms(get_current_time_ms())
            logger.debug(f"MCIN : [{serial}] operator changeover SUCCESS as request {json.dumps(request, indent = 4)}")

        return (status, remark)
    

    def __handle_state_change_request(
        self,
        serial: str,
        request: typing.Dict
    ) -> typing.Dict[ERC, str]:
        
        status = ERC.SUCCESS
        remark = ""

        for required_param in [
            "state_enum"
            # ..
        ]:
            if required_param not in request.keys():
                status = ERC.EDGE_CONFIG_INCOMPLETE
                remark = f"The request payload didn't have required parameter '{required_param}'"
                break

        if status == ERC.SUCCESS:
            
            changed_state = False
            current_state = self.__machines[serial].get_state()

            match(request["state_enum"]):
                case Machine.State.RUNNING.value:
                    if current_state != Machine.State.RUNNING:
                        self.__machines[serial].set_state(Machine.State.RUNNING)
                        # Resume should restart production timing from zero; otherwise
                        # the old update timestamp can force an immediate breakdown.
                        self.__machines[serial].set_last_production_timestamp_ms(0)
                        self.__machines[serial].set_last_config_timestamp_ms(get_current_time_ms())
                        changed_state = True
                    else:
                        remark = f"Machine {serial} already RUNNING"
                
                case Machine.State.IDLE.value:
                    status = ERC.EDGE_CONFIG_DENIED
                    remark = f"Machine {serial} cannot be set to IDLE manually"
                
                case Machine.State.SUSPEND.value:
                    if current_state != Machine.State.SUSPEND:
                        self.__machines[serial].set_state(Machine.State.SUSPEND)
                        self.__machines[serial].set_last_config_timestamp_ms(get_current_time_ms())
                        changed_state = True
                    else:
                        remark = f"Machine {serial} already SUSPENDED"

                case Machine.State.BREAKDOWN.value:
                    if current_state != Machine.State.BREAKDOWN:
                        self.__machines[serial].set_state(Machine.State.BREAKDOWN)
                        changed_state = True

            if changed_state:
                logger.debug(f"MCIN : {serial} state changed to {self.__machines[serial].get_state()}")

        return (status, remark)
    

    def __handle_production_override_request(
        self,
        serial: str,
    ) -> typing.Dict[ERC, str]:
        
        status = ERC.EDGE_CONFIG_DENIED
        remark = f"MCIN : {serial} production count override denied"
        return (status, remark)
    

    def __handle_rejection_request(
        self,
        serial: str,
        request: typing.Dict
    ) -> typing.Dict[ERC, str]:
        
        status = ERC.SUCCESS
        remark = ""

        if serial not in self.__machines:
            status = ERC.REJECT_DENIED
            remark = f"No machine found with {serial} in memory"

        if status == ERC.SUCCESS:
            current_state = self.__machines[serial].get_state()
            if current_state in [Machine.State.BREAKDOWN, Machine.State.SUSPEND]:
                status = ERC.REJECT_DENIED
                remark = f"Can't reject a product when machine {serial} is {current_state.name}"
        

        if status == ERC.SUCCESS:
            rejection_candidate = self.__machines[serial].get_production_count()
            if rejection_candidate == 0:
                status = ERC.REJECT_DENIED
                remark = f"Can't reject an empty produce. System counter is at 0 for machine {serial}"

        if status == ERC.SUCCESS:
            if rejection_candidate in self.__rejection_set[serial]:
                status = ERC.REJECT_DENIED
                remark = f"Production {rejection_candidate} on machine {serial} is already rejected"

        if status == ERC.SUCCESS:
            self.__rejection_queue[serial].put(
                {
                    "operation_id"     : self.__machines[serial].get_operation_id(),
	                "operator_id"      : self.__machines[serial].get_operator_id(),
	                "product_id"       : self.__machines[serial].get_product_id(),
	                "production_count" : self.__machines[serial].get_production_count(),
                    "reason"           : random.choice(g_reject_reasons),
	                "rejection_ts_ms"  : get_current_time_ms()
                }
            )
            self.__rejection_set[serial].add(rejection_candidate)

        return (status, remark)
        


    def __process_command_line_args(self) -> ERC:
        status = ERC.SUCCESS
        parser = argparse.ArgumentParser()

        parser.add_argument(
            "--config",
            type = str,
            help = "path to .TOML file with app configuration"
        )

        # argv[0] is the name of program and thus len(argv) is always 1
        # so, when argv[0] < 2, it means the passed cmdline input is complete
        if len(sys.argv) < 2:
            parser.print_help()
            status = ERC.FAILURE

        if status == ERC.SUCCESS:
            self.__config_file = parser.parse_args().config

        return status


    def __setup_logging(self) -> ERC:
        status = ERC.SUCCESS
        config = self.__config_object.get_log_config()

        # check if we want to setup logging, return immediately if not
        if config is None:
            return status
        
        log_fmt = logging.Formatter(
            datefmt = "%Y-%m-%d %H:%M:%S",
            fmt     = "%(asctime)s.%(msecs)03d [%(levelname).1s] : EDGE : %(message)s"
        )

        # setup root logger and add custom level
        logging.addLevelName(5, "TRACE")
        root_logger = logging.getLogger()
        root_logger.setLevel(logging.NOTSET)

        # setup console logger (if req.)
        if "stdout" in config:
            console_handler = logging.StreamHandler(sys.stdout)
            console_handler.setFormatter(log_fmt)

            level = config["stdout"]["level"]
            if level in [0, 1, 2, 3, 4, 5]:
                console_handler.setLevel(level * 10)
            else:
                print(f"EDGE : INVALID stdout.level = {level}. Defaulting to INFO")
                console_handler.setLevel(logging.INFO)

            root_logger.addHandler(console_handler)

        # setup file logger (if req.)
        if "fileout" in config:
            logdir = os.path.abspath(config["fileout"]["path"])
            loglvl = config["fileout"]["level"]

            if not os.path.exists(logdir):
                try:
                    os.makedirs(logdir)
                except Exception as e:
                    print(f"EDGE : log directory create failure at - {logdir} with error {e}")
                    status = ERC.EXCEPTION

            file_handler = logging.FileHandler(f"{logdir}/{metadata.NAME.lower()}.{self.__config_object.get_instance()}.log")
            file_handler.setFormatter(log_fmt)

            match loglvl:
                case 0 : file_handler.setLevel(5) # TRACE
                case 1 : file_handler.setLevel(logging.DEBUG)
                case 2 : file_handler.setLevel(logging.INFO)
                case 3 : file_handler.setLevel(logging.WARN)
                case 4 : file_handler.setLevel(logging.ERROR)
                case 5 : file_handler.setLevel(logging.CRITICAL)
                case _ :
                    file_handler.setLevel(logging.DEBUG)
                    print(f"EDGE : INVALID fileout.level = {loglvl}, defaulting DEBUG")

            root_logger.addHandler(file_handler)

        # else, no logging is done
        return status


    def __init__(self):
        self.__config_file   =  None
        self.__config_object = Configurator()
        self.__interrupt     = threading.Event()

        self.__mqtt_clients: typing.Dict[str, MQTT_Client]    = {}
        self.__machines: typing.Dict[str, Machine]            = {}
        self.__routines: typing.Dict[str, threading.Thread]   = {}
        self.__rejection_set: typing.Dict[str, typing.Set]    = {}
        self.__rejection_queue: typing.Dict[str, queue.Queue] = {}
        self.__breakdown_set: typing.Set                      = set()


def main():
    app = App()
    try:
        app.start()
    except KeyboardInterrupt:
        logger.debug(f"INTERRUPT RECEIVED, stopping ...")
        sys.exit()


main()

'''
'from(bucket:"my-bucket")\
|> range(start: -10m)\
|> filter(fn:(r) => r._measurement == "my_measurement")\
|> filter(fn:(r) => r.location == "Prague")\
|> filter(fn:(r) => r._field == "temperature")

machine_id,
controller_id,
product_id,
production_count,
last_cycle_time_ms
'''