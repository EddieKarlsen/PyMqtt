import json
import logging
import signal
import sys
import time

from threading import Lock, Event, Thread
from dataclasses import dataclass, asdict
from typing import Dict, Optional, List, Any
from awscrt import mqtt
from awsiot import mqtt_connection_builder
from awsiot import iotshadow
from awscrt.io import ClientBootstrap, DefaultHostResolver, EventLoopGroup
import paho.mqtt.client as paho



# Setup logging

LOG_FORMAT = '%(asctime)s - %(levelname)s - %(threadName)s - %(message)s'

logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    stream=sys.stdout  # Ensure logs go to standard output
)
logger = logging.getLogger(__name__)





# --- KONFIGURATION ---
LOCAL_MQTT_HOST = "localhost"
LOCAL_MQTT_PORT = 1883
AWS_ENDPOINT = "a2ceestp087v95-ats.iot.eu-central-1.amazonaws.com"
CERT = "certs/cert.pem.crt"
PRIVATE_KEY = "certs/private.pem.key"
CA = "certs/root-CA.crt"
CLIENT_ID = "pi_MqttGateway"
THING_NAME = "WarehouseGateway"  # Shadow name i AWS



# Standardkonfiguration
# NOTE: state_update_interval används inte i koden, men behålls för konsekvens.

DEFAULT_CONFIG = {
    "state_update_interval": 300,  # 5 minutes
    "critical_battery_threshold": 20,
    "critical_inventory_threshold": 10,
    "max_robots": 10,
    "debug_mode": False,
    "auto_reconnect": True,
    "heartbeat_interval": 60  # seconds
}





# --- DATAKLASSAR ---



@dataclass

class GatewayConfig:

    """Runtime konfiguration från Device Shadow"""

    state_update_interval: int = 300

    critical_battery_threshold: int = 20

    critical_inventory_threshold: int = 10

    max_robots: int = 10

    debug_mode: bool = False

    auto_reconnect: bool = True

    heartbeat_interval: int = 60

   

    def update_from_shadow(self, desired: Dict[str, Any]):

        """Uppdatera config från shadow desired state."""

        # Använder .get() för att undvika KeyError om 'config' nyckeln saknas

        config_data = desired.get('config', desired)

       

        for key, value in config_data.items():

            if hasattr(self, key):

                try:

                    old_value = getattr(self, key)

                    # Försök konvertera värdet till rätt typ (viktigt för t.ex. int/bool)

                    target_type = type(old_value)

                    converted_value = target_type(value)



                    if converted_value != old_value:

                        setattr(self, key, converted_value)

                        logger.info(f"Config updated: {key} = {converted_value} (was {old_value})")

                except ValueError:

                    logger.warning(f"Failed to convert config value for key '{key}'. Keeping old value.")





@dataclass

class RobotState:

    """Representerar en robots aktuella tillstånd."""

    robot_id: str

    mac_address: str

    current_position: Optional[str] = None

    battery_level: float = 100.0

    status: str = "idle"

    last_seen: float = 0





class GatewayState:

    """Hanterar trådsäker state-management för hela gatewayen."""

    def __init__(self):

        self.config = GatewayConfig()

        self.robots: Dict[str, RobotState] = {}

        self.warehouse_state: Optional[Dict[str, Any]] = None

        self.lock = Lock()

        self.shutdown_event = Event()

        self.statistics = {

            "uptime_start": time.time(),

            "messages_received": 0,

            "messages_sent_aws": 0,

            "messages_sent_local": 0,

            "errors": 0,

            "robots_registered": 0

        }

   

    def get_reported_state(self) -> dict:

        """Genererar reported state för shadow-uppdatering."""

        with self.lock:

            uptime = time.time() - self.statistics["uptime_start"]

           

            # Beräkna aktiva robotar (senast sedda inom 300 sekunder/5 min)

            active_robots_count = len([

                r for r in self.robots.values()

                if time.time() - r.last_seen < 300

            ])



            # Förbättrad hantering av warehouse_summary

            warehouse_summary = None

            if self.warehouse_state:

                warehouse_summary = {

                    "total_shelves": len(self.warehouse_state.get("shelves", {})),

                    "pending_orders": len(self.warehouse_state.get("orders_pending", []))

                }

           

            # Förbättrad robot-state utdata

            robot_reports = {

                robot_id: asdict(robot)

                for robot_id, robot in self.robots.items()

            }

            # Rensa upp robot-dicts för shadow (tar bort mac_address, last_seen)

            for report in robot_reports.values():

                report.pop('mac_address', None)

                report.pop('last_seen', None)

           

            return {

                "config": asdict(self.config),

                "statistics": {

                    **self.statistics,

                    "uptime_seconds": int(uptime),

                    "active_robots": active_robots_count

                },

                "robots": robot_reports,

                "warehouse_summary": warehouse_summary,

                "timestamp": time.time()

            }







## ☁️ Device Shadow Manager



class DeviceShadowManager:

    """Hanterar AWS IoT Device Shadow för gatewayen."""

   

    def __init__(self, mqtt_connection, thing_name: str, gateway_state: GatewayState):

        self.thing_name = thing_name

        self.gateway_state = gateway_state

        self.shadow_client = iotshadow.IotShadowClient(mqtt_connection)

        self.is_ready = False

        self._next_update_timestamp = time.time()

   

    def start(self):
        """Setup shadow subscriptions och hämta initial state."""
        logger.info(f"Setting up Device Shadow for {self.thing_name}")
        
        try:
            # Subscribe to delta
            # Ändrat: Nu hanterar vi (future, topic) tupeln
            delta_future, _ = self.shadow_client.subscribe_to_shadow_delta_updated_events(
                request=iotshadow.ShadowDeltaUpdatedSubscriptionRequest(thing_name=self.thing_name),
                qos=mqtt.QoS.AT_LEAST_ONCE,
                callback=self.on_shadow_delta_updated
            )
            delta_future.result() # Vänta på att subskriptionen lyckas
            logger.info("Subscribed to shadow delta.")
            
            # Subscribe to update responses (ACCEPTED)
            # Ändrat: Nu hanterar vi (future, topic) tupeln
            update_accepted_future, _ = self.shadow_client.subscribe_to_update_shadow_accepted(
                request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.thing_name),
                qos=mqtt.QoS.AT_LEAST_ONCE,
                callback=self.on_update_shadow_accepted
            )
            update_accepted_future.result()
            
            # Subscribe to update responses (REJECTED)
            # Ändrat: Nu hanterar vi (future, topic) tupeln
            update_rejected_future, _ = self.shadow_client.subscribe_to_update_shadow_rejected(
                request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.thing_name),
                qos=mqtt.QoS.AT_LEAST_ONCE,
                callback=self.on_update_shadow_rejected
            )
            update_rejected_future.result()
            logger.info("Subscribed to shadow update responses.")
            
            # Setup subscription för GetShadow-svar
            # Denna var redan korrekt, men behålls för tydlighet
            get_accepted_future, topic = self.shadow_client.subscribe_to_get_shadow_accepted(
                request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.thing_name),
                qos=mqtt.QoS.AT_LEAST_ONCE,
                callback=self.on_get_shadow_accepted
            )
            get_accepted_future.result()

            # Hämta initial shadow state (publicerar GET)
            self.get_shadow()
            
            self.is_ready = True
            
            # Starta periodisk uppdatering i en separat tråd
            Thread(target=self._periodic_shadow_update, name="ShadowUpdater", daemon=True).start()
            
        except Exception as e:
            logger.error(f"Failed to setup shadow: {e}")

   

    def get_shadow(self):

        """Hämta nuvarande shadow state från AWS."""

        try:

            self.shadow_client.publish_get_shadow(

                request=iotshadow.GetShadowRequest(thing_name=self.thing_name),

                qos=mqtt.QoS.AT_LEAST_ONCE

            ).result()

           

            logger.info("Requested current shadow state.")

           

        except Exception as e:

            logger.error(f"Failed to publish get shadow request: {e}")

   

    def on_get_shadow_accepted(self, response: iotshadow.GetShadowResponse):

        """Initial shadow state hämtad."""

        logger.info("Received shadow state from AWS.")

       

        if response.state and response.state.desired:

            # Applicera desired state

            self.gateway_state.config.update_from_shadow(response.state.desired)

       

        # Uppdatera reported state för att bekräfta state och skicka initial state.

        self.update_reported_state()

   

    def on_shadow_delta_updated(self, delta: iotshadow.ShadowDeltaUpdatedEvent):

        """AWS ändrade desired state. Applicera ändringar."""

        if delta.state and delta.state.get('config'):

            logger.info(f"Shadow delta received for config. State: {delta.state}")

           

            # Uppdatera gateway config med den nya 'desired' konfigurationen

            self.gateway_state.config.update_from_shadow(delta.state)

           

            # Bekräfta genom att uppdatera reported state

            self.update_reported_state()

   

    def update_reported_state(self):

        """Skicka gateway's aktuella state till shadow."""

        if not self.is_ready:

            return



        try:

            reported_state = self.gateway_state.get_reported_state()

           

            update_request = iotshadow.UpdateShadowRequest(

                thing_name=self.thing_name,

                state=iotshadow.ShadowState(

                    reported=reported_state

                )

            )

           

            self.shadow_client.publish_update_shadow(

                request=update_request,

                qos=mqtt.QoS.AT_LEAST_ONCE

            ).result(timeout=5) # Lägg till timeout för att undvika häng

           

            # Uppdatera tidstämpel för nästa uppdatering

            self._next_update_timestamp = time.time() + self.gateway_state.config.heartbeat_interval



            if self.gateway_state.config.debug_mode:

                logger.debug(f"Shadow updated: {json.dumps(reported_state, indent=2)}")

           

        except Exception as e:

            logger.error(f"Failed to publish shadow update: {e}")

   

    def on_update_shadow_accepted(self, response: iotshadow.UpdateShadowResponse):

        """Shadow update lyckades."""

        if self.gateway_state.config.debug_mode:

            logger.debug("Shadow update accepted.")

   

    def on_update_shadow_rejected(self, error: iotshadow.ErrorResponse):

        """Shadow update misslyckades."""

        logger.error(f"Shadow update rejected: {error.message}")

   

    def _periodic_shadow_update(self):

        """Uppdatera shadow periodiskt med gateway state."""

        while not self.gateway_state.shutdown_event.is_set():

            # Beräkna hur lång tid kvar det är till nästa uppdatering

            sleep_time = self._next_update_timestamp - time.time()



            if sleep_time > 0:

                self.gateway_state.shutdown_event.wait(sleep_time)

           

            # Kontrollera shutdown-flaggan igen efter väntetid

            if self.gateway_state.shutdown_event.is_set():

                break



            if self.is_ready:

                self.update_reported_state()







## 🤖 MQTT Gateway



class MQTTGateway:

    """Huvudklass för MQTT Gateway, hanterar anslutningar och meddelandelogik."""



    def __init__(self):

        self.state = GatewayState()

        self.local_client: Optional[paho.Client] = None

        self.aws_connection: Optional[mqtt.Connection] = None

        self.shadow_manager: Optional[DeviceShadowManager] = None

        self.local_connected = False

        self.aws_connected = False

   

    def setup_local_mqtt(self):

        """Setup local MQTT client med Paho MQTT v2.x API."""

        # Skapa client med paho v2.x API-version (viktigt för callbacks)

        logger.info("Local MQTT setup is currently disabled.")

        return

        self.local_client = paho.Client(

            client_id="ESP-Gateway",

            callback_api_version=paho.CallbackAPIVersion.VERSION2

        )



        # Tilldela callbacks

        self.local_client.on_connect = self._on_local_connect

        self.local_client.on_disconnect = self._on_local_disconnect

        self.local_client.on_message = self._on_local_message



        # Will message

        self.local_client.will_set(

            "gateway/status",

            json.dumps({"status": "offline", "timestamp": time.time()}),

            qos=1,

            retain=True

        )



        try:

            self.local_client.connect(LOCAL_MQTT_HOST, LOCAL_MQTT_PORT, keepalive=60)

            self.local_client.loop_start()

            logger.info("Local MQTT client started.")

        except Exception as e:

            logger.error(f"Failed to connect to local MQTT: {e}")

            raise

   

    def setup_aws_mqtt(self):

        """Setup AWS IoT Core connection med shadow support."""

        # Event loop group för shadow client

        event_loop_group = EventLoopGroup(1)

        host_resolver = DefaultHostResolver(event_loop_group)

        client_bootstrap = ClientBootstrap(event_loop_group, host_resolver)

       

        self.aws_connection = mqtt_connection_builder.mtls_from_path(

            endpoint=AWS_ENDPOINT,

            cert_filepath=CERT,

            pri_key_filepath=PRIVATE_KEY,

            ca_filepath=CA,

            client_bootstrap=client_bootstrap,

            client_id=CLIENT_ID,

            clean_session=False,

            keep_alive_secs=30,

            on_connection_interrupted=self._on_aws_interrupted,

            on_connection_resumed=self._on_aws_resumed

        )



        logger.info("Attempting connection to AWS IoT Core...")

       

        try:

            # Anslut och vänta på resultat

            connect_future = self.aws_connection.connect()

            connect_future.result()

            self.aws_connected = True

            logger.info("Connected to AWS IoT Core.")

           

            # Setup Device Shadow

            self.shadow_manager = DeviceShadowManager(

                self.aws_connection,

                THING_NAME,

                self.state

            )

            self.shadow_manager.start()

           

            # Subscribe to regular AWS MQTT topics

            self._subscribe_aws()

           

        except Exception as e:

            logger.error(f"Failed to connect to AWS: {e}")

            raise



    # --- LOCAL MQTT CALLBACKS (Paho v2.x) ---



    # FIX: Paho V2.x-callbacks har en annan signatur än de du använde.

    def _on_local_connect(self, client, userdata, flags, reason_code, properties):

        if reason_code == 0:

            logger.info("Connected to local MQTT broker.")

            self.local_connected = True



            topics = [

                ("robot/+/status", 1),

                ("robot/+/ack", 1),

                ("robot/+/error", 1),

                ("simulator/warehouse_update", 1),

                ("simulator/order_arrived", 1),

            ]

            client.subscribe(topics)



            client.publish(

                "gateway/status",

                json.dumps({"status": "online", "timestamp": time.time()}),

                qos=1,

                retain=True

            )

            logger.info("Subscribed to robot and simulator topics locally.")

        else:

            logger.error(f"Failed to connect to local MQTT: {reason_code}")

            self.local_connected = False

   

    def _on_local_disconnect(self, client, userdata, reason_code, properties):

        self.local_connected = False

        if reason_code != 0:

            logger.warning(f"Local MQTT disconnected. Reason code: {reason_code}")

   

    def _on_local_message(self, client, userdata, msg):

        """Handle messages från lokala nätverket (ESP32 och simulator)."""

        try:

            self.state.statistics["messages_received"] += 1



            topic = msg.topic

            # Ändrat: Använder en try/except för JSON-dekodning

            try:

                payload = json.loads(msg.payload.decode())

            except json.JSONDecodeError:

                logger.error(f"Invalid JSON payload on topic '{topic}': {msg.payload}")

                self.state.statistics["errors"] += 1

                return



            parts = topic.split('/')



            if parts[0] == "robot" and len(parts) >= 3:

                robot_id = parts[1]

                message_type = parts[2]



                # Registrera roboten om MAC-adress finns i payloaden

                if 'mac_address' in payload:

                    self.register_robot(robot_id, payload['mac_address'])



                if message_type == "status":

                    self._handle_robot_status(robot_id, payload)

                elif message_type == "ack":

                    self._handle_robot_ack(robot_id, payload)

                elif message_type == "error":

                    self._handle_robot_error(robot_id, payload)



            elif parts[0] == "simulator" and len(parts) >= 2:

                message_type = parts[1]



                if message_type == "warehouse_update":

                    self._handle_warehouse_update(payload)

                elif message_type == "order_arrived":

                    self._handle_order_arrived(payload)

           

            else:

                if self.state.config.debug_mode:

                     logger.debug(f"Unhandled local topic: {topic}")





        except Exception as e:

            logger.error(f"Error processing local message on topic '{msg.topic}': {e}", exc_info=self.state.config.debug_mode)

            self.state.statistics["errors"] += 1



    # --- AWS MQTT CALLBACKS (AWS CRT) ---



    def _on_aws_interrupted(self, connection, error, **kwargs):

        logger.warning(f"AWS connection interrupted: {error}")

        self.aws_connected = False

   

    def _on_aws_resumed(self, connection, return_code, session_present, **kwargs):

        logger.info("AWS connection resumed.")

        self.aws_connected = True

        # Återsubskribera på ämnen

        self._subscribe_aws()

       

        # Uppdatera shadow efter reconnect

        if self.shadow_manager:

            self.shadow_manager.update_reported_state()

   

    def _on_aws_message(self, topic, payload, dup, qos, retain, **kwargs):

        """Handle commands från AWS Lambda."""

        try:

            payload_str = payload.decode()

            command = json.loads(payload_str)

           

            parts = topic.split('/')

           

            if len(parts) == 3 and parts[2] == "command":

                robot_id = parts[1]

                self._handle_aws_robot_command(robot_id, command)

            elif topic == "lambda/task_assignment":

                self._handle_lambda_task_assignment(command)

           

        except Exception as e:

            logger.error(f"Error handling AWS message on topic '{topic}': {e}", exc_info=self.state.config.debug_mode)

   

    def _subscribe_aws(self):

        """Subscribe till AWS topics."""

        if not self.aws_connection:

            return



        try:

            topics = [

                ("robot/+/command", mqtt.QoS.AT_LEAST_ONCE),

                ("lambda/task_assignment", mqtt.QoS.AT_LEAST_ONCE),

            ]

           

            for topic, qos in topics:

                # Använd callback-metoden för on_aws_message

                subscribe_future, _ = self.aws_connection.subscribe(

                    topic=topic,

                    qos=qos,

                    callback=self._on_aws_message

                )

                subscribe_future.result()

           

            logger.info("Subscribed to AWS command topics.")

        except Exception as e:

            logger.error(f"Failed to subscribe to AWS: {e}")

   

    # --- INTERNA MEDDELANDEHANDLERS (Prefixade med _) ---

   

    def register_robot(self, robot_id: str, mac_address: str):

        """Register a new robot."""

        # Se till att endast registrera om max_robots inte överskrids

        with self.state.lock:

            if robot_id not in self.state.robots and len(self.state.robots) < self.state.config.max_robots:

                self.state.robots[robot_id] = RobotState(

                    robot_id=robot_id,

                    mac_address=mac_address,

                    last_seen=time.time()

                )

                self.state.statistics["robots_registered"] += 1

                logger.info(f"Robot {robot_id} ({mac_address}) registered.")

               

                # Update shadow med ny robot

                if self.shadow_manager:

                    self.shadow_manager.update_reported_state()

            elif robot_id in self.state.robots:

                # Uppdatera bara last_seen om den redan finns

                self.state.robots[robot_id].last_seen = time.time()

            elif len(self.state.robots) >= self.state.config.max_robots:

                logger.warning(f"Registration rejected for {robot_id}. Max robots ({self.state.config.max_robots}) reached.")

   

    def _handle_robot_status(self, robot_id: str, status: dict):

        """Robot status update."""

        with self.state.lock:

            if robot_id in self.state.robots:

                robot = self.state.robots[robot_id]

                robot.last_seen = time.time()

                # Använd .get() med defaultvärden för att undvika KeyError

                robot.battery_level = status.get('battery', robot.battery_level)

                robot.status = status.get('status', robot.status)

                robot.current_position = status.get('position', robot.current_position)

            else:

                # Ignorera status från okänd robot, den borde ha registrerats först.

                logger.warning(f"Status update from unknown robot ID: {robot_id}. Ignoring.")

                return

       

        # Check kritisk batterinivå

        battery = status.get('battery', 100)

        if battery < self.state.config.critical_battery_threshold:

            logger.warning(f"Robot {robot_id} battery critical: {battery}%")

       

        # Forward till AWS

        self._publish_to_aws(f"robot/{robot_id}/status", status)

   

    def _handle_robot_ack(self, robot_id: str, ack: dict):

        """Robot acknowledged command."""

        logger.info(f"[ROBOT {robot_id}] ACK received.")

        self._publish_to_aws(f"robot/{robot_id}/ack", ack)

   

    def _handle_robot_error(self, robot_id: str, error: dict):

        """Robot error occurred."""

        logger.error(f"[ROBOT {robot_id}] ERROR: {error.get('message', 'Unknown Error')}")

        self.state.statistics["errors"] += 1

        self._publish_to_aws(f"robot/{robot_id}/error", error)

   

    def _handle_warehouse_update(self, update: dict):

        """Warehouse state update from simulator."""

        self.state.warehouse_state = update

        logger.info("Warehouse state updated from simulator.")

       

        # Send till AWS Lambda

        self._publish_to_aws("warehouse/state", update)

       

        # Update shadow

        if self.shadow_manager:

            self.shadow_manager.update_reported_state()

   

    def _handle_order_arrived(self, order: dict):

        """New order arrived."""

        logger.info(f"Order arrived: {order.get('order_id', 'Unknown')}")

        self._publish_to_aws("warehouse/order_arrived", order)

   

    def _handle_aws_robot_command(self, robot_id: str, command: dict):

        """Command from AWS till robot."""

        logger.info(f"[AWS -> ROBOT {robot_id}] Command: {command.get('command_type', 'UNKNOWN')}")

       

        if self.local_connected:

            if robot_id in self.state.robots:

                # Skicka kommandot till den lokala roboten

                self.local_client.publish(

                    f"robot/{robot_id}/command",

                    json.dumps(command),

                    qos=1

                )

                self.state.statistics["messages_sent_local"] += 1

            else:

                logger.warning(f"Command ignored: Robot ID {robot_id} is not registered locally.")

   

    def _handle_lambda_task_assignment(self, assignment: dict):

        """Task assignment from RL algorithm."""

        robot_id = assignment.get('robot_id')

        if robot_id:

            logger.info(f"[LAMBDA -> ROBOT {robot_id}] Task: {assignment.get('task', 'UNKNOWN')}")

            # Återanvänd robot-kommando-hanteraren

            self._handle_aws_robot_command(robot_id, assignment)

        else:

             logger.warning("Lambda task assignment received without 'robot_id'. Ignoring.")

   

    def _publish_to_aws(self, topic: str, payload: dict):

        """Publish till AWS IoT Core."""

        if self.aws_connected and self.aws_connection:

            try:

                self.aws_connection.publish(

                    topic=topic,

                    payload=json.dumps(payload),

                    qos=mqtt.QoS.AT_LEAST_ONCE

                )

                self.state.statistics["messages_sent_aws"] += 1

            except Exception as e:

                logger.error(f"Failed to publish to AWS topic '{topic}': {e}")

                self.state.statistics["errors"] += 1

   

    # --- LIVSCYKEL ---

   

    def start(self):

        """Starta gatewayen."""

        logger.info("Starting MQTT Gateway with Device Shadow...")

        #self.setup_local_mqtt()

        self.setup_aws_mqtt()

        logger.info(f"Gateway running for Thing: {THING_NAME}")

   

    def stop(self):

        """Graceful shutdown."""

        logger.info("Shutting down gateway...")

        self.state.shutdown_event.set()

       

        # Skicka sista status till Shadow och Local

        self._send_shutdown_status()



        # Stäng Local MQTT

        if self.local_client:

            # Loop_stop MÅSTE ske innan disconnect för att undvika blockering

            self.local_client.loop_stop()

            self.local_client.disconnect()

           

        # Stäng AWS MQTT

        if self.aws_connection:

            try:

                disconnect_future = self.aws_connection.disconnect()

                disconnect_future.result(timeout=5)

            except Exception as e:

                logger.warning(f"Error during AWS disconnect: {e}")

       

        logger.info("Gateway stopped.")



    def _send_shutdown_status(self):

        """Skickar offline-status till Shadow och Local broker."""

       

        # 1. AWS Shadow Update (Status: shutting_down)

        if self.shadow_manager and self.shadow_manager.is_ready:

            try:

                reported_state = self.state.get_reported_state()

                reported_state["status"] = "shutting_down" # Lägg till en explicit status

               

                # Skicka en engångsuppdatering för att sätta statusen

                update_request = iotshadow.UpdateShadowRequest(

                    thing_name=THING_NAME,

                    state=iotshadow.ShadowState(reported=reported_state)

                )

               

                self.shadow_manager.shadow_client.publish_update_shadow(

                    request=update_request,

                    qos=mqtt.QoS.AT_LEAST_ONCE

                ).result(timeout=2) # Kort timeout för sista meddelandet

            except Exception:

                logger.warning("Failed to send final shadow update.")



        # 2. Local MQTT Last Will (Hantera av brokern via will_set), men skicka även en explicit.

        if self.local_client and self.local_connected:

            try:

                self.local_client.publish(

                    "gateway/status",

                    json.dumps({"status": "offline", "timestamp": time.time()}),

                    qos=1,

                    retain=True

                )

            except Exception:

                logger.warning("Failed to send final local status.")



# --- HUVUDFUNKTIONER ---



def main():

    gateway = MQTTGateway()

   

    def signal_handler(sig, frame):

        """Hanterar signaler för graceful shutdown."""

        logger.info("\nReceived shutdown signal. Stopping gateway...")

        gateway.stop()

        sys.exit(0)

   

    # Registrera signalhanterare

    signal.signal(signal.SIGINT, signal_handler)

    signal.signal(signal.SIGTERM, signal_handler)

   

    try:

        gateway.start()

       

        logger.info(f"""

        Gateway started. Thing: {THING_NAME}

        - AWS Endpoint: {AWS_ENDPOINT}

        - Local Broker: {LOCAL_MQTT_HOST}:{LOCAL_MQTT_PORT}

        - Heartbeat: Every {gateway.state.config.heartbeat_interval}s

        """)

       

        # Main thread blockerar och väntar på shutdown-event

        while not gateway.state.shutdown_event.is_set():

            gateway.state.shutdown_event.wait(1)

   

    except Exception as e:

        logger.error(f"FATAL ERROR in main execution: {e}", exc_info=True)

        gateway.stop()

        sys.exit(1)





if __name__ == "__main__":

    main()

