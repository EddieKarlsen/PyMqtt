from awscrt import mqtt
from awsiot import mqtt_connection_builder
import time
import logging

logging.basicConfig(level=logging.DEBUG)
ENDPOINT = "a2ceestp087v95-ats.iot.eu-central-1.amazonaws.com"  # din endpoint
CLIENT_ID = "RobotGateway"
THING_NAME = "WarehouseGateway"
CERT = r"C:\Users\Eddie\source\repos\Warehouse\PyMqtt\certs\cert.pem.crt"
PRIVATE_KEY = r"C:\Users\Eddie\source\repos\Warehouse\PyMqtt\certs\private.pem.key"
CA = r"C:\Users\Eddie\source\repos\Warehouse\PyMqtt\certs\root-CA.crt"

mqtt_connection = mqtt_connection_builder.mtls_from_path(
    endpoint=ENDPOINT,
    cert_filepath=CERT,
    pri_key_filepath=PRIVATE_KEY,
    ca_filepath=CA,
    client_id=CLIENT_ID,
    clean_session=True,
    keep_alive_secs=30
)

def on_message(topic, payload, dup, qos, retain, **kwargs):
    print(f"[MSG] {topic} → {payload.decode()}")

print("Connecting...")
mqtt_connection.connect().result()
print("Connected!")

topic = "robot/+/command"   # <-- välj topic här!
mqtt_connection.subscribe(topic, qos=mqtt.QoS.AT_LEAST_ONCE, callback=on_message)
print(f"Listening on: {topic}")

while True:
    time.sleep(1)
