import json
import paho.mqtt.client as mqtt
from simulator_binding import move_robot  # pybind11 / ctypes

def on_robot_message(client, userdata, msg):
    payload = json.loads(msg.payload)
    mac = payload['macId']
    event = payload['event']
    if event == 'ack':
        move_robot(mac, payload['from'], payload['to'])
        print(f"Robot {mac} started task {payload['taskID']}")
    elif event == 'complete':
        print(f"Robot {mac} completed task {payload['taskID']}")
    # här kan du logga till DynamoDB / InfluxDB via boto3

client = mqtt.Client()
client.connect("localhost", 1883)
client.subscribe("robots/#")
client.on_message = on_robot_message
client.loop_start()