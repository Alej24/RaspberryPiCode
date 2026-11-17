import os
from paho.mqtt import client as mqtt_client
import json
import random
import time
from supabase import create_client, Client, ClientOptions
from dotenv import load_dotenv
from datetime import datetime, timezone

load_dotenv()

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "livestock/water"
MQTT_STATUS_TOPIC = "livestock/status"
MQTT_USERNAME = "pi-water-user"
MQTT_PASSWORD = "b1zim>WZ*-@B"

client_id = f'subscribe-water-mqtt-{random.randint(0, 10000)}'

supabase: Client = create_client(
    os.environ.get("SUPABASE_URL"),
    os.environ.get("SUPABASE_PUBLISHABLE_KEY"),
    options=ClientOptions(
        headers={
            "pi_auth_key": "spBnf#Uw_,@=25."
        }
    )
)

def connect_mqtt():
    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:        
            client.subscribe(MQTT_TOPIC, qos=1)
            
            print(f"Connected to MQTT Broker, subscribed to {MQTT_TOPIC}")
        else:
            print(f"Failed to connect, return code {reason_code}")
            
    client = mqtt_client.Client(
        client_id=client_id,
        callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
    )
    
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        
    client.on_connect = on_connect
        
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive = 60)
        
    return client

def on_message(client, userdata, msg):
    try:
        data = msg.payload.decode("utf-8")

        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            publish_status_message(client, "Error", "JSON is not valid.")
            print("JSON is not valid")
            return

#       Checks if the json contains the right id that will allow the pi to send the data to the tables 
        if data.get('controller_id') == '12345':
            s_id = str(data.get('station_id'))
            m_id = int(data.get('measurement_id'))
            measurement = int(data.get('measurement'))
            battery = float(data.get('battery'))
            time = str(data.get('t'))
            
            error = None

#           Formats the timestamp from the json so that it gets sent to the right column on the table 
            try:
                dtime = datetime.strptime(time, "%Y-%m-%d %H:%M:%S")
                utc_dtime = dtime.replace(tzinfo=timezone.utc)
                t_stamp = utc_dtime.isoformat()
            except Exception as e:
                publish_status_message(client, "Error", "Timestamp was formatted incorrectly.")
                print("The timestamp was formatted incorrectly on the json:", repr(e))
                return

#           Sends the data to the right columns on the measurement_history table
            try:
                supabase.table('measurement_history').insert({"measurement_id":f"{m_id:07d}", "station_id":s_id, "measurement":measurement, "battery":battery, "time":t_stamp}).execute()
            except Exception as e:
                print("Error writing on measurement_history table: ", repr(e))
                
#           Sends the data to the right column and row on the stations table
            try:
                supabase.table('stations').update({"battery_life":battery}).eq("station_id",s_id).execute()
            except Exception as e:
                print("Error writing on stations table: ", repr(e))
                        
            if error == None:
                print("Success")
            else:
                print("Status: Bad Request - The data could not be written on tables.")
        else:
            publish_status_message(client, "Error", "Controller_id was incorrect or missing.")
            print("Status: Unauthorized - controller_id was incorrect or missing.")
    except json.JSONDecodeError as e:
        print("Status: Bad Request - Request is not json or is written incorrectly: ", repr(e))

    except Exception as e:
        print("Error processing MQTT msg: ", repr(e))
        
def subscribe(client: mqtt_client.Client):
    client.subscribe(MQTT_TOPIC)
    
    client.on_message = on_message
    
def publish_status_message(client, status, status_message):
    cur_status = {"status": status, "message": status_message}
    
    try:
        result = client.publish(MQTT_STATUS_TOPIC, json.dumps(cur_status), qos=1)
    except Exception as e:
        print(f"MQTT status publishing error: {e}")
    
    print(result.rc)
    
def run():
    client = connect_mqtt()
    
    subscribe(client)
    
    client.loop_forever()
    
if __name__ == '__main__':
    run()

