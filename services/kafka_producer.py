import json
import time
import random
import math
import requests
from kafka import KafkaProducer
from datetime import datetime
from market_optimizer import optimizer # Phase B: Import Market Intelligence

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'nexus_telemetry_v2'

# Biological Constants
PRODUCE_SPECS = {
    "Tomato": {"opt_temp": 12.0, "opt_hum": 90.0, "base_decay": 0.015},
    "Spinach": {"opt_temp": 0.0, "opt_hum": 95.0, "base_decay": 0.030},
    "Onion": {"opt_temp": 5.0, "opt_hum": 70.0, "base_decay": 0.005}
}

FLEET_ROUTES = {
    "BATCH_Route_BLR_02": {"crop": "Spinach", "start": {"lat": 13.1360, "lng": 78.1291}, "end": {"lat": 12.9716, "lng": 77.5946}, "progress": 0.0, "base_speed": 65.0, "age_hours": 12, "market": "Bengaluru"},
    "BATCH_Route_DEL_04": {"crop": "Tomato", "start": {"lat": 28.9931, "lng": 77.0151}, "end": {"lat": 28.6139, "lng": 77.2090}, "progress": 0.0, "base_speed": 40.0, "age_hours": 36, "market": "Delhi"},
    "BATCH_Route_BOM_03": {"crop": "Onion", "start": {"lat": 19.9975, "lng": 73.7898}, "end": {"lat": 19.0760, "lng": 72.8777}, "progress": 0.0, "base_speed": 55.0, "age_hours": 48, "market": "Mumbai"}
}

def get_live_weather(lat, lng):
    try:
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lng}&current=temperature_2m,relative_humidity_2m"
        response = requests.get(url, timeout=5).json()
        return response['current']['temperature_2m'], response['current']['relative_humidity_2m']
    except: return 25.0, 80.0

def calculate_wdi(crop, current_temp, age_hours):
    specs = PRODUCE_SPECS[crop]
    decay_multiplier = math.exp(0.1 * max(0, current_temp - specs['opt_temp']))
    return min(1.0, max(0.0, (specs['base_decay'] * age_hours * decay_multiplier) / 100))

print("🟢 NEXUS APO: Market & Weather Intelligence Fused...")

try:
    while True:
        for batch_id, data in FLEET_ROUTES.items():
            data["progress"] += 0.01
            if data["progress"] > 1.0: data["progress"] = 0.0 
            
            lat = data["start"]["lat"] + (data["end"]["lat"] - data["start"]["lat"]) * data["progress"]
            lng = data["start"]["lng"] + (data["end"]["lng"] - data["start"]["lng"]) * data["progress"]
            
            temp, hum = get_live_weather(lat, lng)
            wdi = calculate_wdi(data["crop"], temp, data["age_hours"] + 0.1)

            payload = {
                "batch_id": batch_id,
                "lat": lat, "lng": lng,
                "crop": data["crop"],
                "temp": round(temp, 2),
                "wdi": wdi,
                "market_demand_score": optimizer.get_market_pressure(data["crop"], data["market"])
            }
            producer.send(TOPIC_NAME, payload)
        
        producer.flush()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Telemetry + Market Intelligence Broadcasted.")
        time.sleep(2)
except KeyboardInterrupt:
    producer.close()