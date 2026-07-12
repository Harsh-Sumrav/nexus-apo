import json
import redis
import math
from confluent_kafka import Consumer, KafkaError
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

# --- Enterprise Infrastructure Coordinates ---
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
TELEMETRY_TOPIC = 'nexus_telemetry_v2'

# Initialize Redis
try:
    r_client = redis.Redis(host='nexus_redis', port=6379, password='nexussecurepassword123', decode_responses=True)
    r_client.ping()
    print("✅ Redis Cache Connected Successfully.")
except Exception as e:
    print(f"❌ Redis Connection Failed: {e}")

# Initialize InfluxDB
influx_url = "http://influxdb:8086"
influx_token = "nexus_enterprise_super_secret_token_123"
influx_org = "nexus_enterprise"
influx_bucket = "fleet_telemetry"

try:
    influx_client = InfluxDBClient(url=influx_url, token=influx_token, org=influx_org)
    write_api = influx_client.write_api(write_options=SYNCHRONOUS)
    print("✅ InfluxDB Time-Series Engine Initialized.")
except Exception as e:
    print(f"⚠️ InfluxDB Init Warning: {e}")

# Configure Kafka Consumer
consumer_config = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': 'nexus_processor_group',
    'auto.offset.reset': 'latest',
    'enable.auto.commit': True
}
consumer = Consumer(consumer_config)
consumer.subscribe([TELEMETRY_TOPIC])

CROP_BIO_PROFILES = {
    "Tomato": {"Ea": 55000, "A": 2.5e7, "optimal_temp_c": 12.0},
    "Spinach": {"Ea": 65000, "A": 8.0e8, "optimal_temp_c": 2.0},
    "Onion": {"Ea": 50000, "A": 1.5e6, "optimal_temp_c": 5.0}
}
R = 8.314 

def calculate_arrhenius_spoilage_rate(crop_type, ambient_temp_c, humidity_pct):
    profile = CROP_BIO_PROFILES.get(crop_type, {"Ea": 50000, "A": 1.0e7, "optimal_temp_c": 5.0})
    T_kelvin = ambient_temp_c + 273.15
    try:
        kinetic_rate = profile["A"] * math.exp(-profile["Ea"] / (R * T_kelvin))
    except OverflowError:
        kinetic_rate = 1.0
    humidity_penalty = 1.0 + (abs(humidity_pct - 85.0) / 100.0)
    wdi_index = round(min(1.0, kinetic_rate * humidity_penalty * 10), 4)
    return wdi_index

def process_stream():
    print("🧠 Nexus APO Biokinetics Stream Processor Active...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error(): continue

            # 1. Decode Payload
            payload = json.loads(msg.value().decode('utf-8'))
            
            batch_id = payload.get("batch_id", "UNKNOWN")
            crop = payload.get("crop", "Unknown")
            temp = payload.get("temp", 25.0)
            lat = payload.get("lat", 0.0)
            lng = payload.get("lng", 0.0)
            humidity = payload.get("humidity", 85.0)
            speed_kmh = payload.get("speed_kmh", 60.0)
            delay_mins = payload.get("delay_mins", 0)
            market_demand_score = payload.get("market_demand_score", 0.0) # Extract from producer
            
            # 2. Compute degradation
            wdi = calculate_arrhenius_spoilage_rate(crop, temp, humidity)
            
            # 3. Cache state in Redis
            redis_payload = {
                "batch_id": batch_id,
                "crop": crop,
                "temp": temp,
                "humidity": humidity,
                "delay_mins": delay_mins,
                "speed_kmh": speed_kmh,
                "wdi": wdi,
                "lat": lat,
                "lng": lng,
                "market_demand_score": market_demand_score # ADDED FOR UI
            }
            
            r_client.hset(f"vehicle:{batch_id}", mapping=redis_payload)
            r_client.expire(f"vehicle:{batch_id}", 300)

            # 4. Persist to InfluxDB
            point = Point("biokinetic_telemetry") \
                .tag("batch_id", batch_id) \
                .tag("crop_type", crop) \
                .field("temperature", temp) \
                .field("wdi_index", wdi) \
                .field("market_demand", market_demand_score)
            
            write_api.write(bucket=influx_bucket, org=influx_org, record=point)

            status_alert = "🚨 SPOILAGE RISK" if wdi > 0.5 else "✅ STABLE"
            print(f"📥 Consumed [{batch_id}] | Temp: {temp}°C | Market Pressure: {market_demand_score} | {status_alert}")

    except KeyboardInterrupt:
        print("\n🛑 Shutting down...")
    finally:
        consumer.close()

if __name__ == "__main__":
    process_stream()