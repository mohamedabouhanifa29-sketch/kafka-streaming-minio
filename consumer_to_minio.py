import json
import time
from io import BytesIO
from kafka import KafkaConsumer
from minio import Minio

# --- CONFIGURATION ---
MINIO_ENDPOINT = "localhost:9002"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET_NAME = "real-time"

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "ventes_temps_reel"
BATCH_SIZE = 5

# --- INITIALISATION ---
client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

if not client.bucket_exists(BUCKET_NAME):
    print(f"Création du bucket : {BUCKET_NAME}")
    client.make_bucket(BUCKET_NAME)
else:
    print(f"Bucket '{BUCKET_NAME}' déjà existant.")

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='minio-sink-group'
)

print(f"Connecté à Kafka ({TOPIC_NAME}). En attente de messages...")

# --- BOUCLE PRINCIPALE ---
buffer = []
try:
    for message in consumer:
        data = message.value
        buffer.append(data)
        print(f"Message reçu : {data['produit']} - {data['prix']}€")

        if len(buffer) >= BATCH_SIZE:
            timestamp = int(time.time())
            filename = f"ventes_stream_{timestamp}.json"

            json_data = json.dumps(buffer, indent=2).encode('utf-8')
            data_stream = BytesIO(json_data)

            client.put_object(
                BUCKET_NAME,
                filename,
                data_stream,
                len(json_data),
                content_type="application/json"
            )
            print(f">>> Succès : {len(buffer)} messages sauvegardés dans {filename}")
            buffer = []

except KeyboardInterrupt:
    print("\nArrêt du consommateur...")
finally:
    consumer.close()