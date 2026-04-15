import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

produits = ["Smartphone", "Tablette", "Casque", "Chargeur"]

print("Début de l'envoi des messages streaming...")
try:
    while True:
        data = {
            "produit": random.choice(produits),
            "prix": round(random.uniform(10.0, 1000.0), 2),
            "timestamp": time.time()
        }
        producer.send('ventes_temps_reel', value=data)
        print(f"Envoyé : {data}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Arrêt du producteur.")