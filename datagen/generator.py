import time
import json
import random
import os
from kafka import KafkaProducer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
time.sleep(15) 

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensors = ["sensor_A", "sensor_B"]
order_ids = range(1000, 2000)

print("🚀 Generador Multimodal Iniciado")

while True:
    # 1. Eventos IoT (Temperatura/Presión)
    iot_event = {
        "sensor_id": random.choice(sensors),
        "temperature": random.uniform(20.0, 100.0),
        "pressure": random.uniform(1.0, 15.0),
        "timestamp": time.time(),
        "type": "iot_metric"
    }
    producer.send('sensor-data', iot_event)

    # 2. Eventos de Negocio (Order / Payment) - Para probar JOINS
    # 30% de probabilidad de generar evento de negocio
    if random.random() < 0.3:
        oid = str(random.choice(order_ids))
        
        # A veces creamos pedido
        if random.random() < 0.5:
            biz_event = {"sensor_id": "shop_1", "type": "order", "order_id": oid, "amount": random.uniform(20.0, 100.0), "timestamp": time.time()}
            print(f"📦 Nuevo Pedido: {oid}")
        # A veces pagamos (para que ocurra el Join)
        else:
            biz_event = {"sensor_id": "shop_1", "type": "payment", "order_id": oid, "status": "ok", "timestamp": time.time()}
            print(f"💳 Pago Recibido: {oid}")
            
        producer.send('sensor-data', biz_event)

    time.sleep(1)