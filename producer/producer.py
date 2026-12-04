import json, random, time, uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

while True:                      # ждём, пока Kafka поднимется
    try:
        p = KafkaProducer(bootstrap_servers="kafka:9092",
                          value_serializer=lambda v: json.dumps(v).encode())
        break
    except Exception:
        time.sleep(3)

last = None
while True:
    now = datetime.now(timezone.utc)
    r = random.random()
    if r < 0.80:   lag = 0                              # обычное событие
    elif r < 0.95: lag = random.randint(60, 300)        # опоздало на 1-5 мин (успеет до watermark)
    else:          lag = random.randint(1800, 2400)     # очень позднее (watermark отбросит)
    ev = {"event_id": str(uuid.uuid4()),
          "user_id": random.randint(1, 50),
          "amount": round(random.uniform(1, 500), 2),
          "event_time": (now - timedelta(seconds=lag)).strftime("%Y-%m-%d %H:%M:%S")}
    p.send("events", ev)
    if last and random.random() < 0.08:                 # дубль (at-least-once доставка)
        p.send("events", last)
    last = ev
    time.sleep(0.2)
