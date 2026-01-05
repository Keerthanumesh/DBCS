
import json, random, uuid, datetime
from google.cloud import pubsub_v1

project_id = "your-gcp-project"
topic_id = "trades-topic"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

def generate_trade():
    today = datetime.date.today()
    maturity = today + datetime.timedelta(days=random.randint(-5, 30))
    return {
        "trade_id": str(uuid.uuid4()),
        "version": random.randint(1, 3),
        "symbol": random.choice(["AAPL", "GOOG", "MSFT"]),
        "quantity": random.randint(1, 1000),
        "price": round(random.uniform(10, 500), 2),
        "maturity_date": maturity.isoformat(),
        "event_time": datetime.datetime.utcnow().isoformat()
    }

for _ in range(10):
    trade = generate_trade()
    publisher.publish(topic_path, json.dumps(trade).encode("utf-8"))
    print("Published:", trade)
