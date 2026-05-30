import json
import time
import random
from datetime import datetime, timedelta
from confluent_kafka import Producer

# producer configuration
producer_config = {
  "bootstrap.servers": "localhost:9092"
}

# create producer, define topic & last_event
producer = Producer(producer_config)
topic = "transactions"

def delivery_report(err, msg):
  if err is not None:
    print(f"Delivery failed for event: {msg.value().decode('utf-8')}, error: {err}")
  else:
    print(f"Event delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

last_event = None

# function to generate events based on type
def generate_event(event_type):
  global last_event
  
  user_id = f"U{random.randint(10000, 99999)}"
  amount = random.randint(1, 10000000)
  timestamp = datetime.utcnow()
  source = random.choice(["mobile", "web", "pos"])
  
  if event_type == "invalid_amount":
    amount = -100
  elif event_type == "invalid_timestamp":
    timestamp = "wrong-time-format"
  elif event_type == "late_event":
    timestamp = timestamp - timedelta(minutes=4)
  elif event_type == "invalid_source":
    source = "unknown"
  elif event_type == "duplicate_event":
    if last_event is not None:
      return last_event
  
  if isinstance(timestamp, datetime):
    timestamp_str = timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
  else:
    timestamp_str = timestamp
  
  event = {
    "user_id": user_id,
    "amount": amount,
    "timestamp": timestamp_str,
    "source": source
  }
  
  last_event = event
  return event

print("Starting event delivery...\n")

count = 0
try:
  while True:
    count += 1
    
    if count % 7 == 0:
      event = generate_event("invalid_amount")
      print(f"[INVALID_AMOUNT] Delivering event with invalid amount: {event}")
    elif count % 11 == 0:
      event = generate_event("invalid_timestamp")
      print(f"[INVALID_TIMESTAMP] Delivering event with invalid timestamp: {event}")
    elif count % 13 == 0:
      event = generate_event("duplicate_event")
      print(f"[DUPLICATE] Delivering duplicate event: {event}")
    elif count % 15 == 0:
      event = generate_event("late_event")
      print(f"[LATE] Delivering late event: {event}")
    elif count % 19 == 0:
      event = generate_event("invalid_source")
      print(f"[INVALID_SOURCE] Delivering event with invalid source: {event}")
    else:
      event = generate_event("valid_event")
      print(f"[VALID] Delivering valid event: {event}")
    
    producer.produce(topic, json.dumps(event).encode("utf-8"), callback=delivery_report)
    
    producer.poll(0)
    time.sleep(random.uniform(1.0, 2.0))
    
except KeyboardInterrupt:
  print("\nDelivery was stopped manually.")

finally:
  producer.flush()