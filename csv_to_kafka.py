import pandas as pd
import json
from kafka import KafkaProducer
import time

# Load Kaggle CSV
df = pd.read_csv('creditcard.csv')

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Stream one row at a time (simulate real-time)
for idx, row in df.iterrows():
    tx = {
        'time': float(row['Time']),
        'amount': float(row['Amount']),
        'class': int(row['Class'])
        # add more fields as needed
    }
    producer.send('transactions', value=tx)
    print(f"Sent tx {idx}: {tx}")
    time.sleep(0.01)  # ~100 tx/sec; adjust for load

producer.flush()
