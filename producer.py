import json

import uuid
from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
'''producer is accessable at this port 
and this is the value for bootstrap servers'''

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f'Message delivery failed: {err}')
    else:
        print(f"Delivered {msg.value().decode("utf-8")}")
        print(dir(msg))
        print(f"Delivered to {msg.topic()} : partition : {msg.partition()} on {msg.offset()}")

order = {
    "order_id":str(uuid.uuid4()),
    "user":"bob",
    "item":"alfaham",
    "quantity": 2
}

value = json.dumps(order).encode("utf-8")

producer.produce(topic="orders",
                 value=value,
                 callback = delivery_report
                 )

producer.flush()