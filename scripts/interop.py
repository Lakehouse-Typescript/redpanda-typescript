import sys
import time
from confluent_kafka import Producer, Consumer, TopicPartition, libversion
from confluent_kafka.admin import AdminClient, NewTopic

topic = "python-orders"
address = {"bootstrap.servers": sys.argv[1]}
print("librdkafka", libversion()[0], flush=True)
admin = AdminClient(address)
admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=10)
acknowledged = []


def ack(error, message):
    assert error is None, error
    acknowledged.append(message.offset())


producer = Producer({**address, "enable.idempotence": True, "compression.type": "snappy"})
for i in range(1000):
    producer.produce(topic, key="order", value=str(i), on_delivery=ack)
assert producer.flush(15) == 0
assert acknowledged == list(range(1000)), acknowledged[:10]
print("Python producer confirmed", len(acknowledged), flush=True)
consumer = Consumer({**address, "group.id": "py-orders", "auto.offset.reset": "earliest",
                     "enable.auto.commit": False, "session.timeout.ms": 6000})
try:
    consumer.subscribe([topic])
    expected = 0
    deadline = time.monotonic() + 15
    while expected < 1000 and time.monotonic() < deadline:
        msg = consumer.poll(0.5)
        if msg is not None:
            assert not msg.error(), msg.error()
            assert msg.offset() == expected and msg.value() == str(expected).encode()
            expected += 1
    assert expected == 1000, expected
    consumer.commit(asynchronous=False)
    assert consumer.committed([TopicPartition(topic, 0)], timeout=5)[0].offset == expected
    print("Python consumer committed", expected)
finally:
    consumer.close()
