import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer, Consumer
from confluent_kafka import KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

SERVER = "127.0.0.1:9092"
TEST_TOPIC = "gdelt-events-test"
PROJECT_TOPIC = "gdelt-events"
TOTAL = 100
RUN_ID = uuid.uuid4().hex

# 1. Connect to Kafka

print("\n[1] CONNECTING TO KAFKA")

admin = AdminClient({
    "bootstrap.servers": SERVER
})

metadata = admin.list_topics(timeout=15)

assert len(metadata.brokers) >= 1

print("[OK] Kafka broker connected.")

# 2. Create Kafka topics

print("\n[2] CREATING KAFKA TOPICS")

topics = [
    NewTopic(TEST_TOPIC, 2, 1),
    NewTopic(PROJECT_TOPIC, 2, 1)
]

futures = admin.create_topics(
    topics,
    request_timeout=20
)

for topic, future in futures.items():
    try:
        future.result(timeout=25)
        print("[CREATED]", topic)

    except KafkaException as error:
        if error.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            print("[EXISTS]", topic)
        else:
            raise

for topic in [TEST_TOPIC, PROJECT_TOPIC]:
    metadata = admin.list_topics(topic=topic, timeout=15)
    info = metadata.topics[topic]
    assert info.error is None
    assert len(info.partitions) == 2

print("[OK] Kafka topics verified.")

# 3. Generate synthetic events

print("\n[3] GENERATING TEST EVENTS")

countries = [
    "Pakistan", "China", "USA",
    "Germany", "Japan"
]

events = [
    {
        "event_id": i + 1,
        "run_id": RUN_ID,
        "country": countries[i % len(countries)],
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": "SYNTHETIC_TEST_DATA"
    }
    for i in range(TOTAL)
]

print("Generated records:", len(events))

# 4. Publish messages

print("\n[4] TESTING KAFKA PRODUCER")

producer = Producer({
    "bootstrap.servers": SERVER,
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 15000
})

delivery = {"success": 0, "failed": 0}


def delivery_callback(error, message):
    if error is None:
        delivery["success"] += 1
    else:
        delivery["failed"] += 1
        print("Delivery error:", error)


start = time.perf_counter()

for event in events:
    producer.produce(
        TEST_TOPIC,
        key=str(event["event_id"]),
        value=json.dumps(event),
        callback=delivery_callback
    )

    producer.poll(0)

pending = producer.flush(30)

producer_time = time.perf_counter() - start

assert pending == 0
assert delivery["success"] == TOTAL
assert delivery["failed"] == 0

print("Published:", delivery["success"])
print("Failed:", delivery["failed"])

# 5. Consume messages

print("\n[5] TESTING KAFKA CONSUMER")

consumer = Consumer({
    "bootstrap.servers": SERVER,
    "group.id": f"gdelt-test-{RUN_ID}",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe([TEST_TOPIC])

received = {}
duplicates = 0
deadline = time.monotonic() + 60

try:
    while (
        len(received) < TOTAL
        and time.monotonic() < deadline
    ):
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())

        event = json.loads(message.value())

        if event.get("run_id") != RUN_ID:
            continue

        event_id = event["event_id"]

        if event_id in received:
            duplicates += 1

        received[event_id] = event

        if len(received) % 20 == 0:
            print(f"Received: {len(received)}/{TOTAL}")

finally:
    consumer.close()

# 6. Validate data integrity

print("\n[6] VALIDATING DATA INTEGRITY")

expected = {
    event["event_id"]: event
    for event in events
}

missing = len(set(expected) - set(received))

delivery_rate = len(received) / TOTAL * 100

print("Expected records:", TOTAL)
print("Received records:", len(received))
print("Missing records:", missing)
print("Observed duplicates:", duplicates)
print("Delivery rate:", delivery_rate, "%")

assert received == expected
assert duplicates == 0

# 7. Save verification report

report = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "test_status": "PASSED",
    "test_topic": TEST_TOPIC,
    "project_topic": PROJECT_TOPIC,
    "generated_records": TOTAL,
    "published_records": delivery["success"],
    "received_records": len(received),
    "missing_records": missing,
    "observed_duplicates": duplicates,
    "delivery_rate_percent": delivery_rate,
    "producer_time_seconds": producer_time,
    "producer_throughput": TOTAL / producer_time
}

report_path = Path(
    "reports/kafka_verification_report.json"
)

report_path.parent.mkdir(
    parents=True,
    exist_ok=True
)

report_path.write_text(
    json.dumps(report, indent=4),
    encoding="utf-8"
)

print("\n[OK] Report saved:", report_path)

print("\n============================================")
print("SUCCESS: KAFKA MESSAGING VERIFIED")
print("============================================")
