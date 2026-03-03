import os, time
from dataclasses import dataclass
from typing import Optional
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient

@dataclass(frozen=True)
class Cfg:
    bootstrap: str = os.getenv("BOOTSTRAP", "kafka-1:9092")
    topic_in: Optional[str] = os.getenv("TOPIC_IN")
    topic_out: Optional[str] = os.getenv("TOPIC_OUT")
    group_id: str = os.getenv("GROUP_ID", "group-1")

def mk_producer():
    acks = os.getenv("PRODUCER_ACKS", "all")
    return Producer({
        "bootstrap.servers": os.getenv("BOOTSTRAP", "kafka-1:9092"),
        "acks": acks,
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": "lz4",
    })

def mk_consumer(group_id: str):
    return Consumer({
        "bootstrap.servers": os.getenv("BOOTSTRAP", "kafka-1:9092"),
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "fetch.wait.max.ms": 100,
    })
    
def wait_for_topic(topic: str, timeout: int = 180):
    bootstrap = os.getenv("BOOTSTRAP", "kafka-1:9092")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    deadline = time.time() + timeout
    last = None

    while time.time() < deadline:
        try:
            md = admin.list_topics(timeout=5)
            t = md.topics.get(topic)
            if t is not None and t.error is None:
                return
            last = getattr(t, "error", None)
        except Exception as e:
            last = e
        time.sleep(2)

    raise RuntimeError(f"Topic not ready: {topic}. last={last}")