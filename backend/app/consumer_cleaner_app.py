import os, time, re
import orjson
from confluent_kafka import KafkaError
from confluent_kafka.cimpl import KafkaException
from .common import mk_consumer, mk_producer, wait_for_topic


_DIGIT_RE = re.compile(r"\d")

def delivery(err, msg):
    if err is not None:
        print("DELIVERY_ERR:", err)
        
def is_technical(d: dict) -> bool:
    sc = d.get("stock_code")
    if sc is None:
        return True
    sc = str(sc).strip()
    if not sc:
        return True
    return _DIGIT_RE.search(sc) is None

def main():
    topic_in = os.environ["TOPIC_IN"]
    topic_out = os.environ["TOPIC_OUT"]
    group_id = os.getenv("GROUP_ID", "cleaner-v1")

    wait_for_topic(topic_in)
    wait_for_topic(topic_out)

    c = mk_consumer(group_id)
    p = mk_producer()

    c.subscribe([topic_in])

    while True:
        msg = c.poll(1.0)
        if msg is None:
            p.poll(0)
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("CONSUME_ERR:", msg.error())
            continue

        try:
            d = orjson.loads(msg.value())
            
            if float(d.get("unit_price", 0)) <= 0:
                continue
            
            # Фильтр из нашей EDA
            if is_technical(d):
                continue
            
            out = orjson.dumps(d)

            while True:
                try:
                    p.produce(topic_out, value=out, on_delivery=delivery)
                    break
                except BufferError:
                    p.poll(0.5)

            p.poll(0)

        except Exception:
            continue

if __name__ == "__main__":
    main()