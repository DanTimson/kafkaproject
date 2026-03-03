import os, gzip, time, random
import orjson
from confluent_kafka import KafkaException
from .common import mk_producer

def main():
    inp = os.environ["INPUT_GZ"]
    topic = os.environ["TOPIC_OUT"]
    sleep_mode = os.getenv("SLEEP_MODE", "random")
    sleep_ms = int(os.getenv("SLEEP_MS", "20"))

    p = mk_producer()

    def delivery(err, msg):
        if err is not None:
            print("DELIVERY_ERR:", err)
        else:
            print("DELIVERED:", msg.topic(), msg.partition(), msg.offset())

    sent = 0
    t0 = time.time()

    with gzip.open(inp, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            payload = line.encode("utf-8")

            p.produce(topic, value=payload, on_delivery=delivery)
            sent += 1

            if sent % 5000 == 0:
                p.poll(0)
                dt = time.time() - t0
                print(f"sent={sent} rate={sent/max(dt,1e-6):.1f}/s")

            if sleep_mode == "static":
                time.sleep(sleep_ms / 1000.0)
            elif sleep_mode == "random":
                time.sleep(random.randint(0, sleep_ms) / 1000.0)

    p.flush(30)
    print("done. sent=", sent)
    

if __name__ == "__main__":
    main()