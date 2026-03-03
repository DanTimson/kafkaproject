import os, time, sqlite3, math
import orjson
from confluent_kafka import KafkaError
from confluent_kafka.cimpl import KafkaException
from .common import mk_consumer, mk_producer, wait_for_topic

Z_TH = float(os.getenv("Z_TH", "4.0"))
WARMUP_N = int(os.getenv("WARMUP_N", "200"))

class Welford:
    __slots__ = ("n", "mean", "m2")
    def __init__(self):
        self.n = 0
        self.mean = 0.0
        self.m2 = 0.0

    def update(self, x: float):
        self.n += 1
        delta = x - self.mean
        self.mean += delta / self.n
        delta2 = x - self.mean
        self.m2 += delta * delta2

    @property
    def var(self) -> float:
        return self.m2 / (self.n - 1) if self.n > 1 else 0.0

    @property
    def std(self) -> float:
        v = self.var
        return math.sqrt(v) if v > 0 else 0.0

    def zscore(self, x: float) -> float:
        s = self.std
        if self.n < 2 or s == 0.0:
            return 0.0
        return (x - self.mean) / s

def delivery(err, msg):
    if err is not None:
        print("DELIVERY_ERR:", err)

def produce_backpressure_safe(p, topic: str, payload: bytes):
    while True:
        try:
            p.produce(topic, value=payload, on_delivery=delivery)
            return
        except BufferError:
            p.poll(0.5)
        except KafkaException as e:
            print("PRODUCE_ERR:", e)
            p.poll(0.5)

def main():
    topic_in = os.environ["TOPIC_IN"]
    topic_out = os.environ["TOPIC_OUT"]
    wait_for_topic(topic_in)
    wait_for_topic(topic_out)

    group_id = os.getenv("GROUP_ID", "metrics-v1")
    sqlite_path = os.getenv("SQLITE_PATH", "/app/storage/metrics.sqlite")
    window_sec = int(os.getenv("WINDOW_SEC", "5"))

    os.makedirs(os.path.dirname(sqlite_path), exist_ok=True)
    open(sqlite_path, "a").close()
    db = sqlite3.connect(sqlite_path, check_same_thread=False)

    db.execute("""CREATE TABLE IF NOT EXISTS metrics(
        ts INTEGER PRIMARY KEY,
        window_sec INTEGER,
        events INTEGER,
        returns INTEGER,
        revenue REAL,

        anomalies_total INTEGER,
        an_rev_qty INTEGER,
        an_price INTEGER,
        an_rate INTEGER,
        return_rate REAL
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS anomalies(
        ts INTEGER,
        event_id TEXT,
        metric TEXT,
        value REAL,
        z REAL,
        country TEXT,
        stock_code TEXT
    )""")
    db.commit()

    c = mk_consumer(group_id)
    p = mk_producer()
    c.subscribe([topic_in])

    s_qty = Welford()
    s_price = Welford()
    s_absrev = Welford()
    
    s_ret_rate = Welford()

    win_start = int(time.time())
    events = returns = 0
    revenue_sum = 0.0
    
    an_total = an_rev_qty = an_price = an_rate = 0
    
    while True:
        msg = c.poll(1.0)
        now = int(time.time())

        if msg is not None and not msg.error():
            try:
                d = orjson.loads(msg.value())
                qty = int(d.get("qty", 0))
                price = float(d.get("unit_price", 0.0))

                rev = qty * price
                abs_qty = float(abs(qty))
                abs_rev = float(abs(rev))

                events += 1
                if int(d.get("is_return", 0)) == 1 or qty < 0:
                    returns += 1
                revenue_sum += rev
                
                s_qty.update(abs_qty)
                s_price.update(price)
                s_absrev.update(abs_rev)

                if s_absrev.n >= WARMUP_N:
                    z_rev = s_absrev.zscore(abs_rev)
                    z_price = s_price.zscore(price)
                    z_qty = s_qty.zscore(abs_qty)

                    metric = None
                    z = 0.0
                    value = 0.0
                    bucket = None

                    if abs(z_rev) > Z_TH:
                        metric, z, value = "abs_revenue", z_rev, abs_rev
                        bucket = "rev_qty"
                    elif abs(z_qty) > Z_TH:
                        metric, z, value = "unit_qty", z_qty, abs_qty
                        bucket = "rev_qty"
                    elif abs(z_price) > Z_TH:
                        metric, z, value = "abs_price", z_price, price
                        bucket = "price"

                    if metric is not None:
                        an_total += 1
                        if bucket == "rev_qty":
                            an_rev_qty += 1
                        elif bucket == "price":
                            an_price += 1
                        db.execute(
                            "INSERT INTO anomalies(ts,event_id,metric,value,z,country,stock_code) VALUES (?,?,?,?,?,?,?)",
                            (
                                now,
                                str(d.get("event_id", "")),
                                metric,
                                float(value),
                                float(z),
                                str(d.get("country", "")),
                                str(d.get("stock_code", "")),
                            ),
                        )
            except Exception:
                pass

        elif msg is not None and msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("CONSUME_ERR:", msg.error())

        if now - win_start >= window_sec:
            
            return_rate = returns / max(events, 1)
            
            an_rate = 0
            if s_ret_rate.n >= max(20, WARMUP_N // max(1, int(window_sec))):
                z_ret_rate = s_ret_rate.zscore(return_rate)
                if abs(z_ret_rate) > Z_TH:
                    an_rate = 1
                    db.execute(
                        "INSERT INTO anomalies(ts,event_id,metric,value,z,country,stock_code) VALUES (?,?,?,?,?,?,?)",
                        (now, "", "return_rate", float(return_rate), float(z_ret_rate), "", ""),
                    )
            else:
                z_ret_rate = 0.0

            s_ret_rate.update(float(return_rate))
            
            an_total = int(an_rev_qty + an_price + an_rate)
            
            db.execute(
                """INSERT OR REPLACE INTO metrics(
                    ts, window_sec, events, returns, revenue,
                    anomalies_total, an_rev_qty, an_price, an_rate, return_rate
                ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    now, window_sec, events, returns, float(revenue_sum),
                    int(an_total),
                    int(an_rev_qty),
                    int(an_price),
                    int(an_rate),
                    float(return_rate),
                ),
            )
            db.commit()

            payload = orjson.dumps({
                "ts": now,
                "window_sec": window_sec,
                "events": events,
                "returns": returns,
                "revenue": float(revenue_sum),
                "anomalies_total": int(an_total),
                "an_rev_qty": int(an_rev_qty),
                "an_price": int(an_price),
                "an_rate": int(an_rate),
                "return_rate": float(return_rate),
                "z_th": Z_TH,
                "warmup_n": WARMUP_N,
            })

            produce_backpressure_safe(p, topic_out, payload)
            p.poll(0)

            win_start = now
            events = returns = 0
            revenue_sum = 0.0
            an_rev_qty = 0
            an_price = 0
            an_rate = 0

if __name__ == "__main__":
    main()