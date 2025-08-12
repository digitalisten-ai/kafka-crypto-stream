import json, os, time, signal
from json import JSONDecodeError
from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("TOPIC", "crypto.ticks")
GROUP_ID = os.getenv("GROUP_ID", "cli-printer")

SHOW_RAW = os.getenv("SHOW_RAW", "0") == "1"

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "latest",
})

# Graceful Ctrl+C
stop = False

def handle_sigint(sig, frame):
    global stop
    stop = True
    print("\nStopping consumer …")

signal.signal(signal.SIGINT, handle_sigint)

c.subscribe([TOPIC])
print(f"Consuming from {TOPIC} on {BOOTSTRAP} (group {GROUP_ID}) … (Ctrl+C to stop)")

try:
    idle_log_ts = time.time()
    while not stop:
        msg = c.poll(1.0)
        if msg is None:
            # heartbeat log every 5s when idle
            if time.time() - idle_log_ts >= 5:
                print("…waiting for messages")
                idle_log_ts = time.time()
            continue
        if msg.error():
            print(f"[KafkaError] {msg.error()}")
            continue
        try:
            evt = json.loads(msg.value().decode("utf-8"))
        except (UnicodeDecodeError, JSONDecodeError) as e:
            print(f"[DecodeError] {e} – skipping record at offset {getattr(msg, 'offset', lambda: '?')()}")
            continue
        coin = evt.get("coin", "?")
        price = evt.get("price")
        chg = evt.get("change_24h")
        cur = evt.get("currency", "?")
        if SHOW_RAW:
            print(evt)
        else:
            try:
                print(f"{coin.upper():<9} | {price:>12,.2f} {cur.upper()} | 24h {chg:+.2f}%")
            except Exception:
                print(f"{coin} | price={price} {cur} | 24h {chg}%")
finally:
    c.close()
    print("Consumer closed.")