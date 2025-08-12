import time, json, requests, os, random
from confluent_kafka import Producer

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("TOPIC", "crypto.ticks")
COINS = os.getenv("COINS", "bitcoin,ethereum").split(",")
CURRENCY = os.getenv("CURRENCY", "usd")
INTERVAL = float(os.getenv("INTERVAL_SECONDS", "2"))

COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY")
BASE_URL = ("https://pro-api.coingecko.com/api/v3/simple/price" if COINGECKO_API_KEY else "https://api.coingecko.com/api/v3/simple/price")

p = Producer({"bootstrap.servers": BOOTSTRAP})

def delivery(err, msg):
    if err:
        print(f"[DELIVERY ERROR] {err}")

def fetch_prices():
    url = (
        f"{BASE_URL}?ids={','.join(COINS)}&vs_currencies={CURRENCY}&include_24hr_change=true"
    )
    headers = {
        "User-Agent": "kafka-crypto-stream/1.0 (+https://local)",
    }
    if COINGECKO_API_KEY:
        headers["x-cg-pro-api-key"] = COINGECKO_API_KEY
    r = requests.get(url, timeout=10, headers=headers)
    r.raise_for_status()
    return r.json()

def to_events(data):
    ts = int(time.time() * 1000)
    out = []
    for coin, payload in data.items():
        price = payload.get(CURRENCY)
        change = payload.get(f"{CURRENCY}_24h_change")
        out.append({
            "ts": ts,
            "coin": coin,
            "currency": CURRENCY,
            "price": price,
            "change_24h": change
        })
    return out

if __name__ == "__main__":
    print(f"Producing to {TOPIC} on {BOOTSTRAP} … (Ctrl+C to stop)")
    try:
        while True:
            try:
                raw = fetch_prices()
                for evt in to_events(raw):
                    key = evt["coin"]
                    p.produce(TOPIC, json.dumps(evt).encode("utf-8"), key=key, callback=delivery)
                p.flush()
            except requests.HTTPError as e:
                status = getattr(e.response, "status_code", None)
                if status == 429:
                    retry_after = e.response.headers.get("Retry-After") if e.response is not None else None
                    try:
                        retry_after = int(retry_after) if retry_after is not None else None
                    except Exception:
                        retry_after = None
                    backoff = retry_after if retry_after is not None else max(int(INTERVAL) * 3, 30)
                    jitter = random.uniform(0, max(1.0, backoff * 0.3))
                    wait_s = int(backoff + jitter)
                    print(f"[HTTP 429] Rate limited by CoinGecko – waiting {wait_s}s before retry (Retry-After={retry_after}).")
                    time.sleep(wait_s)
                else:
                    print(f"[HTTP] {e} – backoff 10s"); time.sleep(10)
            except Exception as e:
                print(f"[ERROR] {e} – backoff 5s"); time.sleep(5)
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        print("Stopping producer.")
