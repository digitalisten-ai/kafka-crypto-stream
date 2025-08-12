import os, json, time, threading, math
from collections import defaultdict, deque
from datetime import datetime
from typing import Dict, Deque, Tuple, List

import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation
from confluent_kafka import Consumer

# ---- Konfiguration via env ----
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("TOPIC", "crypto.ticks")
GROUP_ID = os.getenv("GROUP_ID", "mpl-viewer")
COINS_ENV = os.getenv("COINS")  # t.ex. "bitcoin,ethereum,solana"
EXPECTED_COINS: List[str] = [c.strip() for c in COINS_ENV.split(",")] if COINS_ENV else []

MAX_POINTS = int(os.getenv("MAX_POINTS", "300"))  # hur många punkter som sparas i minnet per coin

# ---- Buffertar och synk ----
buffers: Dict[str, Deque[Tuple[float, float]]] = defaultdict(lambda: deque(maxlen=MAX_POINTS))
last_seen_ts: Dict[str, float] = {}
lock = threading.Lock()
stop_flag = False

def to_seconds(ts):
    """Hantera sek/ms tidsstämpel."""
    try:
        ts = float(ts)
    except Exception:
        return time.time()
    return ts / 1000.0 if ts > 1e12 else ts

def consumer_thread():
    global stop_flag
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
    })
    c.subscribe([TOPIC])

    try:
        while not stop_flag:
            msg = c.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                # skriv gärna till terminalen för felsökning
                print(f"[KafkaError] {msg.error()}")
                continue
            try:
                evt = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                print(f"[DecodeError] {e}")
                continue

            coin = evt.get("coin")
            price = evt.get("price")
            ts = to_seconds(evt.get("ts", time.time()))
            if coin is None or price is None:
                continue
            try:
                price = float(price)
            except Exception:
                continue
            if not math.isfinite(price):
                continue

            with lock:
                buffers[coin].append((ts, price))
                last_seen_ts[coin] = ts
    finally:
        c.close()

# ---- Matplotlib setup ----
plt.style.use("default")
fig = plt.figure(figsize=(10, 6))
fig.canvas.manager.set_window_title("Crypto Live (Kafka → Matplotlib)")

# Bestäm vilka coins vi ska rita:
def current_coins():
    with lock:
        if EXPECTED_COINS:
            # visa i ENV-ordningen, även om de ännu inte kommit
            return EXPECTED_COINS
        # annars alla coins vi sett hittills, sorterade alfabetiskt
        return sorted(buffers.keys())

axes_cache: Dict[str, plt.Axes] = {}

def ensure_axes():
    """Skapa/uppdatera subplots-layout utifrån hur många coins vi visar."""
    coins = current_coins()
    n = max(1, len(coins))
    rows = int(n**0.5)
    cols = rows if rows * rows >= n else rows + 1
    while rows * cols < n:
        cols += 1

    fig.clear()
    axes_cache.clear()
    for idx, coin in enumerate(coins, start=1):
        ax = fig.add_subplot(rows, cols, idx)
        ax.set_title(coin.capitalize())
        ax.set_xlabel("Tid")
        ax.set_ylabel("Pris")
        axes_cache[coin] = ax
    fig.tight_layout()

# Skapa initial layout
ensure_axes()

def format_time(ts):
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S")

def update(_frame):
    """Animeringscallback för att rita om datan."""
    coins = current_coins()
    # Om antalet coins förändrats (t.ex. nya i bufferten), bygg om layouten.
    if set(coins) != set(axes_cache.keys()):
        ensure_axes()

    for coin in coins:
        ax = axes_cache.get(coin)
        if ax is None:
            continue
        with lock:
            series = list(buffers.get(coin, []))
        if len(series) < 2:
            # för lite data för snygg kurva — rensa axeln men behåll titel
            ax.cla()
            ax.set_title(coin.capitalize())
            ax.set_xlabel("Tid")
            ax.set_ylabel("Pris")
            ax.text(0.5, 0.5, "Väntar på datapunkter…", ha="center", va="center", transform=ax.transAxes)
            continue

        xs = [t for t, _ in series]
        ys = [p for _, p in series]

        ax.cla()
        ax.plot(xs, ys, linewidth=1.5)
        ax.set_title(f"{coin.capitalize()}  (senast: {ys[-1]:,.2f})")
        ax.set_xlabel("Tid")
        ax.set_ylabel("Pris")

        # Snyggare tidsaxel (enkla ticklabels)
        if xs:
            ticks = [xs[0], xs[len(xs)//2], xs[-1]]
            labels = [format_time(t) for t in ticks]
            ax.set_xticks(ticks)
            ax.set_xticklabels(labels, rotation=0)
    fig.tight_layout()
    return []

# Starta konsumenttråd
t = threading.Thread(target=consumer_thread, daemon=True)
t.start()

ani = FuncAnimation(fig, update, interval=500)  # uppdatera var 0.5 s

try:
    plt.show()
finally:
    # Stäng ned snyggt
    stop_flag = True
    t.join(timeout=2.0)