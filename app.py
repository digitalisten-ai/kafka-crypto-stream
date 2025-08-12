import json, time, os
from collections import deque, defaultdict
from datetime import datetime
import pandas as pd
import numpy as np
import streamlit as st
from confluent_kafka import Consumer

# Miljövariabler (justera vid behov)
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("TOPIC", "crypto.ticks")
GROUP_ID = os.getenv("GROUP_ID", "streamlit-viewer")

# Streamlit layout
st.set_page_config(page_title="Crypto Live", layout="wide")
st.title("Crypto Live via Kafka")
status = st.empty()  # separat statusruta för varningar/fel

# Kafka consumer
c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "latest",
})
c.subscribe([TOPIC])

# Buffertar per coin (håller senaste punkterna)
max_points = 200
buffers = defaultdict(lambda: deque(maxlen=max_points))

# Dedikerade placeholders per coin → undviker krock med status/alerts
if "chart_slots" not in st.session_state:
    st.session_state.chart_slots = {}

# Huvudloop: polla Kafka och rita grafer
placeholder = st.empty()

try:
    while True:
        msg = c.poll(0.5)
        if msg is None:
            continue

        if msg.error():
            status.warning(str(msg.error()))
            continue

        # Avkoda event
        try:
            evt = json.loads(msg.value().decode("utf-8"))
        except Exception as e:
            status.warning(f"Decode error: {e}")
            continue

        coin = evt.get("coin")
        price = evt.get("price")
        ts = evt.get("ts")
        # Hantera tidsstämpel: ms → s om den är stor
        if ts is None:
            ts = int(time.time())
        else:
            ts = ts / 1000 if ts > 1e12 else ts

        if coin is None or price is None:
            continue

        # Coerce price to float and ensure it's finite
        try:
            price = float(price)
        except Exception:
            status.warning("Non-numeric price encountered; skipping.")
            continue
        if not np.isfinite(price):
            status.warning("Non-finite price (NaN/Inf); skipping.")
            continue

        # Uppdatera buffert
        buffers[coin].append((ts, price))

        # Rita om hela grafen varje tick (stabilt och enkelt)
        with placeholder.container():
            cols = st.columns(max(1, len(buffers)))
            for i, (coin_name, series) in enumerate(sorted(buffers.items())):
                if not series:
                    continue

                # Build filtered arrays (finite prices only)
                xs_raw = [datetime.fromtimestamp(t) for t, _ in series]
                ys_raw = [float(p) for _, p in series]
                mask = [np.isfinite(v) for v in ys_raw]
                xs = [x for x, m in zip(xs_raw, mask) if m]
                ys = [y for y, m in zip(ys_raw, mask) if m]
                if len(xs) < 2:
                    with cols[i]:
                        st.subheader(coin_name.capitalize())
                        st.caption("Väntar på fler datapunkter…")
                    continue
                df_full = pd.DataFrame({"price": ys}, index=xs)

                with cols[i]:
                    st.subheader(coin_name.capitalize())

                    # säkerställ dedikerad slot för just detta coin
                    if coin_name not in st.session_state.chart_slots:
                        st.session_state.chart_slots[coin_name] = st.empty()
                    slot = st.session_state.chart_slots[coin_name]

                    # Render chart (full re-render each tick avoids add_rows issues)
                    slot.line_chart(df_full, use_container_width=True)

                    # Liten KPI-rad under grafen (senaste punkt)
                    last_ts, last_price = series[-1]
                    st.caption(
                        f"Senast: {last_price:,.2f} • "
                        f"{datetime.fromtimestamp(last_ts).strftime('%Y-%m-%d %H:%M:%S')}"
                    )

        # throttla pyttelite för UI:et
        time.sleep(0.05)

except Exception as e:
    status.error(f"Runtime error: {e}")
finally:
    c.close()