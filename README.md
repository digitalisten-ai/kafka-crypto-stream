# Kafka Crypto Stream (CoinGecko → Kafka → Consumers)

Ett litet, komplett projekt som streamar kryptopriser i **realtid** med Apache Kafka.
- **Producer** (Python) pollar CoinGecko (ingen API-nyckel) och skickar JSON-events till Kafka.
- **Consumer** (CLI) visar realtidsflöde i terminalen.
- **Consumer (GUI)** (Streamlit) renderar live-graf.

## 1. Förkrav
- Docker + Docker Compose
- Python 3.10+
- macOS/Linux/WSL fungerar fint

## 2. Starta Kafka + UI
```bash
docker compose up -d
# Kafka UI: http://localhost:8080
```
> `docker-compose.yml` kör Kafka i **KRaft-läge** (ingen ZooKeeper). Topics skapas automatiskt (3 partitioner).

## 3. Installera Python-beroenden
```bash
python -m venv .venv && source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## 4. Kör Producer
```bash
# Standard (BTC, ETH, USD, 2s intervall)
python producer.py

# Ex: ändra mynt och intervall via env
COINS="bitcoin,ethereum,solana" INTERVAL_SECONDS=3 python producer.py
```

## 5. Kör Consumer (terminal)
```bash
python consumer.py
```
Förväntad output (exempel):
```
BITCOIN  |     63,000.12 USD | 24h +1.23%
ETHEREUM |      3,100.55 USD | 24h -0.45%
```

## 6. Kör GUI/Dashboard (valfritt)

### Streamlit GUI
```bash
streamlit run app.py
```
Öppna länken som skrivs ut i terminalen. Du får en enkel live-graf per coin.

### Matplotlib Dashboard
```bash
python dashboard_matplotlib.py
```
Detta öppnar ett live-uppdaterande matplotlib-fönster utan att använda Vega-Lite eller Streamlit. Kan vara användbart för att undvika webbläsarvarningar.

## 7. Skärmdumpar att lämna in
1) **Kafka UI** – topic `crypto.ticks` + inkommande meddelanden  
2) **Producer-terminal** – som visar att den producerar  
3) **Consumer-terminal** – som skriver rader i realtid  
4) (Valfritt) **Streamlit-graf**

## 8. Felsökning
- **Confluent Kafka-installation**: Om du får problem med `librdkafka` på vissa Linux-distros, installera systempaket `librdkafka` via paketmanager eller kör Python i t.ex. venv på macOS/Windows.
- **Rate limits** (CoinGecko): Håll ett intervall (2–5 sek) och backoff på fel (finns i koden).
- **Portar**: 9092 (Kafka), 8080 (Kafka UI). Ändra vid krock.
- **Windows/WSL**: Kör allt antingen i WSL eller i Windows – blanda inte nätverk mellan dem om du får bootstrap-problem.

## 9. Struktur
```
kafka-crypto-stream/
├─ docker-compose.yml
├─ README.md
├─ requirements.txt
├─ producer.py
├─ consumer.py
├─ app.py
└─ .env.example
```

# Kafka Crypto Stream

## Project Overview

Kafka Crypto Stream is a small, complete Python project for **real-time streaming of cryptocurrency prices** using Apache Kafka. The system polls price data from CoinGecko (no API key required), streams the data into Kafka, and provides multiple consumer options for live monitoring and visualization.

- **Producer**: Polls CoinGecko for selected cryptocurrencies and sends JSON events to a Kafka topic.
- **Consumers**:
  - **Terminal Consumer**: Displays a real-time feed in the terminal.
  - **Dashboard GUIs**: Visualizes price trends live using either Streamlit or Matplotlib.

This project is ideal for learning Kafka, Python async programming, and real-time data pipelines.

---

## Quick Start

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/kafka-crypto-stream.git
cd kafka-crypto-stream
```

### 2. Install Dependencies
```bash
python -m venv .venv && source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Start Kafka with Docker
```bash
docker compose up -d
# Kafka UI: http://localhost:8080
```
> The included `docker-compose.yml` runs Kafka in **KRaft mode** (no ZooKeeper needed). Topics are auto-created (3 partitions).

---

## Usage

### 4. Run the Producer
Polls CoinGecko and streams prices for selected coins to Kafka.
```bash
# Default: BTC, ETH, USD, 2s interval
python producer.py

# Change coins and interval via environment variables
COINS="bitcoin,ethereum,solana" INTERVAL_SECONDS=3 python producer.py
```

### 5. Run the Terminal Consumer
Reads and prints real-time price updates from Kafka.
```bash
python consumer.py
```
**Example Output:**
```
BITCOIN  |     63,000.12 USD | 24h +1.23%
ETHEREUM |      3,100.55 USD | 24h -0.45%
```

### 6. Run a Dashboard GUI (Optional)

- **Streamlit Dashboard**
  ```bash
  streamlit run app.py
  ```
  Open the link provided in the terminal to view live charts per coin.

- **Matplotlib Dashboard**
  ```bash
  python dashboard_matplotlib.py
  ```
  Opens a live-updating Matplotlib window (no browser required).

#### Switching Dashboards
- To use **Streamlit**, run `streamlit run app.py`.
- To use **Matplotlib**, run `python dashboard_matplotlib.py`.
Both dashboards consume the same Kafka topic and can be run independently.

---

## Configuration: Add Coins & Change Settings

- **Add More Coins**: Edit the `COINS` environment variable. Use CoinGecko IDs (comma-separated). Example:
  ```bash
  COINS="bitcoin,ethereum,solana,dogecoin" python producer.py
  ```
- **Change Polling Interval**: Set `INTERVAL_SECONDS` (default is 2):
  ```bash
  INTERVAL_SECONDS=5 python producer.py
  ```
- **Other Settings**: You may copy `.env.example` to `.env` and adjust variables for persistent config.

---

## Screenshots

> _Replace with your own screenshots for submission or documentation._

### Kafka UI
![Kafka UI](screenshots/kafka-ui.png)

### Producer Terminal
![Producer Terminal](screenshots/producer-terminal.png)

### Consumer Terminal
![Consumer Terminal](screenshots/consumer-terminal.png)

### Streamlit Dashboard
![Streamlit Dashboard](screenshots/streamlit-dashboard.png)

---

## Troubleshooting

- **librdkafka issues**: If you see errors about `librdkafka` on Linux, install it via your package manager, or use a virtual environment on macOS/Windows.
- **CoinGecko rate limits**: Stick to intervals of 2–5 seconds. The producer has backoff logic for errors.
- **Port conflicts**: Kafka runs on 9092, Kafka UI on 8080. Change ports in `docker-compose.yml` if needed.
- **Windows/WSL**: Run all components in either WSL or Windows. Mixing networking can cause bootstrap errors.

---

## Project Structure
```
kafka-crypto-stream/
├─ docker-compose.yml
├─ README.md
├─ requirements.txt
├─ producer.py
├─ consumer.py
├─ app.py
├─ dashboard_matplotlib.py
└─ .env.example
```

---

## License

This project is licensed under the [MIT License](LICENSE).