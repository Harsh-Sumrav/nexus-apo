# Nexus APO: Swarm AI Control Tower

> **Optimizing India's Agricultural Logistics through Real-Time Biokinetic Intelligence**

<p align="center">

![GitHub Stars](https://img.shields.io/github/stars/Harsh-Sumrav/nexus-apo?style=for-the-badge)
![GitHub Forks](https://img.shields.io/github/forks/Harsh-Sumrav/nexus-apo?style=for-the-badge)
![GitHub Last Commit](https://img.shields.io/github/last-commit/Harsh-Sumrav/nexus-apo?style=for-the-badge)
![Python](https://img.shields.io/badge/Python-3.9+-blue?style=for-the-badge&logo=python)
![Next.js](https://img.shields.io/badge/Next.js-14-black?style=for-the-badge&logo=nextdotjs)
![Kafka](https://img.shields.io/badge/Apache-Kafka-black?style=for-the-badge&logo=apachekafka)
![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED?style=for-the-badge&logo=docker)

</p>

---

# 🚀 Overview

India loses a significant amount of perishable produce every year due to spoilage, inefficient transportation, delayed logistics decisions, and limited real-time visibility across the supply chain.

**Nexus APO (Autonomous Planning Optimizer)** is an event-driven, AI-powered logistics control tower that continuously monitors perishable shipments using real-time telemetry, market intelligence, and spoilage prediction models.

Instead of relying on static expiry dates, Nexus APO dynamically estimates product degradation using environmental conditions and operational data, enabling logistics operators to make proactive routing decisions before losses occur.

The platform integrates distributed microservices, real-time event streaming, live dashboards, and intelligent degradation analytics into a unified decision-support system.

---

# 🎯 Problem Statement

Traditional agricultural logistics systems face several critical challenges:

- Static expiry dates that ignore real-time environmental conditions.
- Limited visibility into fleet and shipment health.
- Delayed responses to spoilage risks.
- Inefficient routing leading to food waste and financial losses.
- Lack of centralized monitoring across multiple logistics nodes.

Nexus APO addresses these issues through a scalable, event-driven architecture capable of processing high-frequency telemetry and delivering actionable intelligence in real time.

---

# 🖥 Dashboard Preview

![Dashboard](dashboard.png)

### Dashboard Features

- Live fleet monitoring
- Interactive geospatial visualization
- Cargo degradation index
- Market pressure indicators
- Real-time telemetry updates
- Dark-themed operations control tower
- WebSocket-powered live synchronization

---

# 🏗 System Architecture

Nexus APO follows a fully containerized, event-driven microservices architecture designed for scalability, reliability, and high-throughput data processing.

![Architecture](architecture.png)

### Architecture Components

### 📡 Data Backbone

Apache Kafka (KRaft Mode) acts as the central event streaming platform, ingesting high-frequency telemetry from field sensors, vehicles, and operational systems.

### 🗄 Persistent Storage

- **PostgreSQL** stores transactional and operational records.
- **InfluxDB** stores high-volume time-series sensor telemetry.
- **Redis** caches live fleet state for ultra-fast retrieval.

### ⚙ Processing Layer

Independent microservices consume Kafka topics, compute spoilage metrics, estimate degradation indices, and publish optimization events back into the messaging pipeline.

### 🌐 Frontend

A modern **Next.js** dashboard visualizes fleet activity, shipment health, and live operational insights using interactive maps and real-time WebSocket updates.

---

# ✨ Key Features

- Real-Time Fleet Monitoring
- AI-Based Spoilage Prediction
- Dynamic Cargo Prioritization
- Live Geospatial Dashboard
- Event-Driven Kafka Pipeline
- Dockerized Distributed Architecture
- Redis State Caching
- PostgreSQL Transaction Ledger
- InfluxDB Time-Series Analytics
- WebSocket Live Updates
- Modular Microservice Design
- Scalable Infrastructure

---

# 🛠 Technology Stack

| Layer | Technologies |
|------|--------------|
| Frontend | Next.js 14, React 18 |
| Backend | Python 3.9+, Node.js 18 |
| Event Streaming | Apache Kafka (KRaft Mode) |
| Databases | PostgreSQL 16, InfluxDB 2.7, Redis 7.2 |
| Mapping | Deck.gl |
| Communication | WebSockets |
| Containerization | Docker, Docker Compose |
| Version Control | Git & GitHub |

---

# 📂 Project Structure

```text
nexus-apo/
│
├── dashboard/
│   ├── app/
│   ├── components/
│   ├── public/
│   ├── package.json
│   └── ...
│
├── services/
│   ├── kafka_producer.py
│   ├── consumers/
│   ├── models/
│   └── ...
│
├── docker-compose.yml
├── architecture.png
├── dashboard.png
├── README.md
├── LICENSE
└── ...
```

---

# ⚙ Setup & Reproducibility

Nexus APO is designed for reproducible deployment using Infrastructure-as-Code principles.

## Prerequisites

- Docker Desktop
- Python 3.9+
- Node.js 18+
- npm

---

## 1. Clone the Repository

```bash
git clone https://github.com/Harsh-Sumrav/nexus-apo.git
cd nexus-apo
```

---

## 2. Build and Start the Infrastructure

```bash
docker-compose up --build
```

---

## 3. Launch the Kafka Producer

Open a new terminal.

```bash
python services/kafka_producer.py
```

---

## 4. Start the Frontend Dashboard

Open another terminal.

```bash
cd dashboard
npm install
npm run dev
```

---

## 5. Access the Dashboard

Open your browser and navigate to:

```
http://localhost:3000
```

---

# ⚡ Engineering Highlights

## Decoupled Microservices

Each service operates independently within a private Docker bridge network (`nexus-network`), ensuring scalability, fault isolation, and secure inter-service communication.

---

## Event-Driven Architecture

Apache Kafka enables asynchronous communication between producers and consumers, allowing high-frequency telemetry to be processed without blocking the user interface.

---

## Domain-Specific Intelligence

Instead of static expiry dates, Nexus APO estimates spoilage using biokinetic degradation models that continuously adapt to environmental conditions.

---

## Real-Time State Management

Redis provides sub-millisecond access to fleet state, enabling responsive WebSocket updates and low-latency dashboard interactions.

---

## Distributed Data Storage

The platform separates transactional data, telemetry streams, and cached operational state across specialized databases to maximize performance and reliability.

---

# 📈 Future Enhancements

- Reinforcement Learning-based route optimization
- Computer Vision quality assessment
- AI-powered demand forecasting
- Warehouse congestion prediction
- Carbon emission optimization
- Multi-region deployment
- Edge computing for IoT gateways
- Mobile application for field operators

---

# 📷 Screenshots

### Dashboard

![Dashboard](dashboard.png)

### Architecture

![Architecture](architecture.png)

---

# 🤝 Contributing

Contributions, suggestions, and improvements are always welcome.

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to your branch
5. Open a Pull Request

---

# 👨‍💻 Author

**Harsh Sumrav**

GitHub: **https://github.com/Harsh-Sumrav**

---

# 📄 License

This project is licensed under the MIT License.

---

<p align="center">
Made with ❤️ using Python, Kafka, Docker, PostgreSQL, Redis, InfluxDB, Next.js and React.
</p>