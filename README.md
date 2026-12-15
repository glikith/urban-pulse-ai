# UrbanPulse AI

> An explainable, real-time emergency vehicle routing system for West Hyderabad. Generate congestion-aware routes, block roads from the map, and read a plain-language reason for every routing decision.

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![React](https://img.shields.io/badge/React-20232A?style=for-the-badge&logo=react&logoColor=61DAFB)
![Vite](https://img.shields.io/badge/Vite-646CFF?style=for-the-badge&logo=vite&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-6DB33F?style=for-the-badge&logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Tailwind CSS](https://img.shields.io/badge/Tailwind_CSS-38B2AC?style=for-the-badge&logo=tailwind-css&logoColor=white)

---

## Overview

UrbanPulse AI is a service-oriented routing system for emergency vehicles. A FastAPI engine builds a road graph of West Hyderabad from OpenStreetMap data and uses Yen's algorithm to generate three candidate routes. Two CrewAI agents, running a local Qwen 2.5 (3B) model through Ollama, pick one candidate and explain the choice to the driver. A Spring Boot gateway connects the React dashboards to the engine, and Apache Kafka carries traffic and route events between services. Everything runs locally, with no paid cloud services.

---

## Features

| Feature | Description |
|---|---|
| 🗺 Congestion-Aware Routing | Three candidate routes per request using Yen's k-shortest paths, weighted by live congestion |
| 🤖 Agent Explanations | An Arbiter agent selects a route and an Explainer agent writes a plain-language justification |
| 🛟 Rule-Based Fallback | If the model is unavailable or returns unreadable output, the cheapest candidate is chosen instead |
| 🚧 Click-to-Block Roadblocks | Click a road on the map to block it. The segment is removed from routing |
| 🚦 Live Congestion Overlay | Simulated traffic published through Kafka every 12 seconds and drawn on the map |
| 🖥 Dispatcher and Driver Dashboards | One page for placing roadblocks, one for requesting routes and reading explanations |
| 📝 Decision Log | Every routing decision is appended to a JSON-lines audit log |

---

## Tech Stack

```
Frontend     → React + Vite
Styling      → Tailwind CSS
Map          → Leaflet + React-Leaflet
Live Updates → SockJS + STOMP over WebSocket
Gateway      → Spring Boot (Java)
Routing      → FastAPI + OSMnx + NetworkX
Agents       → CrewAI + Ollama (Qwen 2.5 3B)
Messaging    → Apache Kafka (KRaft mode)
Map Data     → OpenStreetMap (BBBike extract)
Simulator    → Python
```

---

## Prerequisites

- Python 3
- Node.js >= 18
- JDK 17 or later
- Apache Kafka (KRaft mode, no ZooKeeper)
- [Ollama](https://ollama.com) with the `qwen2.5:3b-instruct` model
- An OpenStreetMap extract of the Hyderabad region from [BBBike Extract](https://extract.bbbike.org) in OSM XML format

## Setup

1. Clone the repo and place the OpenStreetMap file at `python-ai-engine/data/hyd_region.osm`

2. Pull the language model
```bash
   ollama pull qwen2.5:3b-instruct
```

3. Start the Kafka broker

4. Start the routing engine
```bash
   cd python-ai-engine
   python -m venv venv
   venv\Scripts\activate
   pip install -r requirements.txt
   uvicorn main:app --host 0.0.0.0 --port 8000
```
   Wait until `http://localhost:8000/api/status` returns `{"graph_ready": true}`.

5. Start the traffic simulator in a new terminal
```bash
   cd traffic-simulator
   pip install -r requirements.txt
   python simulator.py
```

6. Start the gateway in a new terminal
```bash
   cd spring-backend
   ./mvnw spring-boot:run
```

7. Start the frontend in a new terminal
```bash
   cd frontend
   npm install
   npm run dev
```

8. Open the URL printed by Vite, then go to `/admin` for the dispatcher page or `/driver` for the driver page.

---

## Notes

- The first start parses the full map file and can take a long time. The graph is cached afterwards, so later starts are much faster.
- Start the simulator only after the engine has finished loading, because it reads the graph cache the engine creates.
- Route computation currently takes about one to two minutes on the development machine, so the system is not yet real time.

---

## Team

[Gummadi Likith](https://github.com/glikith), G Samhitha, M Akshaya
