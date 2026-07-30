# 🚀 Orbit MQ

<p align="center">
  <img src="https://readme-typing-svg.demolab.com?font=Poppins&weight=600&size=28&duration=3500&pause=1000&color=4F8EF7&center=true&vCenter=true&width=800&lines=Orbit+MQ;Distributed+Message+Queue+in+Java;Built+from+First+Principles" alt="Typing SVG" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-17+-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white"/>
  <img src="https://img.shields.io/badge/Gradle-Build-02303A?style=for-the-badge&logo=gradle&logoColor=white"/>
</p>

---

## 📖 Overview

**Orbit MQ** is a distributed message queue built entirely from first principles in Java.

The objective of this project is to understand the internal architecture of production-grade messaging systems like **Apache Kafka** and **RabbitMQ** by implementing their core concepts manually instead of relying on existing messaging libraries.

The current implementation focuses on establishing communication between producers, brokers, and consumers using **raw TCP sockets** while supporting multiple concurrent client connections through Java multithreading.

---

## ✨ Features

### Currently Implemented

- TCP socket-based communication
- Producer → Broker → Consumer messaging
- Concurrent client handling using multithreading
- Dedicated worker thread per client connection
- Modular Java project built with Gradle

---

## 🏗 Architecture

```mermaid
flowchart LR

    P[Producer]
    B[Broker]
    C[Consumer]

    P -- Publish Message --> B
    B -- Deliver Message --> C

    subgraph Broker
        L[Connection Listener]
        T1[Worker Thread]
        T2[Worker Thread]
        T3[Worker Thread]
    end

    B --> L
    L --> T1
    L --> T2
    L --> T3
```

---

## 🔄 Message Flow

```mermaid
sequenceDiagram

Producer->>Broker: Connect (TCP)
Broker-->>Producer: Connection Accepted

Producer->>Broker: Publish Message

Consumer->>Broker: Connect (TCP)
Broker-->>Consumer: Connection Accepted

Broker->>Consumer: Deliver Message
Consumer-->>Broker: Acknowledgement (planned)
```

---

## ⚙️ Tech Stack

| Component | Technology |
|-----------|------------|
| Language | Java |
| Networking | Java TCP Sockets |
| Concurrency | Java Multithreading |
| Build Tool | Gradle |

---

## 📁 Project Structure

```text
orbit-mq/
│
├── broker/
│
├── producer/
│
├── consumer/
│
├── common/
│
├── gradle/
│
├── build.gradle
│
├── settings.gradle
│
└── README.md
```

> Update this structure if your project layout differs.

---

# 🚀 Getting Started

## Clone Repository

```bash
git clone https://github.com/mimansa05/orbit-mq.git
cd orbit-mq
```

---

## Build

### Linux / macOS

```bash
./gradlew build
```

### Windows

```bash
gradlew.bat build
```

---

## Clean Build

```bash
./gradlew clean build
```

---

## Run

Replace the commands below with your actual Gradle tasks or main classes if they differ.

### Start Broker

```bash
./gradlew run
```

### Windows

```bash
gradlew.bat run
```

If you have separate tasks, they may look like:

```bash
./gradlew runBroker
./gradlew runProducer
./gradlew runConsumer
```

---

## Current Workflow

```text
Producer

     │
     │ Publish Message
     ▼

Broker
     │
     │ Accepts Connection
     │
     │ Stores / Routes Message
     ▼

Consumer
     │
     ▼
Receives Message
```

---

# 📌 Design Goals

- Understand distributed messaging systems
- Learn low-level networking
- Build scalable concurrent server architecture
- Explore broker internals
- Implement messaging primitives from scratch

---

# 🛣 Roadmap

## Core Messaging

- [x] TCP socket communication
- [x] Producer/Broker/Consumer architecture
- [x] Concurrent client handling
- [x] Basic message delivery

## Broker Features

- [ ] Topics
- [ ] Multiple queues
- [ ] Consumer groups
- [ ] Offset tracking
- [ ] Message ordering
- [ ] Load balancing

## Reliability

- [ ] Persistent storage
- [ ] Message acknowledgements
- [ ] Retry mechanism
- [ ] Dead-letter queue
- [ ] Delivery guarantees
  - [ ] At-most-once
  - [ ] At-least-once
  - [ ] Exactly-once

## Distributed Systems

- [ ] Message partitioning
- [ ] Leader election
- [ ] Replication
- [ ] Fault tolerance
- [ ] Cluster support

## Performance

- [ ] Throughput benchmarking
- [ ] Latency benchmarking
- [ ] Stress testing
- [ ] Performance optimization

---

# 📚 What I'm Learning

This project is helping me gain practical experience with:

- Distributed Systems
- Network Programming
- Java Socket Programming
- Concurrent Programming
- Thread Management
- Broker Architecture
- Messaging Systems
- System Design

---

# 🤝 Contributing

Orbit MQ is currently a personal learning project and is **not accepting external contributions**.

---

# 📄 License

This project currently has **no license**.

You may add the **MIT License** if you want others to use and contribute to the project.

---

<p align="center">
Built with ❤️ using Java, Gradle, TCP Sockets, and Multithreading.
</p>
