Orbit MQ

A distributed message queue implemented from first principles in Java. Orbit MQ handles broker–producer–consumer communication over raw TCP sockets and uses a multithreaded concurrency model to serve multiple client connections simultaneously.

Status: Work in progress. This README reflects current implemented functionality — see Roadmap for what's planned but not yet built.

Overview

Orbit MQ is being built as a learning-and-portfolio project to understand the internals of production message brokers (Kafka, RabbitMQ, etc.) by implementing the core mechanics from scratch rather than wrapping an existing library.

Features (Implemented)
TCP socket-based communication layer between producer, broker, and consumer
Multithreaded server capable of handling multiple simultaneous client connections
Basic producer → broker → consumer message flow
Architecture
┌───────────┐        TCP         ┌───────────┐        TCP         ┌───────────┐
│ Producer  │ ─────────────────▶ │  Broker   │ ─────────────────▶ │ Consumer  │
└───────────┘                    └───────────┘                    └───────────┘
                                       │
                              handles each client
                              connection on its own
                                   worker thread

(Diagram reflects current design; will be updated as partitioning and persistence are added.)

Tech Stack
Language: Java
Networking: Java Sockets / NIO
Concurrency: Multithreading (Java Thread / concurrency utilities)
Getting Started
bash
# Clone the repo
git clone https://github.com/<your-username>/orbit-mq.git
cd orbit-mq

# Build
<add your build command here — e.g. javac or mvn/gradle>

# Run the broker
<add run command here>

# Run a producer / consumer
<add run command here>

(Fill in the actual build/run commands for your setup before publishing — this section should match your real project structure.)

Roadmap
 TCP socket-based broker/producer/consumer communication
 Multithreaded connection handling
 Message partitioning
 Replication / fault tolerance
 Persistent (disk-backed) storage
 Acknowledgment & delivery guarantees (at-least-once / exactly-once)
 Throughput and latency benchmarks
Contributing

This is currently a solo learning project and not open for external contributions yet.

License

<Add a license, e.g. MIT, if you want the repo to be reusable by others.>
