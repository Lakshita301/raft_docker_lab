# Raft Consensus Algorithm using Docker

This project implements a distributed system using the Raft consensus algorithm inside Docker containers to demonstrate leader election, follower behavior, and fault tolerance[cite: 1].

## 📌 Objectives
- Understand distributed systems and container networking[cite: 1].
- Observe leader election mechanisms in the Raft algorithm[cite: 1].
- Simulate host/node failures and observe fault-tolerant quorum behavior[cite: 1].

---

## 📁 Repository Structure
raft_docker_lab/
├── node.py           # Raft node implementation using raftos
├── Dockerfile        # Python container image definition
├── docker-compose.yml# Multi-node container configuration
└── requirements.txt  # Dependencies (raftos)

---

## 🛠️ Software Requirements
- Docker Desktop[cite: 1]
- Python (installed inside container)[cite: 1]
- Command Line / Terminal[cite: 1]

---

## 🚀 Setup & Execution

### 1. Launch 3-Node Cluster
Build and start the initial 3-node cluster[cite: 1]:
```bash
docker compose up --build
```[cite: 1]

To view running containers[cite: 1]:
```bash
docker ps
```[cite: 1]

### 2. Observe Leader Election
Monitor logs across nodes to identify the elected Leader and Follower nodes[cite: 1]:
```bash
docker logs -f node1
docker logs -f node2
docker logs -f node3
```[cite: 1]

### 3. Simulate Leader Failure
Stop the elected leader container (e.g., `node1`) to trigger a re-election[cite: 1]:
```bash
docker stop node1
```[cite: 1]

Observe remaining follower logs to see a new leader being elected[cite: 1].

Restart `node1` to verify it rejoins the cluster as a follower[cite: 1]:
```bash
docker start node1
```[cite: 1]

---

## 🧪 Majority / Quorum Experiment (5-Node Setup)

1. Update `docker-compose.yml` and `node.py` to support 5 nodes (`node1` through `node5`)[cite: 1].
2. Start the 5-node cluster[cite: 1]:
   ```bash
   docker compose up --build
   ```[cite: 1]
3. **Quorum Test (Majority Available):** Stop 2 nodes[cite: 1]:
   ```bash
   docker stop node4 node5
   ```[cite: 1]
   *Result:* Cluster continues operating normally because 3 out of 5 nodes ($\lfloor 5/2 \rfloor + 1 = 3$) remain active[cite: 1].
4. **Quorum Loss (Majority Broken):** Stop a 3rd node[cite: 1]:
   ```bash
   docker stop node3
   ```[cite: 1]
   *Result:* System stops leader election and enters an inactive state (`No leader elected yet`) to preserve data consistency[cite: 1].

---

## 🧹 Cleanup
To stop and remove containers and networks[cite: 1]:
```bash
docker compose down
```[cite: 1]
