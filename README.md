# Fault-Tolerant-Distributed-Key-Value-Store

## Description

A Fault-Tolerant Distributed Key-Value Store is a distributed database system designed to store and retrieve data as key-value pairs across multiple nodes. The project is inspired by modern distributed storage systems used in cloud computing environments.

The system uses:

1. Consistent Hashing for balanced data distribution  
2. Replication for fault tolerance and reliability  
3. Quorum-based Read/Write Operations for consistency  
4. Leader Election (Bully Algorithm) for cluster coordination  
5. REST APIs for communication between coordinator, workers, and clients  

This architecture improves:

1. Scalability  
2. Availability  
3. Reliability  
4. Fault tolerance in distributed environments  

---

## Features

1. Distributed storage across multiple worker nodes  
2. Consistent hashing with virtual nodes  
3. Data replication across replicas  
4. Quorum-based consistency model (`R + W > N`)  
5. Automatic leader election using Bully Algorithm  
6. Fault detection and recovery  
7. REST API communication using Flask  
8. Dynamic node management  
9. Multi-machine distributed deployment support  

---

## Project Structure

```text
distributed-kv-store/
│
├── consistent_hash.py
├── coordinator.py
├── worker.py
├── quorum.py
├── leader_election.py
├── kv_client.py
├── __init__.py
│
└── README.md
```

---

## Installation

### Prerequisites

Make sure the following are installed:

1. Python 3.10+  
2. pip  
3. Virtual Environment (recommended)  

---

### Clone Repository

```bash
git clone <repository-url>
cd distributed-kv-store
```

---

### Create Virtual Environment

#### Windows

```powershell
python -m venv venv
venv\Scripts\activate
```

#### Linux / Mac

```bash
python3 -m venv venv
source venv/bin/activate
```

---

### Install Dependencies

```bash
pip install flask requests
```

---

## Usage

### 1. Start Worker Nodes

#### Machine A

##### Worker 1

```powershell
python worker.py --node-id node_5001 --port 5001 --host 0.0.0.0 --advertise-url http://<MACHINE_A_IP>:5001 --peers node_5002=http://<MACHINE_A_IP>:5002,node_5003=http://<MACHINE_B_IP>:5003
```

##### Worker 2

```powershell
python worker.py --node-id node_5002 --port 5002 --host 0.0.0.0 --advertise-url http://<MACHINE_A_IP>:5002 --peers node_5001=http://<MACHINE_A_IP>:5001,node_5003=http://<MACHINE_B_IP>:5003
```

---

#### Machine B

##### Worker 3

```powershell
python worker.py --node-id node_5003 --port 5003 --host 0.0.0.0 --advertise-url http://<MACHINE_B_IP>:5003 --peers node_5001=http://<MACHINE_A_IP>:5001,node_5002=http://<MACHINE_A_IP>:5002
```

---

### 2. Start Coordinator

Run on Machine A:

```powershell
python coordinator.py --port 6000 --host 0.0.0.0 --nodes node_5001=http://<MACHINE_A_IP>:5001,node_5002=http://<MACHINE_A_IP>:5002,node_5003=http://<MACHINE_B_IP>:5003
```

---

### 3. Client Operations

#### PUT Operation

```powershell
python kv_client.py --host http://<COORDINATOR_IP>:6000 put name Alice
```

#### GET Operation

```powershell
python kv_client.py --host http://<COORDINATOR_IP>:6000 get name
```

#### DELETE Operation

```powershell
python kv_client.py --host http://<COORDINATOR_IP>:6000 delete name
```

---

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/kv/<key>` | PUT | Store key-value pair |
| `/kv/<key>` | GET | Retrieve value |
| `/kv/<key>` | DELETE | Delete key |
| `/health` | GET | Node health information |
| `/topology` | GET | Cluster topology |
| `/nodes` | GET | Node status details |

---

## Consistency Configuration

The project uses Dynamo-style quorum consistency:

```text
N = Replication Factor
W = Write Quorum
R = Read Quorum
```

### Default Configuration

```text
N = 3
W = 2
R = 2
```

### Guarantee

```text
R + W > N
```

This ensures strong consistency.

---

## Leader Election

The system implements the Bully Algorithm:

1. Each node has a priority based on port number  
2. Highest-priority active node becomes leader  
3. Automatic re-election occurs on leader failure  

---

## Technologies Used

1. Python  
2. Flask  
3. Requests  
4. REST APIs  
5. Multithreading  
6. Consistent Hashing  
7. Distributed Systems Concepts  

---

## Future Enhancements

1. Persistent storage using Redis or LevelDB  
2. Docker and Kubernetes deployment  
3. Web dashboard for monitoring  
4. Vector clocks for conflict resolution  
5. gRPC-based communication  
6. Automatic data rebalancing  

---

## Conclusion

This project demonstrates the core concepts of distributed systems including replication, fault tolerance, leader election, quorum consistency, and distributed data partitioning across multiple physical systems.