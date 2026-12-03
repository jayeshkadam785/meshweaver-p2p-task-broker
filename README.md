# MeshWeaver: Zero-Dependency P2P Async Task Broker

## 1. Project Overview

**MeshWeaver** is a lightweight Peer-to-Peer (P2P) asynchronous task broker developed using Python.

It allows multiple computers (nodes/peers) to communicate and share tasks without requiring a central server or external Python libraries.

Each peer can:
- Send tasks to other connected peers.
- Receive and execute tasks.
- Execute multiple tasks asynchronously.
- Discover other connected peers.
- Handle unreachable peers using local execution as a fallback.

### Main Objective

The main objective is to distribute tasks between connected computers and execute them efficiently using Python's asynchronous programming.

---

## 2. Technologies Used

| Technology | Purpose |
|---|---|
| Python 3.10+ | Main programming language |
| asyncio | Asynchronous task execution |
| TCP | Communication between peers |
| JSON | Data exchange between peers |
| Semaphore | Controls concurrent task execution |
| unittest | Project testing |

**Important:** This project uses only Python's built-in standard library. No external packages are required.

---

## 3. Project Architecture

MeshWeaver follows a decentralized Peer-to-Peer architecture.

There is no central server. Every peer can work as both a task sender and a task executor.

### Architecture Flowchart

```mermaid
flowchart TD
    A[Peer 1: Task Request] --> B[MeshWeaver Scheduler]
    B --> C[Check Known Peers]
    C --> D[Sort Peers by Reported Load]
    D --> E[Select Available Peer]
    E --> F[Send Task using TCP and JSON]
    F --> G{Peer Reachable?}
    G -->|Yes| H[Remote Peer Receives Task]
    G -->|No| I[Remove Unreachable Peer]
    I --> J{Another Peer Available?}
    J -->|Yes| E
    J -->|No| K[Execute Task Locally]
    H --> L[Execute Task using asyncio]
    L --> M[Send Result]
    M --> N[Return Result to Requester]
    K --> N
```

---

## 4. How Does MeshWeaver Work?

### Step 1: Start Peers

Multiple peers start their own TCP servers.

Each peer gets its own host and port.

### Step 2: Register Tasks

A peer registers functions using the `@task` decorator.

Example:

```python
@peer.task()
async def square(number):
    return number * number
```

### Step 3: Connect Peers

Peers connect to each other using their host and port.

They exchange basic information through JSON messages.

### Step 4: Submit Tasks

A peer submits a task using:

```python
result = await peer.submit("square", 5)
```

The scheduler checks known peers and their reported workload.

### Step 5: Execute Tasks

The selected peer receives the task and executes its registered function.

Python's `asyncio` supports asynchronous execution.

A semaphore controls the maximum number of concurrent tasks.

### Step 6: Return Results

The executing peer sends the result back through TCP using JSON.

The requesting peer receives the result.

---

## 5. Task Execution Flowchart

```mermaid
flowchart TD
    A[Start] --> B[Register Task]
    B --> C[Submit Task]
    C --> D{Known Remote Peers?}
    D -->|No| E[Execute Locally]
    D -->|Yes| F[Select Peer with Lowest Reported Load]
    F --> G[Send Task Request]
    G --> H{Connection Successful?}
    H -->|Yes| I[Execute on Remote Peer]
    H -->|No| J[Remove Failed Peer]
    J --> K{More Peers Available?}
    K -->|Yes| F
    K -->|No| E
    I --> L[Receive Result]
    E --> L
    L --> M[Return Result]
    M --> N[End]
```

**Note:** If a remote task executes but returns an error, MeshWeaver reports the task error. It does not automatically retry that failed task on another peer.

---

## 6. Peer-to-Peer Communication

MeshWeaver uses TCP communication.

JSON is used to exchange messages between peers.

Example JSON task request:

```json
{
    "type": "task",
    "name": "square",
    "args": [5],
    "kwargs": {}
}
```

Example JSON response:

```json
{
    "ok": true,
    "result": 25
}
```

The communication process:

1. Sender creates a task request.
2. Request is converted into JSON.
3. JSON data is sent through TCP.
4. Receiver processes the request.
5. Receiver executes the registered function.
6. Result is converted into JSON.
7. Result is sent back to the sender.

---

## 7. Asynchronous Task Management

MeshWeaver uses Python's `asyncio` library.

Asynchronous programming allows tasks to make progress without blocking the entire event loop while waiting for operations such as network communication.

The project also uses `asyncio.Semaphore` to control concurrent task execution.

Example:

```python
async def process_task(number):
    return number * number
```

### Concurrent Task Execution Flowchart

```mermaid
flowchart TD
    A[Multiple Task Requests] --> B[asyncio.gather]
    B --> C[Create Concurrent Operations]
    C --> D[Semaphore Controls Execution]
    D --> E[Execute Task]
    E --> F[Collect Results]
    F --> G[Return Results in Input Order]
```

---

## 8. Fault Handling

MeshWeaver includes basic peer failure handling.

When a peer becomes unreachable:

1. The connection error is detected.
2. The unreachable peer is removed from the peer list.
3. The scheduler tries another known peer.
4. If no reachable peer is available, the task runs locally.

This helps the system continue processing tasks when a remote peer is unavailable.

**Current limitation:** It does not provide persistent task storage or automatic recovery from a task handler failure.

---

## 9. Project Structure

```text
meshweaver-p2p-task-broker/
│
├── meshweaver.py
│   └── Main implementation
│
├── test_meshweaver.py
│   └── Automated test cases
│
├── README.md
│   └── Project documentation
│
├── requirements.txt
│   └── Dependency information
│
└── .gitignore
    └── Files ignored by Git
```

---

## 10. How to Run the Project

### Requirements

- Python 3.10 or higher
- Git (optional)

### Step 1: Clone Repository

```bash
git clone https://github.com/jayeshkadam785/meshweaver-p2p-task-broker.git
```

### Step 2: Open Project Folder

```bash
cd meshweaver-p2p-task-broker
```

### Step 3: Run Project

```bash
python meshweaver.py
```

### Step 4: Run Tests

```bash
python -m unittest test_meshweaver -v
```

No external package installation is required.

---

## 11. Testing

The project includes automated tests using Python's `unittest` framework.

| Test Case | Purpose |
|---|---|
| Local Execution | Checks local task execution |
| Remote Execution | Checks task execution on another peer |
| Map Operation | Checks concurrent task submission and result order |
| Task Error | Checks remote task error handling |
| Unknown Task | Checks unregistered task handling |
| Peer Failure | Checks unreachable peer handling and local fallback |
| Peer Discovery | Checks discovery of other connected peers |

---

## 12. My Role and Responsibilities

**Role:** Async Task Management Developer  
**Domain:** Python Backend Development

My responsibilities include:

- Understanding asynchronous programming using Python.
- Working with task execution and management.
- Understanding peer-to-peer communication.
- Working with concurrent task execution.
- Understanding error handling and task distribution.
- Testing and debugging project functionality.

### My Contribution in Simple Words

My role is to manage how tasks are executed in the system.

I work with Python's `asyncio` to help multiple tasks run concurrently. I also focus on task execution, peer communication, and error handling.

---

## 13. Advantages

- No central server required.
- No external Python dependencies.
- Supports asynchronous task execution.
- Allows communication between peers.
- Supports basic peer discovery.
- Provides local execution fallback.
- Includes automated testing.

---

## 14. Current Limitations

- Uses known-peer discovery and basic peer information exchange.
- Does not include automatic UDP peer discovery.
- Does not have a persistent task queue.
- Does not provide encrypted communication.
- Does not automatically retry tasks that fail during execution.
- Peer workload information is based on the last reported load.

---

## 15. Future Scope

The project can be improved by adding:

- Automatic peer discovery using UDP.
- Heartbeat-based peer monitoring.
- Secure communication using TLS.
- Persistent task queue.
- Better workload and capability-based scheduling.
- Task cancellation and retry mechanisms.
- Performance monitoring dashboard.

---

## 16. Conclusion

MeshWeaver demonstrates how multiple computers can communicate and share tasks using a decentralized Peer-to-Peer architecture.

By using Python, asyncio, TCP, and JSON, the project provides a lightweight approach to asynchronous task distribution without external dependencies.

It provides practical experience in Python backend development, asynchronous programming, networking, and distributed systems.

---

**Project:** MeshWeaver – Zero-Dependency P2P Async Task Broker  
**Language:** Python  
**Architecture:** Peer-to-Peer (P2P)  
**Repository:** https://github.com/jayeshkadam785/meshweaver-p2p-task-broker
