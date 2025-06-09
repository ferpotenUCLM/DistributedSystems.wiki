
## 1. Introduction
The distributed calculator system is a robust solution that combines the **Ice (Internet Communications Engine)** middleware with the **Apache Kafka** streaming platform to provide basic mathematical operations in a decoupled and scalable architecture.

### Key Features:
- Basic mathematical operations (addition, subtraction, multiplication, division)
- Asynchronous communication using Kafka
- Error handling (including division by zero)
- Modular and extensible architecture
- Easy deployment and configuration

## 2. System Architecture

### 🔧 Used Technologies

- **Apache Kafka** – Messaging broker for sending/receiving requests and responses.
- **ZeroC Ice** – RPC middleware for performing remote operations.
- **Python / Java / C++** – (Specify what you're using)
- **Docker** (optional) – For local deployment and testing.
---


### 🔄 Sequence Diagram in Mermaid

```mermaid
sequenceDiagram
    participant Cliente
    participant Kafka_Req as Kafka (Requests)
    participant Gateway
    participant Ice_Service
    participant Kafka_Res as Kafka (Responses)
    
    Cliente->>Kafka_Req: JSON Request (op1)
    Kafka_Req->>Gateway: Consume mensaje
    Gateway->>Ice_Service: sum(5.0, 10.4)
    Ice_Service-->>Gateway: 15.4
    Gateway-->>Kafka_Res: JSON Response (op1)
    Kafka_Res-->>Cliente: Entrega resultado
```

### Communication Flow
1. Client sends JSON request to topic `calculator_requests`
2. Gateway consumes messages and executes operation on Ice server
3. Server processes the mathematical operation
4. Gateway sends result to topic `calculator_responses`
5. Client receives response in JSON format

## 3. System Requirements

### 3.1. Software Dependencies
- Python 3.7+
- Apache Kafka 2.8+
- ZeroC Ice 3.7+
- Python Libraries:
- `confluent-kafka`
- `zeroc-ice`

### 3.2. Kafka Configuration
```bash
# Create required topics
.\bin\windows\kafka-topics.bat --create --topic calculator_requests --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --topic calculator_responses --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## 4. System Components

### 4.1. Ice Server (`server.py`)
**Responsibility:** Implements the mathematical calculation logic.

```python
class CalculatorI(Demo.Calculator):
  def sum(self, op1, op2, current=None):
    return op1 + op2

def div(self, op1, op2, current=None):
  if op2 == 0.0:
    raise Demo.DivisionByZero(reason="Division by zero")
    return op1 / op2
```

**Start server:**
```bash
python server.py
```

### 4.2. Kafka Gateway (`gateway.py`)
**Responsibility:** Acts as a bridge between Kafka and the Ice server.

```python
class KafkaCalculatorGateway: 
def process_request(self, msg): 
try: 
data = json.loads(msg.value().decode('utf-8')) 
#...validation and processing... 

if operation == "sum": 
result = self.calculator.sum(op1, op2) 
#...other operations... 

response = {"id": req_id, "status": True, "result": result} 
except Exception as e: 
response = {"id": req_id, "status": False, "error": str(e)}
```

**Start gateway:**
```bash
python gateway.py
```

### 4.3. Client (Producer/Consumer)
**Request Format:**
```json
{
"id": "operation-123",
"operation": "sum",
"args": {
"op1": 5.0,
"op2": 10.4
}
}
```

**Successful Response Format:**
```json
{
"id": "operation-123",
"status": true,
"result": 15.4
}
```

**Error Response Format:**
```json
{
"id": "operation-456",
"status": false,
"error": "Demo.DivisionByZero: reason: 'Division by zero'"
}
```

## 5. Supported Operations

| Operation | Name in JSON | Required Parameters |
|--------------|----------------|------------------------|
| Sum | `sum` | `op1`, `op2` |
| Subtraction | `sub` | `op1`, `op2` |
| Multiplication | `mult` | `op1`, `op2` |
| Division | `div` | `op1`, `op2` |

## 6. Advanced Configuration

### 6.1. Ice Server Endpoint
Modify in `gateway.py`:
```python
ice_proxy="calculator:default -p 10000"
```

### 6.2. Kafka Configuration
Adjust in `gateway.py`:
```python
config = {
'bootstrap.servers': 'localhost:9092',
'group.id': 'calculator-group',
'auto.offset.reset': 'earliest'
}
```

### 6.3. Port Configuration
Change Ice port in `server.py`:
```python
adapter = self.communicator().createObjectAdapterWithEndpoints(
"CalculatorAdapter", "default -p 10000")
```

## 7. Usage Examples

### 7.1. Sending Requests
```bash
# Sum
echo {"id":"op1","operation":"sum","args":{"op1":5.0,"op2":10.4}} | .\bin\windows\kafka-console-producer.bat --topic calculator_requests --bootstrap-server localhost:9092

# Division (will generate error)
echo {"id":"op2","operation":"div","args":{"op1":10.0,"op2":0.0}} | .\bin\windows\kafka-console-producer.bat --topic calculator_requests --bootstrap-server localhost:9092
```

### 7.2. Response Monitoring
```bash
.\bin\windows\kafka-console-consumer.bat --topic calculator_responses -