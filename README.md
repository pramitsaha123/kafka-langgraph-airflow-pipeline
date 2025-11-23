# Kafka + LangGraph Intelligent Support Ticket Pipeline

An intelligent support ticket processing system that combines Apache Airflow, Kafka messaging, and LangGraph agents for automated ticket classification, routing, and response generation.

## 🎯 Project Overview

This project demonstrates a production-ready event-driven architecture for support ticket management:

- **Event-Driven Architecture**: Kafka-based message streaming for ticket ingestion
- **Intelligent Agent Processing**: LangGraph multi-step agent workflow for ticket analysis
- **Automated Classification**: AI-powered ticket categorization (authentication, billing, feature requests, general)
- **Smart Routing**: Priority-based and category-based ticket routing to appropriate teams
- **Automated Responses**: Contextual response generation based on ticket type
- **Airflow Orchestration**: Scalable pipeline scheduling and monitoring
- **Docker Integration**: Full containerization for easy deployment

## 📦 Project Structure

```
airflow-docker/
├── docker-compose.yaml           # Docker services configuration (Airflow, Kafka, Zookeeper)
├── dags/
│   └── kafka_airflow_langgraph.py  # Main DAG with Kafka + LangGraph integration
├── config/
│   └── airflow.cfg               # Airflow configuration
├── logs/                         # Task execution logs
├── plugins/                      # Custom operators and plugins
└── README.md                     # This file
```

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Basic knowledge of Apache Airflow

### Installation & Setup

1. **Navigate to the project directory:**
   ```bash
   cd c:\Users\prami\Work\PythonWorks\airflow-docker
   ```

2. **Install Python dependencies:**
   ```bash
   pip install kafka-python apache-airflow langgraph langchain-openai langchain-core
   ```

3. **Start the Docker services:**
   ```bash
   docker-compose up -d
   ```

4. **Access the Airflow Web UI:**
   - Open your browser and navigate to `http://localhost:8080`
   - Default credentials: `airflow` / `airflow`

5. **Enable and run the DAG:**
   - Toggle the `kafka_langgraph_pipeline` DAG to active state
   - Click the play button to trigger a manual run
   - The pipeline will produce tickets, process them through the LangGraph agent, and display results

## 📊 Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Airflow DAG Scheduler                      │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  Task 1: Produce Tickets          Task 2: Process Tickets    │
│  ├── Create 4 sample tickets      ├── Consume from Kafka     │
│  └── Send to Kafka topic          └── Run LangGraph Agent    │
│                                                               │
└─────────────────────────────────────────────────────────────┘
                         ↓
              ┌──────────────────────┐
              │   Kafka Broker       │
              │  Topic: support-     │
              │        tickets       │
              └──────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────────┐
│              LangGraph Agent Workflow                         │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │   Classify   │→ │    Route     │→ │   Respond    │→ END │
│  │   Ticket     │  │   Ticket     │  │  Generate    │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
│                                                               │
└─────────────────────────────────────────────────────────────┘
```

## 🔧 Core Components

### 1. Kafka Producer (`produce_tickets()`)
**Generates sample support tickets and publishes them to Kafka**

Sample tickets:
- **ID 1**: Account lockout (HIGH priority) → Category: authentication
- **ID 2**: Password reset request (MEDIUM priority) → Category: authentication
- **ID 3**: Billing issue (HIGH priority) → Category: billing
- **ID 4**: Feature request (LOW priority) → Category: feature_request

**Key Features:**
- Sends JSON-serialized ticket objects to the `support-tickets` topic
- Uses Docker service name `kafka:29092` for container communication
- Properly flushes producer to ensure delivery

### 2. LangGraph Agent (`create_ticket_agent()`)
**Multi-stage agent workflow for intelligent ticket processing**

**Agent State (TicketState TypedDict):**
- `ticket_id`: Unique identifier
- `text`: Ticket content
- `priority`: Priority level (high, medium, low)
- `category`: Classification result
- `response`: Generated response
- `route`: Destination team
- `messages`: Message history

**Three-Node Workflow:**

#### Node 1: Classify
- Analyzes ticket text using keyword matching
- Categories: `authentication`, `billing`, `feature_request`, `general`
- Updates state with classification result

#### Node 2: Route
- Routes tickets based on priority and category
- Routes: `urgent_queue` (high priority), `billing_team` (billing), `support_team` (authentication), `general_queue` (other)
- Ensures appropriate team assignment

#### Node 3: Respond
- Generates contextual automated response
- Different response templates for each category:
  - **Authentication**: Password reset instructions
  - **Billing**: Team notification + 24-hour SLA
  - **Feature Request**: Roadmap acknowledgement
  - **General**: Support commitment

### 3. Kafka Consumer (`consume_and_process_tickets()`)
**Reads tickets from Kafka and processes with LangGraph agent**

**Key Features:**
- Auto-offset reset to `earliest` for processing all messages
- 10-second consumer timeout
- Invokes complete agent workflow for each ticket
- Displays classification, routing, and response results
- Gracefully closes connection after processing

### 4. Airflow DAG (`kafka_langgraph_pipeline`)
**Orchestrates the entire pipeline with scheduling**

**DAG Configuration:**
- **Owner**: airflow
- **Schedule**: Every hour (`timedelta(hours=1)`)
- **Start Date**: 2024-01-01
- **Retries**: 1 with 5-minute delay
- **Catchup**: Disabled

**Task Dependency:**
```
produce_task >> process_task
```

**Execution Flow:**
1. Produce tickets to Kafka
2. Wait for task completion
3. Consume and process tickets with agent

## 📋 Installation & Dependencies

### Required Packages

```
kafka-python>=2.0.0        # Kafka client library
apache-airflow>=2.7.0      # Workflow orchestration
langgraph>=0.0.1           # Agent framework
langchain-openai>=0.1.0    # LLM integration
langchain-core>=0.1.0      # LangChain core utilities
```

Install with:
```bash
pip install kafka-python apache-airflow langgraph langchain-openai langchain-core
```

### Docker Services (via docker-compose)
- **Airflow Webserver**: http://localhost:8080
- **Airflow Scheduler**: Runs DAG scheduling
- **Kafka Broker**: Message streaming at kafka:29092
- **Zookeeper**: Kafka coordination

## ⚙️ Configuration

### Kafka Configuration
- **Bootstrap Servers**: `kafka:29092` (Docker service name)
- **Topic**: `support-tickets`
- **Message Format**: JSON serialized

### Airflow Configuration
- **Database**: SQLite (configurable in config/airflow.cfg)
- **Executor**: Sequential (configurable for distributed execution)
- **Logging**: File-based (logs/ directory)

### Customization

**Change Kafka Topic:**
```python
KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']
# Update 'support-tickets' to your topic name
producer.send('your-topic-name', value=ticket)
```

**Adjust Schedule:**
```python
dag = DAG(
    'kafka_langgraph_pipeline',
    schedule=timedelta(hours=2),  # Every 2 hours instead
    # ...
)
```

**Add Custom Tickets:**
```python
tickets = [
    {"id": 5, "text": "Your custom ticket", "priority": "high"},
    # ...
]
```

**Modify Classification Logic:**
```python
def classify_ticket(state: TicketState):
    text = state['text'].lower()
    
    # Add custom keyword matching
    if 'your_keyword' in text:
        category = 'your_category'
    # ...
```

## 📈 Monitoring & Debugging

### Airflow Web UI
- **DAG View**: Monitor pipeline execution
- **Graph View**: Visualize task dependencies
- **Tree View**: Historical run tracking
- **Logs**: Task-specific execution logs

### View Logs
```bash
# Airflow webserver logs
docker-compose logs -f airflow-webserver

# Airflow scheduler logs
docker-compose logs -f airflow-scheduler

# Kafka broker logs
docker-compose logs -f kafka
```

### Check Kafka Messages
```bash
# List topics
docker-compose exec kafka kafka-topics --list --bootstrap-server kafka:29092

# View messages
docker-compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 \
  --topic support-tickets --from-beginning
```

### Common Issues

**Issue**: Producer can't connect to Kafka
- **Solution**: Ensure `KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']` uses Docker service name, not localhost

**Issue**: Tickets not being consumed
- **Solution**: Check consumer timeout (10000ms default) and ensure producer completed successfully

**Issue**: LangGraph agent not processing
- **Solution**: Verify LangGraph installation with `pip list | grep langgraph`

**Issue**: DAG not appearing in Airflow UI
- **Solution**: Check DAG file location is `dags/` and Python syntax is valid

## 🧪 Testing & Standalone Execution

### Run Pipeline Standalone (without Airflow)
```bash
cd dags
python kafka_airflow_langgraph.py
```

This executes the complete pipeline:
1. Produces 4 sample tickets to Kafka
2. Consumes and processes each with LangGraph agent
3. Displays classification, routing, and response results

### Test Individual Components
```python
# Test classification
from kafka_airflow_langgraph import classify_ticket, TicketState

ticket_state = {
    "ticket_id": 1,
    "text": "I can't log in to my account",
    "priority": "high",
    "category": "",
    "response": "",
    "route": "",
    "messages": []
}

result = classify_ticket(ticket_state)
print(result['category'])  # Output: authentication
```

## 🔄 Extending the Pipeline

### Add Custom Classification Rules
```python
def classify_ticket(state: TicketState):
    text = state['text'].lower()
    
    if 'urgent' in text or 'emergency' in text:
        category = 'emergency'
    elif 'password' in text or 'login' in text:
        category = 'authentication'
    # ... add more rules
    
    return {"category": category, "messages": [HumanMessage(content=f"Classified as {category}")]}
```

### Add Additional Agent Nodes
```python
def escalate_ticket(state: TicketState):
    """New node: Escalate high-priority tickets"""
    if state['priority'] == 'high':
        escalation = 'escalated_to_manager'
    else:
        escalation = 'none'
    return {"escalation": escalation, ...}

# In create_ticket_agent():
workflow.add_node("escalate", escalate_ticket)
workflow.add_edge("respond", "escalate")
workflow.add_edge("escalate", END)
```

### Integrate with LLM (Optional)
```python
from langchain_openai import ChatOpenAI

llm = ChatOpenAI(model="gpt-3.5-turbo")

def classify_ticket_with_llm(state: TicketState):
    """Use LLM for intelligent classification"""
    prompt = f"Classify this support ticket: {state['text']}"
    response = llm.invoke(prompt)
    category = extract_category_from_response(response)
    return {"category": category, ...}
```

## 📚 Learning Resources

### Apache Airflow
- [Official Airflow Documentation](https://airflow.apache.org/)
- [Airflow DAG Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [PythonOperator Guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/operator/python.html)

### Apache Kafka
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka-Python Client](https://kafka-python.readthedocs.io/)

### LangGraph & LangChain
- [LangGraph Documentation](https://github.com/langchain-ai/langgraph)
- [LangChain Documentation](https://python.langchain.com/)
- [Building Agents with LangGraph](https://langchain-ai.github.io/langgraph/)

## 🛑 Stopping Services

```bash
# Stop all Docker services
docker-compose down

# Stop and remove all data
docker-compose down -v
```

## ❓ FAQ

**Q: How do I process more tickets?**
A: Add more entries to the `tickets` list in `produce_tickets()` function

**Q: Can I run multiple consumer instances?**
A: Yes! Kafka supports consumer groups for parallel processing. Modify the `group_id` parameter in KafkaConsumer

**Q: How do I persist ticket data?**
A: Add a database write step in `generate_response()` to store results in PostgreSQL, MongoDB, etc.

**Q: Can I use a real LLM for classification?**
A: Yes! Replace keyword matching with LangChain LLM calls for advanced NLP

**Q: How do I change the ticket priority levels?**
A: Modify the `priority` values in the tickets list or adjust routing logic in `route_ticket()`

---

**Created**: November 21, 2025  
**Airflow Version**: 2.x  
**Kafka Version**: 3.x  
**Status**: Production-Ready Demo Project
