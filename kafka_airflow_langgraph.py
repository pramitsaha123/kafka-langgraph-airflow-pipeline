# Requirements:
# pip install kafka-python apache-airflow langgraph langchain-openai langchain-core

import json
from datetime import datetime, timedelta
from kafka import KafkaProducer, KafkaConsumer
from airflow import DAG
from airflow.operators.python import PythonOperator
from langgraph.graph import StateGraph, END
from langchain_core.messages import HumanMessage
from typing import TypedDict, Annotated
import operator

# =============================================================================
# CONFIGURATION - Use Docker service name for inter-container communication
# =============================================================================
KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']  # Changed from localhost:9092

# =============================================================================
# 1. KAFKA PRODUCER - Simulates incoming support tickets
# =============================================================================

def produce_tickets():
    """Send sample support tickets to Kafka"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,  # Fixed: was localhost:9092
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    tickets = [
        {"id": 1, "text": "My account is locked, I can't log in", "priority": "high"},
        {"id": 2, "text": "How do I reset my password?", "priority": "medium"},
        {"id": 3, "text": "Billing issue - double charged", "priority": "high"},
        {"id": 4, "text": "Feature request: dark mode", "priority": "low"},
    ]
    
    for ticket in tickets:
        producer.send('support-tickets', value=ticket)
        print(f"Produced ticket: {ticket['id']}")
    
    producer.flush()
    producer.close()

# =============================================================================
# 2. LANGGRAPH AGENT - Processes and routes tickets
# =============================================================================

class TicketState(TypedDict):
    ticket_id: int
    text: str
    priority: str
    category: str
    response: str
    route: str
    messages: Annotated[list, operator.add]

def classify_ticket(state: TicketState):
    """Agent node: Classify ticket category"""
    text = state['text'].lower()
    
    if 'password' in text or 'login' in text or 'account' in text:
        category = 'authentication'
    elif 'billing' in text or 'charged' in text or 'payment' in text:
        category = 'billing'
    elif 'feature' in text or 'request' in text:
        category = 'feature_request'
    else:
        category = 'general'
    
    print(f"Classified ticket {state['ticket_id']} as: {category}")
    return {"category": category, "messages": [HumanMessage(content=f"Classified as {category}")]}

def route_ticket(state: TicketState):
    """Agent node: Route ticket based on priority and category"""
    category = state['category']
    priority = state['priority']
    
    if priority == 'high':
        route = 'urgent_queue'
    elif category == 'billing':
        route = 'billing_team'
    elif category == 'authentication':
        route = 'support_team'
    else:
        route = 'general_queue'
    
    print(f"Routed ticket {state['ticket_id']} to: {route}")
    return {"route": route, "messages": [HumanMessage(content=f"Routed to {route}")]}

def generate_response(state: TicketState):
    """Agent node: Generate automated response"""
    category = state['category']
    
    responses = {
        'authentication': "We've detected an authentication issue. Please try resetting your password at support.example.com/reset",
        'billing': "Our billing team has been notified. You'll receive a response within 24 hours.",
        'feature_request': "Thank you for your suggestion! We've added it to our product roadmap.",
        'general': "Thank you for contacting us. A support agent will respond shortly."
    }
    
    response = responses.get(category, "Your ticket has been received.")
    print(f"Generated response for ticket {state['ticket_id']}")
    return {"response": response, "messages": [HumanMessage(content=response)]}

def create_ticket_agent():
    """Build the LangGraph agent workflow"""
    workflow = StateGraph(TicketState)
    
    # Add nodes
    workflow.add_node("classify", classify_ticket)
    workflow.add_node("route", route_ticket)
    workflow.add_node("respond", generate_response)
    
    # Define flow
    workflow.set_entry_point("classify")
    workflow.add_edge("classify", "route")
    workflow.add_edge("route", "respond")
    workflow.add_edge("respond", END)
    
    return workflow.compile()

# =============================================================================
# 3. KAFKA CONSUMER + AGENT - Process tickets from Kafka
# =============================================================================

def consume_and_process_tickets():
    """Consume tickets from Kafka and process with LangGraph agent"""
    consumer = KafkaConsumer(
        'support-tickets',
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,  # Fixed: was localhost:9092
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        consumer_timeout_ms=10000
    )
    
    agent = create_ticket_agent()
    
    for message in consumer:
        ticket = message.value
        print(f"\n--- Processing ticket {ticket['id']} ---")
        
        # Run agent workflow
        result = agent.invoke({
            "ticket_id": ticket['id'],
            "text": ticket['text'],
            "priority": ticket['priority'],
            "category": "",
            "response": "",
            "route": "",
            "messages": []
        })
        
        print(f"Final result: Category={result['category']}, Route={result['route']}")
        print(f"Response: {result['response']}\n")
    
    consumer.close()

# =============================================================================
# 4. AIRFLOW DAG - Orchestrates the entire pipeline
# =============================================================================

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'kafka_langgraph_pipeline',
    default_args=default_args,
    description='Process support tickets with Kafka and LangGraph agents',
    schedule=timedelta(hours=1),
    catchup=False,
)
 
# Task 1: Produce tickets to Kafka
produce_task = PythonOperator(
    task_id='produce_tickets',
    python_callable=produce_tickets,
    dag=dag,
)

# Task 2: Consume and process with LangGraph
process_task = PythonOperator(
    task_id='process_tickets',
    python_callable=consume_and_process_tickets,
    dag=dag,
)

# Define task dependencies
produce_task >> process_task

# =============================================================================
# 5. STANDALONE EXECUTION (for testing without Airflow)
# =============================================================================

if __name__ == "__main__":
    print("=== Starting Kafka + LangGraph Demo ===\n")
    
    # Step 1: Produce tickets
    print("Step 1: Producing tickets to Kafka...")
    produce_tickets()
    
    # Step 2: Consume and process
    print("\nStep 2: Consuming and processing tickets with LangGraph agent...")
    consume_and_process_tickets()
    
    print("\n=== Demo Complete ===")