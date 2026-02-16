"""
Order Generator - Produces synthetic customer orders.

Generates realistic orders with:
- Market and limit orders
- Buy and sell sides
- Varying quantities
- Realistic timing
"""

import json
import time
import random
import argparse
import uuid
from typing import Dict, List
from kafka import KafkaProducer
from kafka.errors import KafkaError


SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "WMT"]
SIDES = ["BUY", "SELL"]
ORDER_TYPES = ["MARKET", "LIMIT"]


class OrderGenerator:
    def __init__(self, kafka_brokers: str, local_mode: bool = False):
        self.kafka_brokers = kafka_brokers
        self.local_mode = local_mode
        self.producer = self._create_producer()
        
    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer."""
        config = {
            'bootstrap_servers': self.kafka_brokers.split(','),
            'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
            'acks': 'all',
            'retries': 3
        }
        
        if not self.local_mode:
            config.update({
                'security_protocol': 'SASL_SSL',
                'sasl_mechanism': 'AWS_MSK_IAM',
                'sasl_oauth_token_provider': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
            })
        
        return KafkaProducer(**config)
    
    def generate_order(self) -> Dict:
        """Generate a single order."""
        symbol = random.choice(SYMBOLS)
        side = random.choice(SIDES)
        order_type = random.choices(ORDER_TYPES, weights=[0.7, 0.3])[0]  # 70% market, 30% limit
        
        # Quantity: 100 to 1000 shares in increments of 100
        qty = random.randint(1, 10) * 100
        
        order = {
            "order_id": str(uuid.uuid4()),
            "account_id": f"A{random.randint(1000, 9999)}",
            "symbol": symbol,
            "side": side,
            "order_type": order_type,
            "qty": qty,
            "ts": int(time.time() * 1000)
        }
        
        # Add limit price for limit orders (will be set by fill generator based on current market)
        if order_type == "LIMIT":
            order["limit_price"] = None  # Fill generator will determine if marketable
        
        return order
    
    def send_order(self, order: Dict):
        """Send order to Kafka."""
        try:
            future = self.producer.send('orders.v1', value=order)
            future.get(timeout=10)
        except KafkaError as e:
            print(f"Failed to send order: {e}")
    
    def run(self, duration_seconds: int = 300, orders_per_minute: int = 100):
        """Run order generator."""
        print(f"Starting order generator...")
        print(f"Duration: {duration_seconds}s")
        print(f"Rate: {orders_per_minute} orders/minute")
        
        interval = 60.0 / orders_per_minute
        start_time = time.time()
        order_count = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                order = self.generate_order()
                self.send_order(order)
                
                order_count += 1
                if order_count % 100 == 0:
                    print(f"Sent {order_count} orders...")
                
                time.sleep(interval)
        
        except KeyboardInterrupt:
            print("\nStopping order generator...")
        
        finally:
            self.producer.flush()
            self.producer.close()
            print(f"Order generator stopped. Sent {order_count} orders.")


def lambda_handler(event, context):
    """AWS Lambda handler."""
    kafka_brokers = event.get('kafka_brokers')
    duration = event.get('duration_seconds', 60)
    rate = event.get('orders_per_minute', 100)
    
    generator = OrderGenerator(kafka_brokers, local_mode=False)
    generator.run(duration_seconds=duration, orders_per_minute=rate)
    
    return {
        'statusCode': 200,
        'body': json.dumps('Order generation completed')
    }


def main():
    parser = argparse.ArgumentParser(description="Order Generator")
    parser.add_argument("--kafka-brokers", default="localhost:9092", help="Kafka bootstrap brokers")
    parser.add_argument("--duration", type=int, default=300, help="Duration in seconds")
    parser.add_argument("--rate", type=int, default=100, help="Orders per minute")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    generator = OrderGenerator(args.kafka_brokers, args.local)
    generator.run(duration_seconds=args.duration, orders_per_minute=args.rate)


if __name__ == "__main__":
    main()
