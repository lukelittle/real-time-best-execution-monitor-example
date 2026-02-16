"""
Fill Generator - Simulates order executions.

Consumes orders and generates fills based on:
- Current NBBO
- Routing mode (best vs. bad)
- Venue characteristics
"""

import json
import time
import random
import argparse
import uuid
from typing import Dict, Optional
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError


VENUES = ["XNAS", "XNYS", "BATS", "EDGX", "IEX"]

# Venue quality profiles (for "best" routing mode)
VENUE_QUALITY = {
    "XNAS": {"price_improvement_prob": 0.50, "spread_factor": 1.0},
    "XNYS": {"price_improvement_prob": 0.45, "spread_factor": 1.1},
    "BATS": {"price_improvement_prob": 0.40, "spread_factor": 1.2},
    "EDGX": {"price_improvement_prob": 0.35, "spread_factor": 1.3},
    "IEX": {"price_improvement_prob": 0.55, "spread_factor": 0.9}  # IEX often best
}


class FillGenerator:
    def __init__(self, kafka_brokers: str, routing_mode: str = "best", local_mode: bool = False):
        self.kafka_brokers = kafka_brokers
        self.routing_mode = routing_mode
        self.local_mode = local_mode
        self.consumer = self._create_consumer()
        self.producer = self._create_producer()
        self.nbbo_cache = {}  # Cache latest NBBO per symbol
        
    def _create_consumer(self) -> KafkaConsumer:
        """Create Kafka consumer for orders and NBBO."""
        config = {
            'bootstrap_servers': self.kafka_brokers.split(','),
            'group_id': 'fill-generator',
            'auto_offset_reset': 'latest',
            'value_deserializer': lambda m: json.loads(m.decode('utf-8'))
        }
        
        if not self.local_mode:
            config.update({
                'security_protocol': 'SASL_SSL',
                'sasl_mechanism': 'AWS_MSK_IAM',
                'sasl_oauth_token_provider': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
            })
        
        consumer = KafkaConsumer(**config)
        consumer.subscribe(['orders.v1', 'nbbo.v1'])
        return consumer
    
    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer for fills."""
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
    
    def update_nbbo_cache(self, nbbo: Dict):
        """Update NBBO cache with latest values."""
        symbol = nbbo['symbol']
        self.nbbo_cache[symbol] = nbbo
    
    def select_venue(self, order: Dict) -> str:
        """Select venue based on routing mode."""
        if self.routing_mode == "best":
            # Route to best venue (IEX or NASDAQ typically)
            return random.choices(
                VENUES,
                weights=[0.30, 0.25, 0.20, 0.15, 0.10],  # Favor XNAS and XNYS
                k=1
            )[0]
        else:  # "bad" mode
            # Route to worse venues
            return random.choices(
                VENUES,
                weights=[0.10, 0.15, 0.25, 0.30, 0.20],  # Favor EDGX and BATS
                k=1
            )[0]
    
    def compute_execution_price(self, order: Dict, venue: str, nbbo: Dict) -> float:
        """Compute execution price based on order, venue, and NBBO."""
        side = order['side']
        nbb = nbbo['nbb']
        nbo = nbbo['nbo']
        mid = nbbo['mid']
        
        venue_profile = VENUE_QUALITY[venue]
        
        if self.routing_mode == "best":
            # Good routing: often get price improvement
            if random.random() < venue_profile['price_improvement_prob']:
                # Price improvement: execute inside the spread
                if side == "BUY":
                    # Buy below the offer
                    improvement = random.uniform(0.001, 0.01)
                    exec_price = min(nbo - improvement, mid)
                else:  # SELL
                    # Sell above the bid
                    improvement = random.uniform(0.001, 0.01)
                    exec_price = max(nbb + improvement, mid)
            else:
                # Execute at NBBO
                exec_price = nbo if side == "BUY" else nbb
        else:  # "bad" routing mode
            # Bad routing: often execute at worse prices
            if side == "BUY":
                # Buy at or above the offer
                slippage = random.uniform(0.0, 0.03) * venue_profile['spread_factor']
                exec_price = nbo + slippage
            else:  # SELL
                # Sell at or below the bid
                slippage = random.uniform(0.0, 0.03) * venue_profile['spread_factor']
                exec_price = nbb - slippage
        
        return round(exec_price, 2)
    
    def generate_fill(self, order: Dict) -> Optional[Dict]:
        """Generate fill for an order."""
        symbol = order['symbol']
        
        # Check if we have NBBO for this symbol
        if symbol not in self.nbbo_cache:
            print(f"No NBBO available for {symbol}, skipping order {order['order_id']}")
            return None
        
        nbbo = self.nbbo_cache[symbol]
        
        # Select venue
        venue = self.select_venue(order)
        
        # Compute execution price
        exec_price = self.compute_execution_price(order, venue, nbbo)
        
        # Create fill
        fill = {
            "fill_id": str(uuid.uuid4()),
            "order_id": order['order_id'],
            "symbol": symbol,
            "side": order['side'],
            "exec_qty": order['qty'],  # Full fill for simplicity
            "exec_price": exec_price,
            "venue": venue,
            "ts": int(time.time() * 1000)
        }
        
        return fill
    
    def send_fill(self, fill: Dict):
        """Send fill to Kafka."""
        try:
            future = self.producer.send('fills.v1', value=fill)
            future.get(timeout=10)
        except KafkaError as e:
            print(f"Failed to send fill: {e}")
    
    def run(self, duration_seconds: int = 300):
        """Run fill generator."""
        print(f"Starting fill generator...")
        print(f"Routing mode: {self.routing_mode}")
        print(f"Duration: {duration_seconds}s")
        
        start_time = time.time()
        fill_count = 0
        order_count = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                # Poll for messages with timeout
                messages = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, records in messages.items():
                    for record in records:
                        if record.topic == 'nbbo.v1':
                            # Update NBBO cache
                            self.update_nbbo_cache(record.value)
                        
                        elif record.topic == 'orders.v1':
                            # Generate fill for order
                            order_count += 1
                            fill = self.generate_fill(record.value)
                            
                            if fill:
                                self.send_fill(fill)
                                fill_count += 1
                                
                                if fill_count % 100 == 0:
                                    print(f"Generated {fill_count} fills from {order_count} orders...")
        
        except KeyboardInterrupt:
            print("\nStopping fill generator...")
        
        finally:
            self.consumer.close()
            self.producer.flush()
            self.producer.close()
            print(f"Fill generator stopped. Generated {fill_count} fills from {order_count} orders.")


def lambda_handler(event, context):
    """AWS Lambda handler."""
    kafka_brokers = event.get('kafka_brokers')
    duration = event.get('duration_seconds', 60)
    routing_mode = event.get('routing_mode', 'best')
    
    generator = FillGenerator(kafka_brokers, routing_mode, local_mode=False)
    generator.run(duration_seconds=duration)
    
    return {
        'statusCode': 200,
        'body': json.dumps('Fill generation completed')
    }


def main():
    parser = argparse.ArgumentParser(description="Fill Generator")
    parser.add_argument("--kafka-brokers", default="localhost:9092", help="Kafka bootstrap brokers")
    parser.add_argument("--duration", type=int, default=300, help="Duration in seconds")
    parser.add_argument("--routing-mode", choices=["best", "bad"], default="best",
                        help="Routing mode: 'best' for good execution, 'bad' for poor execution")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    generator = FillGenerator(args.kafka_brokers, args.routing_mode, args.local)
    generator.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
