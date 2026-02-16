"""
Quote Generator - Produces synthetic market quotes for multiple venues.

Generates realistic bid/ask quotes with:
- Configurable spread
- Random walk price movement
- Multiple venues with slight price differences
"""

import json
import time
import random
import argparse
import uuid
from datetime import datetime
from typing import List, Dict
from kafka import KafkaProducer
from kafka.errors import KafkaError


# Configuration
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "WMT"]
VENUES = ["XNAS", "XNYS", "BATS", "EDGX", "IEX"]

# Initial prices (realistic as of 2024)
INITIAL_PRICES = {
    "AAPL": 185.00,
    "MSFT": 420.00,
    "GOOGL": 140.00,
    "AMZN": 175.00,
    "TSLA": 250.00,
    "NVDA": 880.00,
    "META": 480.00,
    "JPM": 195.00,
    "V": 275.00,
    "WMT": 165.00
}


class QuoteGenerator:
    def __init__(self, kafka_brokers: str, local_mode: bool = False):
        self.kafka_brokers = kafka_brokers
        self.local_mode = local_mode
        self.producer = self._create_producer()
        self.prices = INITIAL_PRICES.copy()
        
    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with appropriate configuration."""
        config = {
            'bootstrap_servers': self.kafka_brokers.split(','),
            'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
            'acks': 'all',
            'retries': 3,
            'max_in_flight_requests_per_connection': 1
        }
        
        if not self.local_mode:
            # MSK IAM authentication
            config.update({
                'security_protocol': 'SASL_SSL',
                'sasl_mechanism': 'AWS_MSK_IAM',
                'sasl_oauth_token_provider': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
            })
        
        return KafkaProducer(**config)
    
    def update_price(self, symbol: str) -> float:
        """Update price with random walk."""
        current_price = self.prices[symbol]
        
        # Random walk: ±0.1% with 50% probability each
        change_pct = random.uniform(-0.001, 0.001)
        new_price = current_price * (1 + change_pct)
        
        # Round to penny
        new_price = round(new_price, 2)
        
        self.prices[symbol] = new_price
        return new_price
    
    def generate_quote(self, symbol: str, venue: str, base_price: float) -> Dict:
        """Generate a single quote for a venue."""
        # Each venue has slightly different prices (±0.01 to ±0.03)
        venue_offset = random.uniform(-0.03, 0.03)
        mid_price = base_price + venue_offset
        
        # Spread: 0.01 to 0.05 (1 to 5 cents)
        spread = random.uniform(0.01, 0.05)
        half_spread = spread / 2
        
        bid = round(mid_price - half_spread, 2)
        ask = round(mid_price + half_spread, 2)
        
        # Ensure ask > bid
        if ask <= bid:
            ask = bid + 0.01
        
        # Quote sizes (100 to 10,000 shares)
        bid_size = random.randint(1, 100) * 100
        ask_size = random.randint(1, 100) * 100
        
        return {
            "venue": venue,
            "symbol": symbol,
            "bid": bid,
            "ask": ask,
            "bid_size": bid_size,
            "ask_size": ask_size,
            "ts": int(time.time() * 1000)
        }
    
    def generate_quotes_batch(self) -> List[Dict]:
        """Generate quotes for all symbols and venues."""
        quotes = []
        
        for symbol in SYMBOLS:
            # Update price with random walk
            base_price = self.update_price(symbol)
            
            # Generate quote for each venue
            for venue in VENUES:
                quote = self.generate_quote(symbol, venue, base_price)
                quotes.append(quote)
        
        return quotes
    
    def send_quote(self, quote: Dict):
        """Send quote to Kafka."""
        try:
            future = self.producer.send('quotes.v1', value=quote)
            future.get(timeout=10)
        except KafkaError as e:
            print(f"Failed to send quote: {e}")
    
    def run(self, duration_seconds: int = 300, interval_ms: int = 100):
        """Run quote generator for specified duration."""
        print(f"Starting quote generator...")
        print(f"Symbols: {SYMBOLS}")
        print(f"Venues: {VENUES}")
        print(f"Duration: {duration_seconds}s")
        print(f"Interval: {interval_ms}ms")
        
        start_time = time.time()
        iteration = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                # Generate and send quotes
                quotes = self.generate_quotes_batch()
                
                for quote in quotes:
                    self.send_quote(quote)
                
                iteration += 1
                if iteration % 10 == 0:
                    print(f"Sent {iteration * len(quotes)} quotes...")
                
                # Sleep for interval
                time.sleep(interval_ms / 1000.0)
        
        except KeyboardInterrupt:
            print("\nStopping quote generator...")
        
        finally:
            self.producer.flush()
            self.producer.close()
            print(f"Quote generator stopped. Sent {iteration * len(SYMBOLS) * len(VENUES)} quotes.")


def lambda_handler(event, context):
    """AWS Lambda handler."""
    kafka_brokers = event.get('kafka_brokers')
    duration = event.get('duration_seconds', 60)
    
    generator = QuoteGenerator(kafka_brokers, local_mode=False)
    generator.run(duration_seconds=duration)
    
    return {
        'statusCode': 200,
        'body': json.dumps('Quote generation completed')
    }


def main():
    parser = argparse.ArgumentParser(description="Quote Generator")
    parser.add_argument("--kafka-brokers", default="localhost:9092", help="Kafka bootstrap brokers")
    parser.add_argument("--duration", type=int, default=300, help="Duration in seconds")
    parser.add_argument("--interval", type=int, default=100, help="Interval in milliseconds")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    generator = QuoteGenerator(args.kafka_brokers, args.local)
    generator.run(duration_seconds=args.duration, interval_ms=args.interval)


if __name__ == "__main__":
    main()
