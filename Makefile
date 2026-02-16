.PHONY: help install test lint format clean docker-up docker-down local-setup aws-deploy aws-destroy

help:
	@echo "Best Execution Measurement System - Makefile"
	@echo ""
	@echo "Local Development:"
	@echo "  make install       - Install Python dependencies"
	@echo "  make docker-up     - Start local Kafka cluster"
	@echo "  make docker-down   - Stop local Kafka cluster"
	@echo "  make local-setup   - Create Kafka topics locally"
	@echo "  make local-run     - Run generators and Spark jobs locally"
	@echo ""
	@echo "AWS Deployment:"
	@echo "  make aws-deploy    - Deploy infrastructure to AWS"
	@echo "  make aws-destroy   - Destroy AWS infrastructure"
	@echo ""
	@echo "Development:"
	@echo "  make test          - Run tests"
	@echo "  make lint          - Run linters"
	@echo "  make format        - Format code"
	@echo "  make clean         - Clean temporary files"

install:
	pip install -r requirements.txt
	pip install -r requirements-dev.txt

test:
	pytest tests/ -v

lint:
	flake8 generators/ spark_jobs/ scripts/
	black --check generators/ spark_jobs/ scripts/

format:
	black generators/ spark_jobs/ scripts/

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	rm -rf .pytest_cache/
	rm -rf /tmp/checkpoints/

docker-up:
	docker-compose up -d
	@echo "Waiting for Kafka to be ready..."
	@sleep 30
	@echo "✓ Kafka is ready"

docker-down:
	docker-compose down -v

local-setup: docker-up
	python scripts/setup_local_topics.py
	@echo "✓ Local environment ready"

local-run:
	@echo "Starting generators and Spark jobs..."
	@echo "Open separate terminals and run:"
	@echo "  Terminal 1: python generators/quote_generator.py --local"
	@echo "  Terminal 2: python generators/order_generator.py --local"
	@echo "  Terminal 3: python generators/fill_generator.py --local"
	@echo "  Terminal 4: make spark-nbbo"
	@echo "  Terminal 5: make spark-metrics"
	@echo "  Terminal 6: make spark-summaries"

spark-nbbo:
	spark-submit \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		spark_jobs/nbbo_calculator.py \
		--kafka-brokers localhost:9092 \
		--checkpoint-location /tmp/checkpoints/nbbo \
		--local

spark-metrics:
	spark-submit \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		spark_jobs/metrics_calculator.py \
		--kafka-brokers localhost:9092 \
		--checkpoint-location /tmp/checkpoints/metrics \
		--local

spark-summaries:
	spark-submit \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		spark_jobs/summary_aggregator.py \
		--kafka-brokers localhost:9092 \
		--checkpoint-location /tmp/checkpoints/summaries \
		--local

aws-deploy:
	cd terraform && terraform init && terraform apply

aws-destroy:
	cd terraform && terraform destroy

view-topics:
	@echo "Kafka UI: http://localhost:8080"
	@echo "Or use CLI:"
	@echo "  kafka-console-consumer --bootstrap-server localhost:9092 --topic nbbo.v1"
