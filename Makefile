.PHONY: help build up down logs ps test-happy-path test-low-balance test-out-of-stock test-chaos-timeout test-chaos-circuit reset-chaos state k8s-apply k8s-delete

help:
	@echo "Available commands:"
	@echo "  make build               - Build Spring Boot jar locally"
	@echo "  make up                  - Start entire Docker Compose stack (App, Kafka, Postgres, Prometheus, Loki, Tempo, Grafana, Kafka UI)"
	@echo "  make down                - Stop and remove all containers"
	@echo "  make logs                - Tail logs from all containers"
	@echo "  make ps                  - Show container statuses"
	@echo "  make test-happy-path     - Execute successful 2PC Saga commit scenario"
	@echo "  make test-low-balance    - Execute insufficient funds rollback scenario"
	@echo "  make test-out-of-stock   - Execute out-of-stock rollback scenario"
	@echo "  make test-chaos-timeout  - Inject 20s latency and watch Saga Watchdog trigger auto-cancel"
	@echo "  make test-chaos-circuit  - Force exceptions to trip Resilience4j Circuit Breaker and route to DLQ"
	@echo "  make reset-chaos         - Clear all chaos faults and reset circuit breakers"
	@echo "  make state               - Inspect current balances, inventory, chaos flags, and circuit breaker states"
	@echo "  make k8s-apply           - Deploy all manifests to Kubernetes cluster (namespace: saga-system)"
	@echo "  make k8s-delete          - Teardown Kubernetes cluster resources"

build:
	mvn clean package -DskipTests

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f

ps:
	docker compose ps

test-happy-path:
	@echo "Testing Happy Path (Phase 1 Prepare -> Phase 2 Commit)..."
	curl -s -X POST http://localhost:8080/api/orders \
		-H "Content-Type: application/json" \
		-H "X-Correlation-Id: test-happy-$$(date +%s)" \
		-d '{"customerId":"CUST_100","productId":"PROD_100","quantity":2,"amount":50.00}' | jq .

test-low-balance:
	@echo "Testing Insufficient Funds (Triggers Compensation Rollback)..."
	curl -s -X POST http://localhost:8080/api/orders \
		-H "Content-Type: application/json" \
		-H "X-Correlation-Id: test-lowbalance-$$(date +%s)" \
		-d '{"customerId":"CUST_100","productId":"PROD_100","quantity":1,"amount":99999.00}' | jq .

test-out-of-stock:
	@echo "Testing Out of Stock (Triggers Compensation Rollback)..."
	curl -s -X POST http://localhost:8080/api/orders \
		-H "Content-Type: application/json" \
		-H "X-Correlation-Id: test-outofstock-$$(date +%s)" \
		-d '{"customerId":"CUST_100","productId":"PROD_100","quantity":9999,"amount":10.00}' | jq .

test-chaos-timeout:
	@echo "Injecting 20s latency into Payment service..."
	curl -s -X POST "http://localhost:8080/api/simulation/chaos/latency?service=payment&delayMs=20000" | jq .
	@echo "Submitting order (Watchdog will cancel after 15s)..."
	curl -s -X POST http://localhost:8080/api/orders \
		-H "Content-Type: application/json" \
		-H "X-Correlation-Id: test-timeout-$$(date +%s)" \
		-d '{"customerId":"CUST_100","productId":"PROD_100","quantity":1,"amount":25.00}' | jq .

test-chaos-circuit:
	@echo "Injecting exception into Inventory service..."
	curl -s -X POST "http://localhost:8080/api/simulation/chaos/exception?service=inventory&enabled=true" | jq .
	@echo "Triggering 10 requests to trip the 10-call sliding window Circuit Breaker..."
	@for i in 1 2 3 4 5 6 7 8 9 10; do \
		curl -s -X POST http://localhost:8080/api/orders \
			-H "Content-Type: application/json" \
			-d '{"customerId":"CUST_100","productId":"PROD_100","quantity":1,"amount":10.00}' > /dev/null; \
	done
	@sleep 1
	@echo "Checking Circuit Breaker state (Expect OPEN):"
	curl -s http://localhost:8080/api/simulation/state | jq .circuitBreakerStates

reset-chaos:
	@echo "Resetting chaos settings and circuit breakers..."
	curl -s -X POST http://localhost:8080/api/simulation/chaos/reset | jq .

state:
	curl -s http://localhost:8080/api/simulation/state | jq .

k8s-apply:
	kubectl apply -f k8s/00-namespace.yaml
	kubectl apply -f k8s/01-postgres.yaml
	kubectl apply -f k8s/02-kafka.yaml
	kubectl apply -f k8s/03-observability/
	kubectl apply -f k8s/04-kafka-ui.yaml
	kubectl apply -f k8s/05-app-config.yaml
	kubectl apply -f k8s/06-app-deployment.yaml
	kubectl apply -f k8s/07-ingress.yaml

k8s-delete:
	kubectl delete -f k8s/ --recursive
