.PHONY: demo up down test bench chaos k8s-validate

demo:          ## Guided tour: fresh stack, checked steps (first run builds the images)
	./demo/run.sh

up:            ## gateway :8098 (API docs at /scalar), 2× API, 2× worker, bank :8099, RabbitMQ UI :15674, PostgreSQL :5438
	docker compose up -d --build --wait

down:
	docker compose down -v

test:          ## unit tests + integration tests against a real PostgreSQL and RabbitMQ (Testcontainers; needs Docker)
	./dotnetw test PaymentOrchestrator.slnx

bench:         ## end-to-end throughput and latency with a healthy, a flaky and a temporarily dead bank
	./bench/run.sh

chaos:         ## payments under load while workers, API, RabbitMQ and PostgreSQL are SIGKILLed; then audits against the bank's ledger
	./chaos/run.sh

k8s-validate:
	docker run --rm -v $(CURDIR)/deploy/k8s:/k registry.k8s.io/kubectl:v1.34.1 kustomize /k > rendered.yaml
	docker run --rm -v $(CURDIR)/rendered.yaml:/r.yaml ghcr.io/yannh/kubeconform:latest -strict -summary /r.yaml
