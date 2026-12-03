.PHONY: help install test up down ps logs smoke load k8s-deploy k8s-delete

help:
	@echo "make install      install workspace dependencies"
	@echo "make test         run unit + HTTP tests (no AWS/Redis needed)"
	@echo "make up           start LocalStack + Redis + API + worker (Docker)"
	@echo "make smoke        run the end-to-end smoke test against the running stack"
	@echo "make load N=100   upload N files in parallel"
	@echo "make logs         tail API and worker logs"
	@echo "make down         stop the stack and delete volumes"
	@echo "make k8s-deploy   apply the Kubernetes manifests (images must be built)"
	@echo "make k8s-delete   remove the Kubernetes resources"

install:
	npm install

test:
	npm test

up:
	docker compose up --build -d

down:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f api worker

smoke:
	bash scripts/smoke-test.sh

load:
	bash scripts/load-test.sh $(if $(N),$(N),100)

k8s-deploy:
	kubectl apply -k k8s

k8s-delete:
	kubectl delete -k k8s
