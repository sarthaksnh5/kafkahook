# First-time setup:
#   make setup && make pull && docker compose up -d --no-build
#
# Maintainers — build and push new images:
#   docker login && make push

.PHONY: setup build push pull login up up-build down logs

setup:
	cp -n .env.example .env || true
	cp -n engine.env.example engine.env || true
	@echo "Edit infra/.env (Docker Hub) and infra/engine.env (Kafka/Postgres/Redis)"

include .env
export

IMAGE_ENGINE := $(DOCKERHUB_USER)/kafkahook-engine:$(IMAGE_TAG)
IMAGE_DASHBOARD := $(DOCKERHUB_USER)/kafkahook-dashboard:$(IMAGE_TAG)

build:
	@test -n "$(DOCKERHUB_USER)" || (echo "Set DOCKERHUB_USER in infra/.env" && exit 1)
	docker compose build engine dashboard
	@echo ""
	@echo "Built images:"
	@echo "  $(IMAGE_ENGINE)"
	@echo "  $(IMAGE_DASHBOARD)"

push: build
	docker compose push engine dashboard
	@echo ""
	@echo "Pushed to Docker Hub:"
	@echo "  docker pull $(IMAGE_ENGINE)"
	@echo "  docker pull $(IMAGE_DASHBOARD)"

pull:
	@test -n "$(DOCKERHUB_USER)" || (echo "Set DOCKERHUB_USER in infra/.env" && exit 1)
	docker compose pull engine dashboard

login:
	@echo "Log in to Docker Hub, then run: make push"
	docker login

up: pull
	docker compose up -d --no-build

up-build:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f engine dashboard
