# 部署与门禁常用命令（本机有 make 时用；没有就直接敲等价的 docker compose 命令）
SHELL := /bin/bash
.PHONY: build up down ps logs test gate-real

build:
	docker compose -f docker-compose.api.yml build
	docker compose -f docker-compose.chat.yml build

up:
	docker compose -f docker-compose.api.yml up -d --build
	docker compose -f docker-compose.chat.yml up -d --build

down:
	docker compose -f docker-compose.api.yml down
	docker compose -f docker-compose.chat.yml down

ps:
	docker compose -f docker-compose.api.yml ps
	docker compose -f docker-compose.chat.yml ps

logs:
	docker compose -f docker-compose.api.yml logs --tail 100

test:
	bash ../eval/ci/run_ci.sh

gate-real:
	bash ../eval/ci/run_ci.sh --real
