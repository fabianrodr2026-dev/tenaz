# Development tasks. Without make (for example on Windows), run the pnpm scripts they call.
.PHONY: install up down migrate typecheck lint test-fast test check chaos

install:
	pnpm install --frozen-lockfile

up:
	docker compose up -d --wait postgres

down:
	docker compose down

migrate:
	pnpm migrate

typecheck:
	pnpm typecheck

lint:
	pnpm lint

test-fast:
	pnpm test:fast

test:
	pnpm test

check: typecheck lint test

# One chaos run: make chaos SEED=123 (a random seed when SEED is not set)
chaos:
	pnpm chaos $(if $(SEED),--seed $(SEED),)
