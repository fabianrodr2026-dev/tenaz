# Development tasks. Without make (for example on Windows), run the pnpm scripts they call.
.PHONY: install up down migrate typecheck lint test-fast test check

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
