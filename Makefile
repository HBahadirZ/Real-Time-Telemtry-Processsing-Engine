.PHONY: proto sync test lint docker-up docker-down

proto:
	uv run python -m grpc_tools.protoc \
		-I src/common/proto \
		--python_out=src/common/proto \
		src/common/proto/telemetry.proto

sync:
	uv sync --all-groups

test:
	uv run pytest

lint:
	uv run ruff check src tests

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down
