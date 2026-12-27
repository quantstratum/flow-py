.PHONY: fmt fmt-check lint typecheck test pre-push

fmt:
	uv run ruff format src tests examples

fmt-check:
	uv run ruff format --check src tests examples

lint:
	uv run ruff check src tests examples

typecheck:
	uv run mypy

test:
	uv run pytest

pre-push: fmt-check lint typecheck test
