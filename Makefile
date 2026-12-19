.PHONY: sync test sandbox lint

sync:
	uv sync --all-extras

test:
	uv run pytest

sandbox:
	uv run howlink --sandbox

lint:
	uv run python -m compileall -q howlink tests
	@if command -v ruff >/dev/null 2>&1; then ruff check howlink tests; fi
