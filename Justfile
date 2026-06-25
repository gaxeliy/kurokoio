# Default target
default: check test

# Install dependencies
install:
    uv sync

# Lint
lint:
    uv run ruff check kurokoio/ tests/

# Format code
format:
    uv run ruff format kurokoio/ tests/

# Check formatting (CI)
format-check:
    uv run ruff format --check kurokoio/ tests/

# Type check
typecheck:
    uv run ty check kurokoio/

# Run unit + integration tests (no fuzzing)
test:
    uv run pytest tests/unit/ tests/integration/ -q

# Run all tests
test-all:
    uv run pytest tests/ -q

# Run tests with coverage
cov:
    uv run pytest tests/ --cov=kurokoio --cov-report=term-missing -q

# Fuzzing — smoke test
fuzz:
    uv run pytest tests/fuzzing/ -q

# Fuzzing — thorough (~20 min)
fuzz-long:
    HYPOTHESIS_FUZZ_LONG=1 uv run pytest tests/fuzzing/ -q --hypothesis-show-statistics

# Clean caches
clean:
    rm -rf .pytest_cache .ruff_cache __pycache__ kurokoio/__pycache__
    find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true

# Lint + typecheck + format-check
check: lint typecheck format-check
