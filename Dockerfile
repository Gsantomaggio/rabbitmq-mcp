# syntax=docker/dockerfile:1
# Targets: core (Phase 2). The `expert` target is added in Phase 4 together with the extension.
FROM python:3.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src

FROM base AS core-build
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.12-slim AS core
RUN useradd --system --uid 10001 mcp
COPY --from=core-build /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH"
USER mcp
EXPOSE 8000
ENTRYPOINT ["rabbitmq-mcp"]
CMD ["serve", "--profile", "core"]
