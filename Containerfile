FROM docker.io/library/python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=0 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Install Python dependencies first for fast layer caching
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

# Copy source and install editable so bind-mounting ./src:/app/src:ro,z picks up
# local code edits on a simple container restart (without rebuilding the image).
COPY src ./src
RUN uv sync --frozen --no-dev

EXPOSE 8780

ENTRYPOINT ["koda"]
CMD ["api"]
