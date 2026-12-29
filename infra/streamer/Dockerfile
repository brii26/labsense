FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim
WORKDIR /app
ENV UV_HTTP_TIMEOUT=300
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev
COPY src ./src
COPY configs ./configs
COPY feast_repo ./feast_repo
COPY airflow ./airflow
ENTRYPOINT ["uv", "run", "--no-dev", "python", "-m", "src.streamer.replay"]
