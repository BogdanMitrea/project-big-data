FROM python:3.11.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
COPY pyproject.toml ./
COPY src ./src
RUN pip install ".[dashboard]"
COPY scripts ./scripts
COPY config ./config
COPY schemas ./schemas
COPY data/sample ./data/sample
COPY .streamlit ./.streamlit
ENV PYTHONPATH=/app/src
