# Single image, multiple entrypoints: the API and the worker share the same
# code and the same dependency set, and differ only in the command compose (or
# later, Kubernetes) gives them. One image to build, scan, and promote.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependencies first so application edits do not invalidate the install layer.
COPY pyproject.toml ./
COPY app/__init__.py ./app/
RUN pip install --no-cache-dir .

COPY alembic.ini ./
COPY alembic ./alembic
COPY app ./app

# Non-root: nothing here needs to write to the filesystem.
RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin appuser \
    && chown -R appuser:appuser /app
USER appuser

CMD ["python", "-c", "print('specify a command: uvicorn app.api.main:app  or  python -m app.worker --once')"]
