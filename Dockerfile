FROM python:3.14.10-slim-bookworm@sha256:59f6892d5620527923071f2ae8c374f90a9208728b70ff6e72e80d75ae2dc8ff AS dependencies
WORKDIR /build
COPY .build/requirements.txt requirements.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: --require-hashes --prefix=/install -r requirements.txt

FROM python:3.14.10-slim-bookworm@sha256:59f6892d5620527923071f2ae8c374f90a9208728b70ff6e72e80d75ae2dc8ff
ARG REVISION=unknown
LABEL org.opencontainers.image.source="liquiditygraph" org.opencontainers.image.revision=$REVISION
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 LG_REGISTRY=bundle LG_MODEL=liquiditygraph-logistic LG_VERSION=1 LG_DOWNLOAD=/app/model
WORKDIR /app
COPY --from=dependencies /install /usr/local
COPY liquiditygraph /app/liquiditygraph
COPY .build/model /app/model
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "liquiditygraph.api:app_factory", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
