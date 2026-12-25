FROM python:3.14.10-slim-trixie@sha256:080b4f1282edb604b21e61dfca35d1d215ed6cd1c17de27ccfc34e6fadc4ee49 AS dependencies
WORKDIR /build
COPY .build/requirements.txt requirements.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: --require-hashes --prefix=/install -r requirements.txt

FROM python:3.14.10-slim-trixie@sha256:080b4f1282edb604b21e61dfca35d1d215ed6cd1c17de27ccfc34e6fadc4ee49
ARG REVISION=unknown
LABEL org.opencontainers.image.source="liquiditygraph" org.opencontainers.image.revision=$REVISION
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 LG_REGISTRY=bundle LG_DOWNLOAD=/app/model
WORKDIR /app
COPY --from=dependencies /install /usr/local
COPY liquiditygraph /app/liquiditygraph
COPY .build/model /app/model
RUN apt-get update && apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/* \
    && python -m pip uninstall -y pip
USER 10001:10001
EXPOSE 8000 8082
CMD ["python", "-m", "uvicorn", "liquiditygraph.api:app_factory", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
