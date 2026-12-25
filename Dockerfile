FROM cgr.dev/chainguard/wolfi-base:latest@sha256:f3f22dd33a836ed631db7bfa616c386e4b39c4763120b24ced9179f1720e2505 AS dependencies
WORKDIR /app
RUN apk add --no-cache 'python-3.14=3.14.11_git20261223-r0' 'py3.14-pip=26.3.1-r0' \
    && python3.14 -c 'import sys; assert sys.version_info[:2] == (3, 14)' \
    && python3.14 -m venv /app/venv
ENV PATH="/app/venv/bin:$PATH"
COPY .build/requirements.txt requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: --require-hashes -r requirements.txt \
    && pip uninstall -y pip

FROM cgr.dev/chainguard/wolfi-base:latest@sha256:f3f22dd33a836ed631db7bfa616c386e4b39c4763120b24ced9179f1720e2505
ARG REVISION=unknown
LABEL org.opencontainers.image.source="liquiditygraph" org.opencontainers.image.revision=$REVISION
ENV PATH="/app/venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 LG_REGISTRY=bundle LG_DOWNLOAD=/app/model
WORKDIR /app
RUN apk add --no-cache 'python-3.14=3.14.11_git20261223-r0'
COPY --from=dependencies /app/venv /app/venv
COPY liquiditygraph /app/liquiditygraph
COPY .build/model /app/model
USER 10001:10001
EXPOSE 8000 8082
ENTRYPOINT ["/app/venv/bin/python"]
CMD ["-m", "uvicorn", "liquiditygraph.api:app_factory", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
