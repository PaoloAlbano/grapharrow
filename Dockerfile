# Release builds consume the verified wheel; local builds create it from source.
ARG PYTHON_BASE=python-base
ARG DISTRIBUTION_SOURCE=wheel-builder

# Keep the default image in a FROM instruction so Dependabot can update it.
FROM python:3.15-slim-trixie@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d AS python-base

FROM ${PYTHON_BASE} AS wheel-builder
ARG STORAGE_EXTRA="cloud delta"
WORKDIR /build
RUN pip install --no-cache-dir uv==0.8.12
COPY pyproject.toml uv.lock README.md LICENSE THIRD_PARTY_NOTICES.md ./
COPY src ./src
RUN uv build --wheel --no-sources --out-dir /dist \
    && set -- \
    && for extra in $STORAGE_EXTRA; do set -- "$@" --extra "$extra"; done \
    && uv export --locked --no-dev --no-emit-project "$@" \
       --output-file /dist/runtime-requirements.txt

FROM scratch AS prebuilt
COPY dist/*.whl dist/runtime-requirements.txt /dist/

FROM ${DISTRIBUTION_SOURCE} AS distribution

FROM ${PYTHON_BASE} AS dependencies
RUN --mount=type=bind,from=distribution,source=/dist,target=/dist \
    python -m venv --without-pip /app/.venv \
    && python -m pip --python /app/.venv install --no-cache-dir --only-binary=:all: \
       --require-hashes -r /dist/runtime-requirements.txt \
    && python -m pip --python /app/.venv install --no-cache-dir --no-deps /dist/*.whl \
    && install -d -m 0755 -o 65532 -g 65532 /data

FROM dependencies AS python-runtime
RUN --mount=type=tmpfs,target=/var/cache/apt/archives \
    apt-get update && apt-get upgrade -y --no-install-recommends
RUN --mount=type=bind,source=scripts/assemble_runtime.py,target=/assemble.py \
    python /assemble.py

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    GRAPHARROW_DATABASE_PATH=/data/grapharrow \
    LD_LIBRARY_PATH=/usr/local/lib \
    HOME=/home/nonroot \
    PATH="/app/.venv/bin:$PATH"
WORKDIR /app
COPY --from=python-runtime /runtime/ /
COPY --from=dependencies --chown=65532:65532 /data /data
USER 65532:65532
EXPOSE 8000 7687
CMD ["grapharrow-server", "--host", "0.0.0.0", "--port", "8000"]
