FROM python:3.12-slim

ARG MESA_WHEEL=vendor/mesa-4.0.0a4.dev0-py3-none-any.whl
ARG MESA_WHEEL_SHA256=9732c679984dac625a893be2e7277946c17e0be10314ae0254f7d6ff2910dc8a

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app

WORKDIR /app

# Create a non-root user for safe execution.
RUN useradd --create-home --shell /bin/bash labflow

COPY requirements.txt pyproject.toml README.md LICENSE THIRD_PARTY_NOTICES.md ./
COPY vendor ./vendor

# Verify the SHA-256 of the vendored Mesa 4.0.0a4.dev snapshot wheel before installing.
RUN echo "${MESA_WHEEL_SHA256}  ${MESA_WHEEL}" | sha256sum -c - \
    && pip install --no-cache-dir \
       "${MESA_WHEEL}" \
       numpy==2.6.0 \
       pandas==3.1.2 \
       pyarrow==27.0.0 \
       python-dateutil==4.0.0 \
       scipy==1.18.1 \
       tqdm==4.70.2 \
       tzdata==2026.6 \
       iniconfig==2.3.1 \
       packaging==26.4 \
       pluggy==1.7.0 \
       Pygments==2.21.1 \
       pytest==9.2.0

COPY labflow ./labflow
COPY tests ./tests

RUN chown -R labflow:labflow /app

USER labflow

CMD ["python", "-m", "labflow.experiments", "--output-dir", "/tmp/labflow_results"]
