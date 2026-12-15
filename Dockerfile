# One image for every service; the command picks the role (gateway, api, worker, ...).
FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir --prefix=/install .

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 10001 app
COPY --from=build /install /usr/local
WORKDIR /app
COPY config ./config
COPY scripts/smoke.py ./scripts/smoke.py
USER 10001
EXPOSE 8000 8080 9100
ENTRYPOINT ["switchyard"]
CMD ["gateway"]
