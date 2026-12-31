# Serverless Local Simulator: standard library only, so no pip install step.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOST=0.0.0.0 \
    PORT=8000

WORKDIR /app

# Run as an unprivileged user. Handlers execute arbitrary code, so keep it off root.
RUN useradd --create-home --uid 10001 sim
COPY --chown=sim:sim . /app
# Run history database lives here. Mount a volume on it to keep history across container rebuilds.
RUN mkdir -p /app/data && chown sim:sim /app/data
VOLUME /app/data
USER sim

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD python -c "import os,urllib.request as u; u.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8000')+'/healthz', timeout=2)"

CMD ["python", "server.py"]
