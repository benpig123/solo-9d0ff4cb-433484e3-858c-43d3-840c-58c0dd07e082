FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 GUNICORN_WORKERS=2
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ .

EXPOSE 8000
# Two worker processes: the long-read backend and the detach session are both
# tracked in PostgreSQL (pg_stat_activity + maintenance_state + advisory locks),
# so either worker can view sessions and start/end either operation, and the
# database guarantees at most one in-flight reader and one in-flight detach
# even when both workers receive simultaneous requests.
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "2", \
     "--timeout", "60", "--graceful-timeout", "20", \
     "--access-logfile", "-", "--error-logfile", "-", "app:app"]
