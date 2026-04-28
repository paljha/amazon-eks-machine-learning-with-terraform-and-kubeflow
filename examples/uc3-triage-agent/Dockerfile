FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/

RUN python -m compileall -q src/
RUN groupadd -r agent && useradd -r -g agent -d /app -s /sbin/nologin agent \
    && chown -R agent:agent /app

USER agent

# Each agent specifies its own CMD via K8s command/args
CMD ["python", "-m", "dashboard.main"]
