FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY common /app/common
COPY relay /app/relay
COPY center /app/center
COPY webapp /app/webapp

# 三个服务共用同一镜像，以不同 command 启动：
#   relay  -> python -m relay
#   center -> python -m center
#   web    -> python -m webapp.app
EXPOSE 8080 9000 9090 9100

CMD ["python", "-m", "relay"]
