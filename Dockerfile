FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY coordinator ./coordinator
COPY common ./common
COPY resource_managers ./resource_managers

CMD ["python", "-m", "resource_managers.rm_server"]
