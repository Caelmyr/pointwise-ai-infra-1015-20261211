FROM python:3.11-slim
WORKDIR /dock
COPY src src
COPY tests tests
COPY examples examples
ENV PYTHONPATH=/dock/src PYTHONDONTWRITEBYTECODE=1
CMD ["python3", "-m", "prefixdock", "--directory", "/state", "listen", "--bind", "0.0.0.0"]
