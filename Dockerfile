FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY shoplite ./shoplite
USER 65532:65532
CMD ["uvicorn", "shoplite.api:app", "--host", "0.0.0.0", "--port", "8000"]
