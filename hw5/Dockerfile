FROM python:3.13-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.45.6
COPY main.py .
ENTRYPOINT ["python", "-u", "main.py"]
