FROM python:3.9-slim
WORKDIR /app
# This copies your requirements file to the container
COPY requirements.txt .
# This installs your Python libraries
RUN pip install --no-cache-dir -r requirements.txt
# This copies all your project files into the container
COPY . .
# This tells Docker how to start your consumer
CMD ["python", "services/kafka_consumer.py"]