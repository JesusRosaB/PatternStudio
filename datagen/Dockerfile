FROM python:3.9-slim
RUN pip install kafka-python
COPY generator.py .
CMD ["python", "generator.py"]