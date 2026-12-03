FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY components ./components
COPY tests ./tests
RUN python -m unittest discover -s tests -v
ENTRYPOINT ["python", "-m", "components.S2.main"]
CMD ["--kafka"]
