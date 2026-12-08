FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/src
WORKDIR /app
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY scripts ./scripts
COPY data ./data
RUN mkdir -p /data
ENV DATABASE_PATH=/data/quiz.sqlite3 QUESTIONS_PATH=/app/data/questions.json
EXPOSE 8000
CMD ["uvicorn", "quiz_app.main:app", "--host", "0.0.0.0", "--port", "8000"]
