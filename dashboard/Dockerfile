# Real-time Streamlit dashboard
FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY .streamlit /app/.streamlit
COPY app.py .
EXPOSE 8501
CMD ["streamlit", "run", "app.py"]
