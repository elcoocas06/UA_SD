#   docker run -it -e OPENWEATHER_API_KEY -v "$(pwd)/config:/app/config" wm_w <URL_API_Central>
# La API key NO va en la imagen: se pasa al ejecutar con -e
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY WM_W.py ./
COPY localizacion/ ./localizacion/
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "WM_W.py"]
