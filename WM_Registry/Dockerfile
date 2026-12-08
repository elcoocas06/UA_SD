# ==================================================================
# WM_Registry: imagen del Registry (se despliega en Railway)
# Variables de entorno:
#   REGISTRY_CENTRAL_KEY  clave compartida con WM_Central (OBLIGATORIA)
#   PORT                  puerto HTTP (Railway lo asigna solo)
#   WM_REGISTRY_DB        ruta de la base de datos (dentro de un volumen)
# En Railway: Root Directory /WM_Registry y un volumen montado en /data
# ==================================================================

FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY WM_Registry.py rsa_cod.py ./

ENV PYTHONUNBUFFERED=1 \
    PORT=8000 \
    WM_REGISTRY_DB=/data/registry.db

RUN mkdir -p /data

EXPOSE 8000

# "exec" para que Python reciba directamente las señales de parada
CMD ["sh", "-c", "exec python WM_Registry.py"]
