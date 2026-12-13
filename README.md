# WaterManagement · Sistemas Distribuidos 26/27

Sistema distribuido de gestión de riego. Una **central** autoriza y supervisa los riegos de varias **estaciones de riego**, pedidos por **operarios de campo**. La **Release 2** añade seguridad (registro, autenticación, cifrado y auditoría), una API REST, un servicio meteorológico y un panel web.

**Autores:** ver `Nombres.txt`.

- **Release 1:** Central, estaciones (Monitor y Engine), operarios (FO), Kafka, SQLite y Docker.
- **Release 2:** WM_Registry (API REST), autenticación y cifrado, auditoría, WM_W (clima), API_Central y Front. Despliegue mixto: nube (Railway) y dos PC de laboratorio.

---

## 1. Arquitectura

| Módulo | Dónde corre | Qué hace |
|---|---|---|
| **WM_Central** | Railway | Autoriza riegos, gestiona el estado de las estaciones, autentica los Monitores, entrega y revoca claves, escribe la auditoría y sirve un panel web. |
| **WM_Registry** | Railway | API REST de alta, baja y consulta de estaciones. Entrega tokens caducables y guarda las claves públicas. |
| **API_Central** | Railway | API REST (Node.js) con el estado de Central y las alertas de clima. |
| **Front** | Railway | Panel web (Node.js) que consulta a API_Central. |
| **Kafka** | Railway | Cola de mensajes (broker de un solo nodo, KRaft). |
| **WM_WS_M** (Monitor) | PC 2 | Se registra, se autentica en Central y le pasa al Engine la clave de cifrado. |
| **WM_WS_E** (Engine) | PC 2 | Simula el riego y se comunica con Central por Kafka, cifrado. |
| **WM_FO** | PC 1 | Aplicación del operario: pide riegos y consulta estaciones. |
| **WM_W** | PC 1 | Consulta OpenWeather cada 4 s y avisa de heladas a API_Central. |

### Topics de Kafka

| Topic | Sentido |
|---|---|
| `wm_ws_orders` | Central → Engines (cifrado) |
| `wm_ws_events` | Engines → Central (cifrado) |
| `wm_fo_requests` | FO → Central |
| `wm_fo_notifications` | Central → FO |
| `wm_central_state` | Central → API_Central (estado cada segundo) |
| `wm_weather` | API_Central → Central (alertas de clima) |

Los topics de estaciones y operarios usan 3 particiones, con el ID de la estación o del operario como clave del mensaje.

---

## 2. Estructura del repositorio

```
WM_Central/    Central (Python): sockets, Kafka, panel web, seguridad.py, auditoria.py
WM_Registry/   Registry (Python): API REST con SQLite
WM_WS/         Estación (Python): WM_WS_M.py (Monitor), WM_WS_E.py (Engine), seguridad_ws.py
WM_FO/         Operario de campo (Python); servicios/ = ficheros de riegos de ejemplo
WM_W/          Oficina meteorológica (Python); localizacion/ciudades.json = ciudades de las estaciones
API_Central/   API REST (Node.js)
Front/         Panel web (Node.js)
kafka/         Dockerfile del broker Kafka
prompts/       Prompts de IA usados (Release 1 y Release 2)
docker-compose.yml                   Kafka + Registry + Central para probar en local
comandos_pruebas_watermanagement.txt Comandos de laboratorio y pruebas
Nombres.txt                          Autores
```

`rsa_cod.py` es idéntico en `WM_Central`, `WM_WS` y `WM_Registry`, porque cada carpeta se despliega como una imagen independiente.

**Tecnologías:** Python 3.12 (`kafka-python`, `cryptography`, `requests`), Node.js (Express, KafkaJS), Apache Kafka 3.9 (KRaft), SQLite, Docker y Railway.

---

## 3. Seguridad (Release 2)

- **Alta en el Registry por HTTPS.** La estación genera su par de claves RSA-2048 y envía al Registry solo la clave pública. La privada no sale de la estación. El HTTPS es propio: el Registry carga su certificado autofirmado y su clave privada desde variables de entorno y se publica con un proxy TCP de Railway, que no descifra el tráfico. El Monitor y Central validan ese certificado (`WM_Registry/registry_cert.pem`, el certificado público) y el Monitor avisa si la URL no es `https://`.
- **Token caducable.** El Registry entrega un token aleatorio y guarda solo su hash SHA-256. Caduca a los `WM_TOKEN_TTL` segundos (60 por defecto). Si caduca, la estación pide uno nuevo firmando un reto de un solo uso con su clave privada.
- **Autenticación Monitor ↔ Central por sockets.** Mensajes `HELLO`, `CHALLENGE`, `PROOF` y `OK`, con números aleatorios de un solo uso y firmas RSA en las dos direcciones. El token viaja cifrado con la clave pública de Central, nunca en claro. Central lo comprueba con el Registry (existe, es de esa estación y no ha caducado). Una estación no registrada recibe una denegación.
- **Clave simétrica única por estación.** Central genera una clave Fernet (AES-128-CBC con HMAC-SHA256) para cada estación y se la entrega cifrada con RSA y firmada. No hay claves en el código.
- **Mensajes cifrados.** Los mensajes de Kafka entre Central y los Engines viajan como `<ID_WS>#<mensaje cifrado>`. Tras autenticarse, el socket Monitor ↔ Central también va cifrado.
- **Incidencia de comunicación.** Si la clave cambia en un solo extremo, los mensajes dejan de entenderse. La incidencia se muestra en el Engine y en Central y se recupera sola cuando las claves vuelven a coincidir (Engine, opción 5 de prueba).
- **Revocación.** El botón "Restaurar claves" del panel de Central borra la clave de una estación y la deja fuera de servicio. La estación se recupera con la opción 2 de su Monitor (autenticarse).
- **Auditoría.** Central escribe un registro JSON (fecha, acción, quién, origen y descripción) en `auditoria.log`, junto a su base de datos. Se puede ver en el panel de Central, en la ruta `/auditoria`.

---

## 4. API REST

### WM_Registry

| Método y ruta | Quién | Descripción |
|---|---|---|
| `POST /stations` | Estación | Alta (ID, ubicación y clave pública). Devuelve el token y la clave pública de Central. |
| `GET /stations/<id>` | Estación (`X-Token`) | Consulta. |
| `PUT /stations/<id>` | Estación (`X-Token`) | Cambia ubicación o clave pública. |
| `DELETE /stations/<id>` | Estación (`X-Token`) | Baja. |
| `POST /stations/<id>/reto` | Estación | Pide un reto (nonce de un solo uso). |
| `POST /stations/<id>/token` | Estación | Token nuevo con `X-Token` o con la firma RSA del reto. |
| `POST /stations/<id>/verificar` | Central (`X-Central-Key`) | Comprueba el token y devuelve la clave pública de la estación. |
| `PUT` y `GET /central/clave_publica` | Central / público | Publica y consulta la clave pública de Central. |
| `GET /health` | Público | Estado del servicio. |

Códigos HTTP: 200, 201, 400, 401 (token incorrecto o caducado), 403 (clave de Central incorrecta), 404, 409 (ID duplicado) y 503.

### API_Central

| Método y ruta | Descripción |
|---|---|
| `GET /estaciones`, `/operarios`, `/riegos`, `/mensajes` | Estado de Central. Responde 503 si Central no envía su estado. |
| `GET /weather` y `PUT /weather/<ws_id>` | Último clima de cada estación (lo envía WM_W). |
| `POST /alerts` | WM_W avisa de una alerta (`ws_id`, `motivo`, `temp`, `ciudad`). Responde 202. |
| `DELETE /alerts/<ws_id>` | WM_W cancela la alerta. Responde 202. |

---

## 5. Despliegue en Railway

Cada servicio se construye desde su carpeta (Root Directory) con su `Dockerfile`.

| Servicio | Carpeta | Volumen | Variables |
|---|---|---|---|
| Kafka | `kafka` | | Listeners interno y externo (`KAFKA_LISTENERS`, `KAFKA_ADVERTISED_LISTENERS`) y proxy TCP público |
| WM_Registry | `WM_Registry` | `/data` | `REGISTRY_CENTRAL_KEY`, `PORT=8000`, `REGISTRY_CERT_PEM`, `REGISTRY_KEY_PEM`; proxy TCP al puerto 8000 (`metro.proxy.rlwy.net:52112`) |
| WM_Central | `WM_Central` | `/data` | `KAFKA_HOST`, `KAFKA_PORT`, `REGISTRY_URL` (`https://metro.proxy.rlwy.net:52112`), `REGISTRY_CENTRAL_KEY`, `WM_CA_PEM`, proxy TCP al puerto 7000 |
| API_Central | `API_Central` | | `KAFKA_ADDR` |
| Front | `Front` | | `API_CENTRAL` (URL de API_Central) |

`REGISTRY_CENTRAL_KEY` debe ser **la misma** en Registry y Central. Los valores de las claves se configuran solo en Railway y nunca se suben al repositorio. En el repositorio solo está el certificado público del Registry (`WM_Registry/registry_cert.pem`); su clave privada está únicamente en `REGISTRY_KEY_PEM`.

### Variables de entorno

| Módulo | Variable | Valor por defecto | Descripción |
|---|---|---|---|
| WM_Registry | `REGISTRY_CENTRAL_KEY` | (obligatoria) | Secreto compartido con Central |
| | `PORT` | 8000 | Puerto HTTP |
| | `WM_REGISTRY_DB` | `/data/registry.db` | Base de datos |
| | `WM_TOKEN_TTL` | 60 | Segundos de vida de un token |
| | `REGISTRY_CERT_PEM`, `REGISTRY_KEY_PEM` | vacío | Contenido del certificado y de su clave privada. Con las dos, el Registry sirve HTTPS; sin ellas, HTTP (pruebas locales) |
| WM_Central | `PUERTO_SOCKETS` | 7000 | Puerto de los Monitores |
| | `KAFKA_HOST`, `KAFKA_PORT` | `localhost`, 9092 | Broker de Kafka |
| | `PUERTO_WEB` | 8080 | Panel web |
| | `WM_DB` | `/data/wm_central.db` | Base de datos |
| | `REGISTRY_URL`, `REGISTRY_CENTRAL_KEY` | vacío | Registry y secreto compartido |
| | `WM_CA_PEM` | vacío | Contenido del certificado del Registry, para validar su HTTPS |
| | `WM_AUDIT` | junto a la BD | Ruta del registro de auditoría |
| API_Central | `KAFKA_ADDR`, `PORT` | `localhost:9092`, 3000 | Broker de Kafka y puerto |
| Front | `API_CENTRAL`, `PORT` | `http://localhost:3000`, 8080 | URL de API_Central y puerto |
| WM_W | `config/api_key.txt` | (obligatoria) | API key de OpenWeather en un fichero; se lee en cada ciclo y se monta con `-v` |
| WM_WS_M | `WM_REGISTRY_URL` | vacío | URL del Registry (alternativa al 6.º argumento) |
| | `WM_CA_CERT` | vacío | Ruta del certificado del Registry dentro del contenedor (se monta `registry_cert.pem` con `-v`) |
| WM_WS_M y WM_WS_E | `WM_DATOS` | `/app/datos` | Carpeta de claves RSA y del fichero de riego (se monta un volumen) |

---

## 6. Despliegue en el laboratorio

La parte de Railway ya está en marcha. En el laboratorio:

- **PC 1:** operarios (`WM_FO`) y oficina meteorológica (`WM_W`).
- **PC 2:** una pareja Monitor y Engine por cada estación (`WM_WS_M` y `WM_WS_E`).

Todo con Docker, sin IDE. Los comandos exactos, las comprobaciones y las pruebas de seguridad y de caída están en **`comandos_pruebas_watermanagement.txt`**.

Resumen de la secuencia:

1. `docker pull` de las imágenes `fo`, `w` y `ws`.
2. Lanzar el Monitor de cada estación (terminal con `-it`), con `registry_cert.pem` en la carpeta de lanzamiento, y, en su menú, **1) Registrarse** y **2) Autenticarse**. En las veces siguientes se autentica solo.
3. Lanzar el Engine de cada estación.
4. Lanzar WM_W (con la API key en el fichero `config/api_key.txt`, montado con `-v`) y los operarios (WM_FO).
5. Seguir el sistema en el panel de Central, en su auditoría (`/auditoria`) y en el Front.

### Cambiar las ciudades sin reiniciar

En el menú de WM_W, la opción **2** cambia la ciudad de una estación. Se aplica en el siguiente ciclo de consulta (4 s). Si una ciudad baja de 0 ºC, la estación pasa a *Fuera de servicio* (si estaba regando, termina el riego y después se bloquea). Al volver a una temperatura favorable, se cancela la alerta y la estación se restaura.

---

## 7. Probar la parte de la nube en local

```
REGISTRY_CENTRAL_KEY=<una-clave-larga> docker compose up --build
```

Arranca Kafka (9092), el Registry (http://localhost:8000/health) y Central (sockets en el 7000 y panel en http://localhost:8080). Los Monitores, Engines y FO se lanzan aparte con `docker run`. En local el Registry va por HTTP; en Railway va por HTTPS con su certificado propio.

---

## 8. Uso de IA

Los prompts utilizados están en la carpeta `prompts/`:

- Release 1: `prompts/central`, `prompts/operator-app` y `prompts/watering-station`.
- Release 2: `prompts/release2`.

La IA se ha usado como apoyo. Los cambios del repositorio los realizan los alumnos con sus propios commits.