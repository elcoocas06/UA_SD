# ==================================================================================================
# WM_Registry: servidor REST donde las estaciones de riego se dan de alta y de baja
#
# Uso:  python WM_Registry.py 
#
# Variables de entorno:
#   REGISTRY_CENTRAL_KEY  (OBLIGATORIA) clave compartida con WM_Central. Solo quien la conozca puede
#                         consultar las claves públicas de las estaciones y publicar la de Central
#   PORT                  puerto HTTP (Railway lo pone solo). Por defecto 8000
#   WM_REGISTRY_DB        ruta de la base de datos SQLite (en Railway: dentro de un volumen)
#   REGISTRY_CERT, REGISTRY_KEY   (opcionales) certificado y clave privada. Si se indican, el
#                         servidor habla HTTPS él mismo (útil con un certificado autofirmado).
#                         En Railway no hacen falta: Railway ya sirve el dominio público con HTTPS
#
# GRUPOS DE FUNCIONES (cada uno con su cabecera "##########" más abajo):
#   LOG ............... registrar_evento                       -> quién, desde dónde y qué (auditoría del Registry)
#   BASE DE DATOS ..... db_ejecutar, iniciar_db                -> SQLite
#   VALIDACIÓN ........ normalizar_clave_publica               -> comprobar que una clave pública es razonable
#   SERVIDOR HTTP ..... clase RegistryHandler, agrupada por verbo:
#       POST (alta) 
#       GET (consultas) 
#       PUT (modificar / publicar clave de Central) 
#       DELETE (baja)
#
# Idea general (RSA):
#   - Cada estación genera en su máquina un par de claves RSA. La PRIVADA no sale nunca de la estación.
#   - Al darse de alta envía aquí su clave PÚBLICA, junto con su ID y su ubicación. El Registry la guarda.
#   - Central publica aquí su propia clave pública. Así las estaciones saben con qué clave comprobar que
#     hablan con la Central auténtica (el canal HTTPS garantiza que esa clave viene del Registry).
#   - Cuando una estación se autentica en Central, esta le pide al Registry la clave pública de esa
#     estación y comprueba con ella la firma. El Registry nunca ve ninguna clave privada.
#
# API (todo en JSON):
#   POST   /stations                   {"id", "ubicacion", "clave_publica": {"n": hex, "e": hex}}
#                                      -> 201 {"id", "ubicacion", "token", "token_expira", "clave_publica_central"}
#                                         (el token se da UNA vez; sirve para consultar, modificar y dar de baja)
#                                      -> 409 si el ID ya está registrado, 400 si los datos no son válidos
#   GET    /stations/<id>              cabecera X-Token -> 200 {"id", "ubicacion", "fecha_alta", "token_expira"}
#   POST   /stations/<id>/token        cabecera X-Token (aún vigente) -> 200 {"token", "token_expira"}: token NUEVO, el anterior deja de valer
#                                      (o cabecera X-Central-Key: Central reemite el token de una estación cuyo token ya caducó)
#   PUT    /stations/<id>              cabecera X-Token, cuerpo {"ubicacion"?, "clave_publica"?} -> 200
#                                      (cambiar de ubicación o renovar el par de claves RSA)
#   DELETE /stations/<id>              cabecera X-Token -> 200 {"baja": true}
#   GET    /stations/<id>/clave_publica   cabecera X-Central-Key (solo Central)
#                                      -> 200 {"id", "ubicacion", "clave_publica"} | 404 si no está registrada
#   PUT    /central/clave_publica      cabecera X-Central-Key, cuerpo {"clave_publica": {...}} -> 200
#   GET    /central/clave_publica      (pública) -> 200 {"clave_publica": {...}} | 404 si Central aún no la ha publicado
#   GET    /health                     -> 200 {"estado": "ok"}
#
# Caducidad del token: cada token vale WM_TOKEN_TTL segundos (por defecto 86400 = 24 h). Con un token caducado
# GET/PUT/DELETE/POST-token responden 401 {"motivo": "TOKEN_CADUCADO"}. La autenticación en Central NO usa el token
# (usa las firmas RSA), así que una estación con el token caducado puede seguir autenticándose.
# ==================================================================================================

import json        
import os          
import sqlite3
import sys         
import threading   
import time  
import hmac        # compare_digest: comparar el token y la clave de Central sin que el tiempo de respuesta delate cuánto coinciden
import re          # expresión regular que valida el formato del ID de la estación
import ssl         # envolver el socket en TLS para servir HTTPS con un certificado propio (opcional)   
import secrets     # generar el token aleatorio y criptográficamente seguro que se entrega en el alta   
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer   # servidor HTTP: el handler atiende cada petición y ThreadingHTTPServer usa un hilo por cliente

DB_FILE = os.environ.get("WM_REGISTRY_DB", "registry.db")
CLAVE_CENTRAL = os.environ.get("REGISTRY_CENTRAL_KEY", "")
CERT = os.environ.get("REGISTRY_CERT", "")
CLAVE_PRIVADA = os.environ.get("REGISTRY_KEY", "")
TOKEN_TTL = int(os.environ.get("WM_TOKEN_TTL", 86400))   # segundos que vale un token desde que se emite (24 h por defecto)

ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
MAX_CUERPO = 8192                                      # bytes máximos para una petición
SEPARADORES = "#;|"

lock_db = threading.Lock()                             # protege el acceso a SQLite



########## LOG ##########

# Escribe por pantalla una línea JSON con fecha, evento, IP, estación y detalle
def registrar_evento(evento, ip, ws_id="-", detalle=""):
    print(json.dumps({"fecha": time.strftime("%Y-%m-%d %H:%M:%S"), "evento": evento,
                      "ip": ip, "estacion": ws_id, "detalle": detalle}, ensure_ascii=False), flush=True)


# Convierte un instante en segundos (epoch) al texto "AAAA-MM-DD HH:MM:SS" que se muestra en respuestas y logs.
def texto_fecha(segundos):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(segundos))


########## BASE DE DATOS ##########

# Ejecuta una consulta SQL; con leer=True devuelve las filas.
def db_ejecutar(sql, params=(), leer=False):
    with lock_db:                                      
        con = sqlite3.connect(DB_FILE)
        try:
            cursor = con.execute(sql, params)
            filas = cursor.fetchall() if leer else None
            con.commit()    # guarda los cambios (INSERT/UPDATE/DELETE)
            return filas
        finally:
            con.close()                               


# Crea las tablas si no existen y añade la columna de caducidad del token a una BD creada antes de que existiera.
def iniciar_db():
    db_ejecutar("CREATE TABLE IF NOT EXISTS estaciones "
                "(id TEXT PRIMARY KEY, ubicacion TEXT, clave_publica TEXT, token TEXT, fecha_alta TEXT, token_expira INTEGER)")
    # columnas que tiene realmente la tabla (si ya existía de antes, puede no tener token_expira)
    columnas = [c[1] for c in db_ejecutar("PRAGMA table_info(estaciones)", leer=True)]
    if "token_expira" not in columnas:
        db_ejecutar("ALTER TABLE estaciones ADD COLUMN token_expira INTEGER")
        # los tokens que ya existían empiezan a contar desde ahora
        db_ejecutar("UPDATE estaciones SET token_expira = ?", (int(time.time()) + TOKEN_TTL,))
    # Una sola fila: la clave pública de Central
    db_ejecutar("CREATE TABLE IF NOT EXISTS central (id INTEGER PRIMARY KEY CHECK (id = 1), clave_publica TEXT)")


########## VALIDACIÓN DE CLAVES PÚBLICAS ##########

# Comprueba que una clave pública {n, e} es razonable y la devuelve como texto JSON; si no vale, devuelve None.
def normalizar_clave_publica(datos):
    # Comprueba que es {"n": hex, "e": hex} con valores razonables y devuelve el texto JSON canónico. None si no vale.
    # (El Registry no hace cuentas con RSA: solo guarda la clave y se la entrega a quien la pida)
    try:
        # n y e llegan como texto hexadecimal: se convierten a números (falla si faltan, no son texto o no son hex)
        n, e = int(datos["n"], 16), int(datos["e"], 16)
    except (KeyError, TypeError, ValueError):
        return None
    # rechaza tamaños raros (fuera de 1024-4096 bits), n o e pares (nunca son válidos en RSA), e muy pequeño o mayor que n
    if not 1024 <= n.bit_length() <= 4096 or n % 2 == 0 or e < 3 or e % 2 == 0 or e >= n:
        return None
    # texto canónico (hex en minúscula y sin ceros a la izquierda): así la misma clave se guarda siempre igual
    return json.dumps({"n": format(n, "x"), "e": format(e, "x")})


########## SERVIDOR HTTP ##########

# Atiende cada petición HTTP del Registry: do_POST (alta), do_GET (consultas), do_PUT (modificar) y do_DELETE (baja).
class RegistryHandler(BaseHTTPRequestHandler):

    # Envía al cliente una respuesta JSON con el código HTTP indicado (200, 201, 404...).
    def responder(self, codigo, datos):
        cuerpo = json.dumps(datos).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(cuerpo)))   # el cliente necesita saber cuántos bytes tiene el cuerpo
        self.end_headers()
        self.wfile.write(cuerpo)

    # Devuelve la IP del cliente para el log, teniendo en cuenta un proxy que pueda haber delante.
    def ip(self):
        # Detrás del proxy de Railway la IP real viene en X-Forwarded-For
        reenviada = self.headers.get("X-Forwarded-For", "")
        # si hay varias IPs (cadena de proxies), la primera es la del cliente original
        return reenviada.split(",")[0].strip() if reenviada else self.client_address[0]

    # Lee el cuerpo de la petición y lo devuelve como diccionario; si no es válido responde el error y devuelve None.
    def leer_json(self):
        try:
            longitud = int(self.headers.get("Content-Length", 0))
        except ValueError:
            longitud = -1
        # se limita el tamaño para que nadie pueda mandar cuerpos enormes o vacíos
        if longitud <= 0 or longitud > MAX_CUERPO:
            self.responder(400, {"error": "cuerpo vacío o demasiado grande"})
            return None
        try:
            datos = json.loads(self.rfile.read(longitud).decode())
            if not isinstance(datos, dict):                # debe ser un objeto JSON, no una lista ni un número
                raise ValueError
            return datos
        except ValueError:
            self.responder(400, {"error": "JSON no válido"})
            return None

    token_caducado = False                             # se pone a True si el token era el correcto pero ya caducó

    # Comprueba que X-Token coincide con el token guardado de esa estación y que no ha caducado; devuelve su fila o None.
    def token_valido(self, ws_id):
        self.token_caducado = False
        filas = db_ejecutar("SELECT ubicacion, token, fecha_alta, token_expira FROM estaciones WHERE id = ?", (ws_id,), leer=True)
        if not filas:
            return None
        enviado = self.headers.get("X-Token", "")
        # compare_digest compara en tiempo constante: no se puede deducir el token por lo que tarda en responder
        if not hmac.compare_digest(enviado.encode(), filas[0][1].encode()):
            return None
        # el token es el correcto: se mira si sigue dentro de su plazo de validez
        if int(filas[0][3] or 0) <= time.time():
            self.token_caducado = True
            return None
        return filas[0]

    # Responde 401 cuando el token no vale, distinguiendo "caducado" de "no existe o incorrecto", y lo deja en el log.
    def rechazar_token(self, evento, ws_id):
        if self.token_caducado:
            registrar_evento(evento, self.ip(), ws_id, "token caducado")
            self.responder(401, {"error": "token caducado", "motivo": "TOKEN_CADUCADO"})
        else:
            registrar_evento(evento, self.ip(), ws_id, "no existe o token incorrecto")
            self.responder(401, {"error": "estación no encontrada o token incorrecto"})

    # Comprueba que la petición trae la clave compartida con Central; si no, la rechaza con 403 y lo registra.
    def es_central(self):
        # ¿La petición trae la clave compartida con Central?
        enviada = self.headers.get("X-Central-Key", "")
        if hmac.compare_digest(enviada.encode(), CLAVE_CENTRAL.encode()):
            return True
        # clave incorrecta: queda en el log (con la IP) para poder detectar intentos de acceso
        registrar_evento("ACCESO_NO_AUTORIZADO", self.ip(), "-", f"{self.command} {self.path}: clave de Central incorrecta")
        self.responder(403, {"error": "no autorizado"})
        return False

    # Devuelve la clave pública de Central guardada en la BD (como diccionario), o None si aún no la ha publicado.
    def clave_central_guardada(self):
        filas = db_ejecutar("SELECT clave_publica FROM central WHERE id = 1", leer=True)
        return json.loads(filas[0][0]) if filas else None

    #  POST

    # Alta de una estación: valida los datos, guarda su clave pública y devuelve el token (una sola vez) y la clave pública de Central.
    def do_POST(self):
        partes = self.path.strip("/").split("/")
        if len(partes) == 3 and partes[0] == "stations" and partes[2] == "token":
            self.renovar_token(partes[1])                  # POST /stations/<id>/token: token nuevo
            return
        if self.path != "/stations":
            self.responder(404, {"error": "ruta no encontrada"})
            return
    
        datos = self.leer_json()
        if datos is None:
            return
        
        ws_id = str(datos.get("id", "")).strip()
        ubicacion = str(datos.get("ubicacion", "")).strip() or "UNKNOWN"
        clave_publica = normalizar_clave_publica(datos.get("clave_publica"))
        # ID con formato válido, ubicación corta y sin separadores del protocolo (#;|) y clave pública correcta
        if (not ID_VALIDO.match(ws_id) or len(ubicacion) > 60 or any(c in ubicacion for c in SEPARADORES)
                or clave_publica is None):
            registrar_evento("ALTA_RECHAZADA", self.ip(), ws_id, "datos no válidos")
            self.responder(400, {"error": "id (letras, números, - y _; máx. 32), ubicación o clave pública no válidos"})
            return
        token = secrets.token_urlsafe(32)                  # token aleatorio de 32 bytes: solo se entrega ahora, en esta respuesta
        expira = int(time.time()) + TOKEN_TTL              # instante a partir del cual el token ya no vale

        try:
            db_ejecutar("INSERT INTO estaciones VALUES (?, ?, ?, ?, ?, ?)",
                        (ws_id, ubicacion, clave_publica, token, time.strftime("%Y-%m-%d %H:%M:%S"), expira))
        except sqlite3.IntegrityError:                     # el ID es clave primaria: si ya existe, la BD lo rechaza -> 409
            registrar_evento("ALTA_RECHAZADA", self.ip(), ws_id, "ya estaba registrada")
            self.responder(409, {"error": f"la estación {ws_id} ya está registrada"})
            return
        
        registrar_evento("ALTA", self.ip(), ws_id, ubicacion)
        self.responder(201, {"id": ws_id, "ubicacion": ubicacion, "token": token, "token_expira": texto_fecha(expira),
                                "clave_publica_central": self.clave_central_guardada()})

    # Emite un token nuevo para una estación (el anterior deja de valer): con su token vigente, o con la clave de Central.
    def renovar_token(self, ws_id):
        if not ID_VALIDO.match(ws_id):
            self.responder(404, {"error": "ruta no encontrada"})
            return
        if self.headers.get("X-Central-Key") is not None:
            # camino de Central: sirve para estaciones cuyo token ya caducó (no hay otra forma de recuperarlo)
            if not self.es_central():
                return
            if not db_ejecutar("SELECT id FROM estaciones WHERE id = ?", (ws_id,), leer=True):
                self.responder(404, {"error": f"la estación {ws_id} no está registrada"})
                return
            quien = "reemitido por Central"
        else:
            # camino normal: la estación demuestra que tiene un token todavía vigente
            if self.token_valido(ws_id) is None:
                self.rechazar_token("RENOVACION_RECHAZADA", ws_id)
                return
            quien = "renovado por la estación"
        token = secrets.token_urlsafe(32)
        expira = int(time.time()) + TOKEN_TTL
        db_ejecutar("UPDATE estaciones SET token = ?, token_expira = ? WHERE id = ?", (token, expira, ws_id))
        registrar_evento("TOKEN_RENOVADO", self.ip(), ws_id, f"{quien}; caduca {texto_fecha(expira)}")
        self.responder(200, {"id": ws_id, "token": token, "token_expira": texto_fecha(expira)})

    #  GET 

    # Reparte las consultas según la ruta: salud, clave de Central, clave pública de una estación (solo Central) o datos de una estación (con token).
    def do_GET(self):
        # se parte la ruta en trozos: /stations/WS-01/clave_publica -> ["stations", "WS-01", "clave_publica"]
        partes = self.path.strip("/").split("/")
        if self.path == "/health":
            self.responder(200, {"estado": "ok"})
        elif self.path == "/central/clave_publica":
            clave = self.clave_central_guardada()
            if clave is None:
                self.responder(404, {"error": "Central todavía no ha publicado su clave pública"})
            else:
                self.responder(200, {"clave_publica": clave})
        elif len(partes) == 3 and partes[0] == "stations" and partes[2] == "clave_publica":
            self.clave_de_estacion(partes[1])
        elif len(partes) == 2 and partes[0] == "stations":
            ws_id = partes[1]
            fila = self.token_valido(ws_id) if ID_VALIDO.match(ws_id) else None
            if fila is None:
                self.rechazar_token("CONSULTA_RECHAZADA", ws_id)
            else:
                self.responder(200, {"id": ws_id, "ubicacion": fila[0], "fecha_alta": fila[2], "token_expira": texto_fecha(fila[3])})
        else:
            self.responder(404, {"error": "ruta no encontrada"})

    # Entrega a Central la clave pública de una estación (para que compruebe su firma); 404 si no está registrada.
    def clave_de_estacion(self, ws_id):
        # Solo para WM_Central: devuelve la clave pública de una estación para comprobar su firma
        if not self.es_central():
            return
        # solo se consulta la BD si el ID tiene un formato válido; si no, se trata como "no registrada"
        filas = db_ejecutar("SELECT ubicacion, clave_publica FROM estaciones WHERE id = ?", (ws_id,), leer=True) \
            if ID_VALIDO.match(ws_id) else []
        if not filas:
            registrar_evento("CLAVE_NO_REGISTRADA", self.ip(), ws_id, "NO_REGISTRADA")
            self.responder(404, {"registrada": False})
            return
        registrar_evento("CLAVE_CONSULTADA", self.ip(), ws_id)
        self.responder(200, {"id": ws_id, "ubicacion": filas[0][0], "clave_publica": json.loads(filas[0][1])})

    # PUT 

    # Reparte las modificaciones según la ruta: publicar la clave de Central o modificar una estación.
    def do_PUT(self):
        partes = self.path.strip("/").split("/")
        if self.path == "/central/clave_publica":
            self.publicar_clave_central()
        elif len(partes) == 2 and partes[0] == "stations":
            self.modificar(partes[1])
        else:
            self.responder(404, {"error": "ruta no encontrada"})

    # Guarda la clave pública que publica Central (solo con su clave compartida) para que las estaciones puedan consultarla.
    def publicar_clave_central(self):
        if not self.es_central():
            return
        datos = self.leer_json()
        if datos is None:
            return
        clave = normalizar_clave_publica(datos.get("clave_publica"))
        if clave is None:
            self.responder(400, {"error": "clave pública no válida"})
            return
        anterior = db_ejecutar("SELECT clave_publica FROM central WHERE id = 1", leer=True)
        # INSERT OR REPLACE: la tabla tiene una única fila (id = 1); si ya había clave, se sustituye
        db_ejecutar("INSERT OR REPLACE INTO central VALUES (1, ?)", (clave,))
        if not anterior or anterior[0][0] != clave:       # solo se registra cuando cambia (Central la reenvía cada minuto)
            registrar_evento("CLAVE_CENTRAL_PUBLICADA", self.ip(), "CENTRAL", "nueva clave pública de Central")
        self.responder(200, {"publicada": True})

    # Permite a una estación (con su token) cambiar su ubicación o renovar su clave pública RSA.
    def modificar(self, ws_id):
        # Una estación cambia su ubicación o renueva su par de claves RSA (necesita su token)
        fila = self.token_valido(ws_id) if ID_VALIDO.match(ws_id) else None
        if fila is None:
            self.rechazar_token("MODIFICACION_RECHAZADA", ws_id)
            return
        datos = self.leer_json()
        if datos is None:
            return
        cambios = []                                       # lista de lo que se ha cambiado, para la respuesta y el log
        # cada campo es opcional: solo se cambia lo que venga en la petición
        if "ubicacion" in datos:
            ubicacion = str(datos["ubicacion"]).strip()
            if not ubicacion or len(ubicacion) > 60 or any(c in ubicacion for c in SEPARADORES):
                self.responder(400, {"error": "ubicación no válida"})
                return
            db_ejecutar("UPDATE estaciones SET ubicacion = ? WHERE id = ?", (ubicacion, ws_id))
            cambios.append("ubicación")
        if "clave_publica" in datos:
            clave = normalizar_clave_publica(datos["clave_publica"])
            if clave is None:
                self.responder(400, {"error": "clave pública no válida"})
                return
            db_ejecutar("UPDATE estaciones SET clave_publica = ? WHERE id = ?", (clave, ws_id))
            cambios.append("clave pública")
        if not cambios:
            self.responder(400, {"error": "nada que modificar (ubicacion o clave_publica)"})
            return
        registrar_evento("MODIFICACION", self.ip(), ws_id, ", ".join(cambios))
        self.responder(200, {"modificada": cambios})

    #  DELETE 

    # Baja de una estación: borra su registro si el token es correcto (después ya no podrá autenticarse en Central).
    def do_DELETE(self):
        partes = self.path.strip("/").split("/")
        if len(partes) != 2 or partes[0] != "stations":
            self.responder(404, {"error": "ruta no encontrada"})
            return
        ws_id = partes[1]
        fila = self.token_valido(ws_id) if ID_VALIDO.match(ws_id) else None
        if fila is None:
            self.rechazar_token("BAJA_RECHAZADA", ws_id)
            return
        db_ejecutar("DELETE FROM estaciones WHERE id = ?", (ws_id,))
        registrar_evento("BAJA", self.ip(), ws_id)
        self.responder(200, {"baja": True})

    # Silencia el log por defecto de http.server, porque ya registramos nosotros lo importante con registrar_evento.
    def log_message(self, *args):
        pass


########## MAIN ##########

# Arranque del programa: comprueba la configuración, prepara la BD y levanta el servidor (HTTPS si hay certificado).
if __name__ == "__main__":
    print("****** WELCOME TO WM_REGISTRY: REGISTRO DE ESTACIONES DE WATERMANAGEMENT ****")
    # sin la clave compartida con Central no se arranca: cualquiera podría pedir las claves de las estaciones
    if not CLAVE_CENTRAL:
        print("[ERROR] Falta la variable de entorno REGISTRY_CENTRAL_KEY (clave compartida con WM_Central)")
        sys.exit(1)

    puerto = int(os.environ.get("PORT", 8000))
    iniciar_db()
    # un hilo atiende cada cliente
    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), RegistryHandler)

    if CERT and CLAVE_PRIVADA:
        # HTTPS propio: se carga el certificado y la clave privada y se cifra el socket con TLS
        contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        contexto.load_cert_chain(CERT, CLAVE_PRIVADA)
        servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True)
        print(f"[REGISTRY] Escuchando en HTTPS, puerto {puerto}")
    else:
        print(f"[REGISTRY] Escuchando en HTTP, puerto {puerto} (HTTPS: certificado propio o el de Railway)")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("Registry detenido")
