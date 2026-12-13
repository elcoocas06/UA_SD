# ==================================================================================================
# WM_Registry: servidor REST donde las estaciones de riego se dan de alta y de baja
#
# Uso:  python WM_Registry.py [puerto]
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
# Idea general (RSA + token):
#   - Cada estación genera en su máquina un par de claves RSA. La PRIVADA no sale nunca de la estación.
#   - Al darse de alta envía aquí su clave PÚBLICA, junto con su ID y su ubicación. El Registry la guarda y le
#     devuelve un TOKEN (su credencial). El token CADUCA (WM_TOKEN_TTL) y aquí solo se guarda su hash.
#   - Central publica aquí su propia clave pública. Así las estaciones saben con qué clave comprobar que
#     hablan con la Central auténtica (el canal HTTPS garantiza que esa clave viene del Registry).
#   - Para autenticarse en Central, la estación le manda su token (cifrado con la clave pública de Central) y una firma
#     RSA. Central le pregunta al Registry si el token es el de esa estación y no ha caducado (POST .../verificar).
#   - Si el token caduca, la estación consigue uno nuevo AUTENTICÁNDOSE AQUÍ con su clave privada (reto + firma).
#     El Registry nunca ve ninguna clave privada.
#
# API (todo en JSON):
#   POST   /stations                   {"id", "ubicacion", "clave_publica": {"n": hex, "e": hex}}
#                                      -> 201 {"id", "ubicacion", "token", "token_expira", "clave_publica_central"}
#                                         (el token se da UNA vez; sirve para consultar, modificar y dar de baja)
#                                      -> 409 si el ID ya está registrado, 400 si los datos no son válidos
#   GET    /stations/<id>              cabecera X-Token -> 200 {"id", "ubicacion", "fecha_alta", "token_expira"}
#   POST   /stations/<id>/token        cabecera X-Token (aún vigente) -> 200 {"token", "token_expira"}: token NUEVO, el anterior deja de valer
#                                      (sin X-Token: cuerpo {"firma": hex} = firma RSA del reto; ver siguiente ruta)
#   POST   /stations/<id>/reto         -> 200 {"nonce": hex}: número aleatorio de un solo uso (vale 30 s). La estación
#                                         firma  "TOKEN|<id>|<nonce>"  con su clave privada y la manda a POST .../token
#   PUT    /stations/<id>              cabecera X-Token, cuerpo {"ubicacion"?, "clave_publica"?} -> 200
#                                      (cambiar de ubicación o renovar el par de claves RSA)
#   DELETE /stations/<id>              cabecera X-Token -> 200 {"baja": true}
#   POST   /stations/<id>/verificar    cabecera X-Central-Key (solo Central), cuerpo {"token"}
#                                      -> 200 {"id", "ubicacion", "clave_publica"} | 404 no registrada
#                                         | 401 {"motivo": "TOKEN_CADUCADO" | "TOKEN_INCORRECTO"}
#   PUT    /central/clave_publica      cabecera X-Central-Key, cuerpo {"clave_publica": {...}} -> 200
#   GET    /central/clave_publica      (pública) -> 200 {"clave_publica": {...}} | 404 si Central aún no la ha publicado
#   GET    /health                     -> 200 {"estado": "ok"}
#
# Caducidad del token: cada token vale WM_TOKEN_TTL segundos (por defecto 60 s). Con un token caducado
# GET/PUT/DELETE/POST-token responden 401 {"motivo": "TOKEN_CADUCADO"} y Central deniega la autenticación.
# ==================================================================================================

import json        # leer/escribir JSON en peticiones, respuestas y log
import os          # leer variables de entorno
import sqlite3     # base de datos local de estaciones
import sys         # salir si falta la clave de Central
import threading   # para los hilos 
import time        # caducidad de tokens y retos
import hmac        # compare_digest: comparar el token y la clave de Central sin que el tiempo de respuesta delate cuánto coinciden
import re          # expresión regular que valida el formato del ID de la estación
import ssl         # envolver el socket en TLS para servir HTTPS con un certificado propio (opcional)   
import secrets     # generar el token aleatorio y criptográficamente seguro que se entrega en el alta   
import hashlib     # SHA-256: del token solo se guarda su hash, nunca el token en claro
import rsa_cod     # nuestro RSA: aquí solo se usa para VERIFICAR la firma con la que una estación pide un token nuevo
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer   # servidor HTTP: el handler atiende cada petición y ThreadingHTTPServer usa un hilo por cliente

# VARIABLES DE ENTORNO 
DB_FILE = os.environ.get("WM_REGISTRY_DB", "registry.db")   # base de datos
CLAVE_CENTRAL = os.environ.get("REGISTRY_CENTRAL_KEY", "")  # secreto compartido con central
CERT = os.environ.get("REGISTRY_CERT", "")                        
CLAVE_PRIVADA = os.environ.get("REGISTRY_KEY", "")          
TOKEN_TTL = int(os.environ.get("WM_TOKEN_TTL", 60))         # segundos de caducidad de un token

# REGLAS DE VALIDACION
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,32}$")        # caracteres especificos para el id
MAX_CUERPO = 8192                                       # bytes máximos para una petición (8KB)
SEPARADORES = "#;|"                                     # caracteres que usa central para separar campos

# RETOS
RETO_VALIDO = 30                                        # segundos que vale un reto (nonce) para pedir un token nuevo con firma RSA
MAX_RETOS = 1000                                        # tope de retos pendientes (evita llenar la memoria)
retos = {}                                              # diccionario temporal: ws_id -> (nonce, fecha de caducidad). Cada reto se usa UNA vez

# CERROJOS
lock_db = threading.Lock()                              # protege el acceso a SQLite
lock_retos = threading.Lock()



########## LOG ##########

# Escribe por pantalla una línea JSON con fecha, evento, IP, estación y detalle
def registrar_evento(evento, ip, ws_id="-", detalle=""):
    print(json.dumps({"fecha": time.strftime("%Y-%m-%d %H:%M:%S"), "evento": evento,
                      "ip": ip, "estacion": ws_id, "detalle": detalle}, ensure_ascii=False), flush=True)


# Hash del token: en la BD solo se guarda esto
def hash_token(token):
    return hashlib.sha256(token.encode()).hexdigest()


# Compara el token recibido con el hash guardado y mira su caducidad: "OK", "CADUCADO" o "INCORRECTO".
def estado_token(enviado, hash_guardado, expira):
    # compare_digest compara en tiempo constante: no se puede deducir el token por lo que tarda en responder
    if not hmac.compare_digest(hash_token(enviado).encode(), str(hash_guardado).encode()):
        return "INCORRECTO"
    return "CADUCADO" if int(expira or 0) <= time.time() else "OK"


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


# Crea las tablas si no existen. Si existen, añade la columna de caducidad del token.
def iniciar_db():
    db_ejecutar("CREATE TABLE IF NOT EXISTS estaciones "
                "(id TEXT PRIMARY KEY, " \
                "ubicacion TEXT, " \
                "clave_publica TEXT, " \
                "token TEXT, " \
                "fecha_alta TEXT, " \
                "token_expira INTEGER)")
    # columnas que tiene realmente la tabla (si ya existía de antes, puede no tener token_expira)
    columnas = [c[1] for c in db_ejecutar("PRAGMA table_info(estaciones)", leer=True)]
    if "token_expira" not in columnas:
        db_ejecutar("ALTER TABLE estaciones ADD COLUMN token_expira INTEGER")
        # los tokens que ya existían empiezan a contar desde ahora
        db_ejecutar("UPDATE estaciones SET token_expira = ?", (int(time.time()) + TOKEN_TTL,))
    # Una sola fila: la clave pública de Central
    db_ejecutar("CREATE TABLE IF NOT EXISTS central "
                "(id INTEGER PRIMARY KEY CHECK (id = 1), " \
                "clave_publica TEXT)")




########## VALIDACIÓN DE CLAVES PÚBLICAS ##########

# Comprueba que una clave pública {n, e} es razonable y la devuelve como texto JSON; si no vale, devuelve None.
def normalizar_clave_publica(datos):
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

    # Comprueba que X-Token es el token guardado de esa estación y que no ha caducado; devuelve su fila o None.
    def token_valido(self, ws_id):
        self.token_caducado = False
        filas = db_ejecutar("SELECT ubicacion, token, fecha_alta, token_expira FROM estaciones WHERE id = ?", (ws_id,), leer=True)
        if not filas:
            return None
        estado = estado_token(self.headers.get("X-Token", ""), filas[0][1], filas[0][3])
        if estado == "CADUCADO":                           # era el token correcto pero ya pasó su plazo
            self.token_caducado = True
        return filas[0] if estado == "OK" else None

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
        if len(partes) == 3 and partes[0] == "stations" and partes[2] == "reto":
            self.dar_reto(partes[1])                       # POST /stations/<id>/reto: nonce que la estación debe firmar
            return
        if len(partes) == 3 and partes[0] == "stations" and partes[2] == "verificar":
            self.verificar_estacion(partes[1])             # POST /stations/<id>/verificar: solo Central (token + clave pública)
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
                        (ws_id, ubicacion, clave_publica, hash_token(token), time.strftime("%Y-%m-%d %H:%M:%S"), expira))
        except sqlite3.IntegrityError:                     # el ID es clave primaria: si ya existe, la BD lo rechaza -> 409
            registrar_evento("ALTA_RECHAZADA", self.ip(), ws_id, "ya estaba registrada")
            self.responder(409, {"error": f"la estación {ws_id} ya está registrada"})
            return
        
        registrar_evento("ALTA", self.ip(), ws_id, ubicacion)
        self.responder(201, {"id": ws_id, "ubicacion": ubicacion, "token": token, "token_expira": texto_fecha(expira),
                                "clave_publica_central": self.clave_central_guardada()})

    # Emite un token nuevo para una estación (el anterior deja de valer): con su token vigente o con una firma RSA del reto.
    def renovar_token(self, ws_id):
        if not ID_VALIDO.match(ws_id):
            self.responder(404, {"error": "ruta no encontrada"})
            return
        if self.headers.get("X-Token") is not None:
            # camino normal: la estación demuestra que tiene un token todavía vigente
            if self.token_valido(ws_id) is None:
                self.rechazar_token("RENOVACION_RECHAZADA", ws_id)
                return
            quien = "renovado con su token"
        else:
            # token caducado o perdido: la estación se autentica AQUÍ demostrando que tiene su clave privada RSA
            if not self.firma_del_reto_valida(ws_id):
                return
            quien = "renovado con firma RSA"
        token = secrets.token_urlsafe(32)
        expira = int(time.time()) + TOKEN_TTL
        db_ejecutar("UPDATE estaciones SET token = ?, token_expira = ? WHERE id = ?", (hash_token(token), expira, ws_id))
        registrar_evento("TOKEN_RENOVADO", self.ip(), ws_id, f"{quien}; caduca {texto_fecha(expira)}")
        self.responder(200, {"id": ws_id, "token": token, "token_expira": texto_fecha(expira)})

    # Da a una estación registrada un número aleatorio de un solo uso (reto) para que lo firme con su clave privada.
    def dar_reto(self, ws_id):
        if not ID_VALIDO.match(ws_id) or not db_ejecutar("SELECT id FROM estaciones WHERE id = ?", (ws_id,), leer=True):
            self.responder(404, {"error": f"la estación {ws_id} no está registrada"})
            return
        nonce = secrets.token_hex(16)
        ahora = time.time()
        with lock_retos:
            for k in [k for k, (_, caduca) in retos.items() if caduca <= ahora]:   # se tiran los retos caducados
                del retos[k]
            if len(retos) >= MAX_RETOS:
                self.responder(503, {"error": "demasiados retos pendientes, inténtalo en unos segundos"})
                return
            retos[ws_id] = (nonce, ahora + RETO_VALIDO)    # un reto nuevo sustituye al anterior de esa estación
        self.responder(200, {"nonce": nonce})

    # Comprueba la firma RSA del reto con la clave pública guardada. Si no es válida responde 401 y devuelve False.
    def firma_del_reto_valida(self, ws_id):
        datos = self.leer_json()
        if datos is None:
            return False
        with lock_retos:
            reto = retos.pop(ws_id, None)                  # pop: el reto sirve UNA sola vez (anti-replay)
        filas = db_ejecutar("SELECT clave_publica FROM estaciones WHERE id = ?", (ws_id,), leer=True)
        valida = False
        if reto is not None and reto[1] > time.time() and filas:
            try:
                pub = rsa_cod.publica_de_json(json.loads(filas[0][0]))
                firma = bytes.fromhex(str(datos.get("firma", "")))
                valida = rsa_cod.verificar(pub, f"TOKEN|{ws_id}|{reto[0]}".encode(), firma)
            except (ValueError, rsa_cod.ErrorRSA):
                valida = False
        if not valida:
            registrar_evento("RENOVACION_RECHAZADA", self.ip(), ws_id, "firma del reto no válida o reto caducado")
            self.responder(401, {"error": "firma no válida o reto caducado"})
        return valida

    # Para Central: comprueba el token de una estación (existe, es el suyo y no ha caducado) y le da su clave pública.
    def verificar_estacion(self, ws_id):
        if not self.es_central():
            return
        datos = self.leer_json()
        if datos is None:
            return
        # solo se consulta la BD si el ID tiene un formato válido; si no, se trata como "no registrada"
        filas = db_ejecutar("SELECT ubicacion, clave_publica, token, token_expira FROM estaciones WHERE id = ?", (ws_id,), leer=True) \
            if ID_VALIDO.match(ws_id) else []
        if not filas:
            registrar_evento("VERIFICACION_RECHAZADA", self.ip(), ws_id, "NO_REGISTRADA")
            self.responder(404, {"registrada": False})
            return
        estado = estado_token(str(datos.get("token", "")), filas[0][2], filas[0][3])
        if estado != "OK":
            registrar_evento("VERIFICACION_RECHAZADA", self.ip(), ws_id, f"TOKEN_{estado}")
            self.responder(401, {"error": f"token {estado.lower()}", "motivo": f"TOKEN_{estado}"})
            return
        registrar_evento("VERIFICACION_OK", self.ip(), ws_id)
        self.responder(200, {"id": ws_id, "ubicacion": filas[0][0], "clave_publica": json.loads(filas[0][1])})



    #  GET 

    # Reparte las consultas según la ruta: salud, clave pública de Central o datos de una estación (con token).
    def do_GET(self):
        # se parte la ruta en trozos: /stations/WS-01 -> ["stations", "WS-01"]
        partes = self.path.strip("/").split("/")
        if self.path == "/health":
            self.responder(200, {"estado": "ok"})
        elif self.path == "/central/clave_publica":
            clave = self.clave_central_guardada()
            if clave is None:
                self.responder(404, {"error": "Central todavía no ha publicado su clave pública"})
            else:
                self.responder(200, {"clave_publica": clave})
        elif len(partes) == 2 and partes[0] == "stations":
            ws_id = partes[1]
            fila = self.token_valido(ws_id) if ID_VALIDO.match(ws_id) else None
            if fila is None:
                self.rechazar_token("CONSULTA_RECHAZADA", ws_id)
            else:
                self.responder(200, {"id": ws_id, "ubicacion": fila[0], "fecha_alta": fila[2], "token_expira": texto_fecha(fila[3])})
        else:
            self.responder(404, {"error": "ruta no encontrada"})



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

    # HTTPS propio: si el certificado y la clave llegan en variables (así no están en el repositorio), se guardan en /tmp
    if os.environ.get("REGISTRY_CERT_PEM") and os.environ.get("REGISTRY_KEY_PEM"):
        CERT, CLAVE_PRIVADA = "/tmp/cert.pem", "/tmp/key.pem"
        open(CERT, "w").write(os.environ["REGISTRY_CERT_PEM"])
        open(CLAVE_PRIVADA, "w").write(os.environ["REGISTRY_KEY_PEM"])
        os.chmod(CLAVE_PRIVADA, 0o600)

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
