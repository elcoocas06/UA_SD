# ==================================================================================================
# seguridad: funciones de seguridad de WM_Central
#
#   - Tiene su propio par de claves RSA (fichero) y publica la clave pública en el Registry.
#   - Autentica a las estaciones: comprueba su firma RSA con la clave pública que da el Registry.
#   - Genera, guarda (SQLite), consulta y revoca la clave simétrica ÚNICA de cada estación, y se la
#     entrega al Monitor cifrada con la clave pública RSA de esa estación.
#   - Cifra las órdenes que van a un Engine y descifra los eventos que llegan de él (Fernet).
#
# No importa nada de WM_Central.py (ese fichero arranca todo al importarlo): recibe la función
# de la base de datos como parámetro.
#
# Reparto de papeles (por qué dos tipos de cifrado):
#   RSA (asimétrico, lento)    -> solo para autenticarse y para entregar la clave simétrica una vez
#   Fernet (simétrico, rápido) -> para cifrar todos los mensajes de Kafka
#
# GRUPOS DE FUNCIONES de GestorClaves (cada uno con su cabecera "##########" más abajo):
#   BASE DE DATOS Y RSA DE CENTRAL .. iniciar, _cargar_o_generar_rsa      -> arranque y claves RSA de Central
#   CLAVES SIMÉTRICAS POR ESTACIÓN .. obtener_o_crear, revocar, esta_revocada, ids_con_clave
#   REGISTRY (HTTPS) ................ _llamar_registry, publicar_clave_central, publicar_en_segundo_plano
#   AUTENTICACIÓN DE UNA ESTACIÓN ... nuevo_nonce, nonce_valido, firmar_reto, verificar_estacion, clave_para_monitor
#   CIFRADO DE KAFKA ................ empaquetar, desempaquetar_evento
#   CIFRADO DEL SOCKET MONITOR ...... cifrar_sesion, descifrar_sesion  -> todo lo que sigue a la autenticación va cifrado
#
# Formato de un mensaje de Kafka cifrado:   <ID_WS>#<mensaje cifrado con Fernet>
# El ID va en claro para saber qué clave usar; el contenido (tipo, caudal, operario...) va cifrado.
#
# Autenticación (lo que firma cada parte; "nonce" = número aleatorio de un solo uso):
#   Monitor -> Central:  HELLO#ID#ubicación#nonce_m
#   Central -> Monitor:  CHALLENGE#nonce_c#firma_central        firma de  CENTRAL|ID|nonce_m|nonce_c
#   Monitor -> Central:  PROOF#firma_estación#token_cifrado     firma de  ESTACION|ID|nonce_m|nonce_c|token_cifrado
#   Central -> Monitor:  OK#clave_cifrada#firma_central         firma de  CLAVE|ID|nonce_m|nonce_c|clave_cifrada
# Así las dos partes demuestran quiénes son (autenticación mutua), un mensaje grabado no sirve en otra
# sesión (los nonces cambian) y nadie puede cambiar la clave en el camino (va firmada).
# El token (credencial caducable que da el Registry) viaja CIFRADO con la clave pública RSA de Central: nunca en claro.
# Central lo descifra y le pregunta al Registry si es el de esa estación y si no ha caducado.
# ==================================================================================================

import json                         # pasar claves RSA y respuestas del Registry de texto JSON a diccionario y al revés
import os                           # ficheros de claves: comprobar si existen, crear la carpeta y fijar permisos 600
import re                           # expresión regular que valida el formato del nonce
import secrets                      # generar nonces aleatorios de un solo uso
import ssl                          # contexto TLS que valida el certificado del Registry (HTTPS)
import threading                    # Lock para proteger las claves cuando varios hilos las usan a la vez
import time                         # pausas entre publicaciones de la clave de Central
import urllib.error                 # capturar los errores HTTP (404, 403...) que devuelve el Registry
import urllib.request               # hacer las peticiones HTTPS al Registry sin instalar librerías externas

from cryptography.fernet import Fernet, InvalidToken   # cifrado simétrico (AES + HMAC) de los mensajes de Kafka; InvalidToken = mensaje alterado o clave distinta

import rsa_cod                   # nuestro RSA: firmar, verificar y cifrar la clave de cada estación

SEP = "#"
TIMEOUT_REGISTRY = 3          # segundos máximos esperando al Registry (el Monitor espera 10 en total)
NONCE_VALIDO = re.compile(r"^[0-9a-f]{16,64}$")
PERIODO_PUBLICACION = 60      # cada cuántos segundos se vuelve a publicar la clave de Central (por si el Registry la perdió)
REINTENTO_PUBLICACION = 5     # y cada cuántos se reintenta si falla


# Error propio de este módulo: sin clave, mensaje que no se puede descifrar, ID que no coincide...
class ErrorSeguridad(Exception):
    """Cualquier fallo de seguridad: sin clave, mensaje que no se puede descifrar, etc."""


# Error de un mensaje que llega pero NO se puede leer (clave distinta o mensaje alterado). Se distingue del resto
# porque Central lo muestra como INCIDENCIA de la estación ("Mensajes no comprensibles") y se recupera sola cuando
# vuelven a llegar mensajes legibles.
class MensajeIlegible(ErrorSeguridad):
    """Mensaje que no se puede descifrar (clave distinta o mensaje alterado)."""


# Textos que se firman. Deben ser IDÉNTICOS en seguridad_ws.py (el Monitor firma y comprueba lo mismo)
def _texto_central(ws_id, nonce_m, nonce_c):
    return f"CENTRAL|{ws_id}|{nonce_m}|{nonce_c}".encode()


# Texto que firma la ESTACIÓN en el PROOF para demostrar que posee su clave privada. Incluye el token cifrado
# para que nadie pueda cambiarlo por el camino.
def _texto_estacion(ws_id, nonce_m, nonce_c, token_cifrado_hex):
    return f"ESTACION|{ws_id}|{nonce_m}|{nonce_c}|{token_cifrado_hex}".encode()


# Texto que firma Central al entregar la clave de cifrado (incluye la clave ya cifrada, para que nadie la cambie).
def _texto_clave(ws_id, nonce_m, nonce_c, clave_cifrada_hex):
    return f"CLAVE|{ws_id}|{nonce_m}|{nonce_c}|{clave_cifrada_hex}".encode()


# Guarda y reparte las claves de Central: su par RSA, la clave simétrica de cada estación y la autenticación contra el Registry.
class GestorClaves:

    # Prepara el gestor: guarda la función de base de datos, la dirección del Registry y las tablas en memoria de claves.
    def __init__(self, db_ejecutar, registry_url="", clave_central="", ruta_rsa="central_rsa.json"):
        self.db = db_ejecutar                       # función db_ejecutar(sql, params, leer) de WM_Central
        self.registry_url = registry_url.rstrip("/")
        self.clave_central = clave_central          # clave compartida Central <-> Registry (variable de entorno)
        self.ruta_rsa = ruta_rsa
        self._rsa = None                            # par de claves RSA de Central (cargado en iniciar)
        self._claves = {}                           # ws_id -> clave simétrica (texto). Solo estaciones con clave vigente
        self._revocadas = set()                     # ws_id cuya clave ha sido revocada y aún no se ha renovado
        self._lock = threading.Lock()

    ########## BASE DE DATOS Y CLAVES RSA DE CENTRAL ##########

    def iniciar(self, log=print):
        # Crea la tabla y carga en memoria las claves guardadas (así sobreviven a un reinicio de Central)
        self.db("CREATE TABLE IF NOT EXISTS claves (id TEXT PRIMARY KEY, clave TEXT, revocada INTEGER DEFAULT 0)")
        # se recuperan de la BD las claves guardadas: las revocadas se anotan aparte y no se cargan
        with self._lock:
            for ws_id, clave, revocada in self.db("SELECT id, clave, revocada FROM claves", leer=True):
                if revocada:
                    self._revocadas.add(ws_id)
                elif clave:
                    self._claves[ws_id] = clave
        self._cargar_o_generar_rsa(log)

    # Lee el par RSA de Central de su fichero; si no existe (primer arranque) lo genera y lo guarda con permisos 600.
    def _cargar_o_generar_rsa(self, log):
        # El par RSA de Central vive en un fichero (en Railway: dentro del volumen, así sobrevive a los reinicios).
        # Si se perdiera, Central generaría otro y lo publicaría: las estaciones lo recogen del Registry.
        if os.path.exists(self.ruta_rsa):
            try:
                with open(self.ruta_rsa) as f:
                    self._rsa = rsa_cod.par_de_json(json.load(f))
                log(f"[SEGURIDAD] Claves RSA de Central cargadas de {self.ruta_rsa}")
                return
            # fichero ilegible: se aborta en lugar de generar otro par y dejar a las estaciones con una clave de Central que ya no vale
            except (OSError, ValueError, rsa_cod.ErrorRSA) as e:
                raise ErrorSeguridad(f"el fichero de claves RSA de Central ({self.ruta_rsa}) no es válido: {e}. "
                                     "Bórralo para que se genere uno nuevo")
        log("[SEGURIDAD] Generando las claves RSA de Central (solo ocurre la primera vez)...")
        self._rsa = rsa_cod.generar_par()
        carpeta = os.path.dirname(self.ruta_rsa)
        if carpeta:
            os.makedirs(carpeta, exist_ok=True)
        fd = os.open(self.ruta_rsa, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)   # solo el propietario puede leerlo
        with os.fdopen(fd, "w") as f:
            json.dump(rsa_cod.par_a_json(self._rsa), f)
        log(f"[SEGURIDAD] Claves RSA guardadas en {self.ruta_rsa}")

    ########## CLAVES SIMÉTRICAS POR ESTACIÓN ##########

    def obtener_o_crear(self, ws_id):
        # Devuelve la clave vigente de la estación. Si no tiene (primera vez o tras revocarla), crea una nueva.
        # Una reconexión normal NO cambia la clave: así no se pierden mensajes ya cifrados en Kafka.
        with self._lock:
            # solo se crea una clave nueva si la estación no tenía (primera vez o tras revocarla)
            clave = self._claves.get(ws_id)
            if clave is None:
                clave = Fernet.generate_key().decode()
                self._claves[ws_id] = clave
                self._revocadas.discard(ws_id)
                self.db("INSERT OR REPLACE INTO claves VALUES (?, ?, 0)", (ws_id, clave))
            return clave

    # Borra la clave simétrica de una estación y la marca como revocada: queda fuera de servicio hasta que se autentique de nuevo.
    def revocar(self, ws_id):
        # Borra la clave de la estación. Queda fuera de servicio hasta que su Monitor se vuelva a autenticar
        with self._lock:
            # se borra de memoria y de la BD (clave NULL, revocada = 1): así sigue revocada aunque Central se reinicie
            self._claves.pop(ws_id, None)
            self._revocadas.add(ws_id)
            self.db("INSERT OR REPLACE INTO claves VALUES (?, NULL, 1)", (ws_id,))

    # Indica si la clave de esa estación ha sido revocada y aún no se ha renovado.
    def esta_revocada(self, ws_id):
        with self._lock:
            return ws_id in self._revocadas

    # Lista las estaciones que tienen ahora una clave de cifrado vigente.
    def ids_con_clave(self):
        with self._lock:
            return list(self._claves.keys())

    ########## REGISTRY (HTTPS) ##########

    def _llamar_registry(self, metodo, ruta, cuerpo=None):
        # Devuelve (código HTTP, JSON). Lanza OSError si no hay forma de hablar con el Registry
        datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
        peticion = urllib.request.Request(self.registry_url + ruta, data=datos, method=metodo,
                                          headers={"Content-Type": "application/json",
                                                   "X-Central-Key": self.clave_central})
        try:
            contexto = ssl.create_default_context(cadata=os.environ.get("WM_CA_PEM") or None)  # valida el certificado del Registry (HTTPS); WM_CA_PEM = certificado propio
            with urllib.request.urlopen(peticion, timeout=TIMEOUT_REGISTRY, context=contexto) as r:
                return r.status, json.loads(r.read().decode() or "{}")
        # el Registry contestó con un error HTTP (404, 403...): se devuelve el código para que quien llama decida
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read().decode() or "{}")
            except ValueError:
                return e.code, {}
        except ValueError as e:
            raise OSError(f"respuesta del Registry no válida: {e}")

    # Envía la clave pública de Central al Registry (PUT) para que las estaciones la consulten; devuelve True si la aceptó.
    def publicar_clave_central(self):
        # Sube la clave PÚBLICA de Central al Registry para que las estaciones puedan comprobar sus firmas.
        # Devuelve True si el Registry la ha aceptado
        if not self.registry_url or not self.clave_central or self._rsa is None:
            return False
        try:
            codigo, _ = self._llamar_registry("PUT", "/central/clave_publica",
                                              {"clave_publica": rsa_cod.publica_a_json(rsa_cod.publica(self._rsa))})
        except OSError:
            return False
        return codigo == 200

    # Hilo que publica la clave pública de Central al arrancar y la reenvía cada minuto (reintenta cada 5 s si falla).
    def publicar_en_segundo_plano(self, log=print):
        # Hilo: publica la clave al arrancar (reintentando hasta conseguirlo) y la reenvía cada minuto. Así, si el
        # Registry arranca después que Central o pierde sus datos, vuelve a tener la clave sin tocar nada.
        publicada = False
        while True:
            ok = self.publicar_clave_central()
            if ok and not publicada:
                log("[SEGURIDAD] Clave pública de Central publicada en el Registry")
            elif not ok and publicada:
                log("[SEGURIDAD] AVISO: no se puede publicar la clave de Central en el Registry (se reintenta)")
            publicada = ok
            time.sleep(PERIODO_PUBLICACION if ok else REINTENTO_PUBLICACION)

    ########## AUTENTICACIÓN DE UNA ESTACIÓN ##########

    def nuevo_nonce(self):
        return secrets.token_hex(16)                # número aleatorio de un solo uso

    # Comprueba que el nonce recibido tiene el formato esperado (hexadecimal de 16 a 64 caracteres).
    def nonce_valido(self, nonce):
        return bool(NONCE_VALIDO.match(nonce))

    # Firma el reto de Central con su clave privada: así la estación comprueba que habla con la Central auténtica.
    def firmar_reto(self, ws_id, nonce_m, nonce_c):
        # Firma de Central en el CHALLENGE: demuestra a la estación que somos la Central auténtica
        return rsa_cod.firmar(self._rsa, _texto_central(ws_id, nonce_m, nonce_c)).hex()

    # Comprueba el token (con el Registry) y la firma de la estación: así se autentica una estación.
    def verificar_estacion(self, ws_id, nonce_m, nonce_c, firma_hex, token_cifrado_hex):
        # Devuelve (estado, clave_pública):
        #   ("OK", pub)                la firma es correcta y el token es el de esa estación y está vigente
        #   ("NO_REGISTRADA", None)    el Registry no conoce esa estación
        #   ("TOKEN_CADUCADO", None)   el token ya caducó (la estación debe renovarlo en el Registry)
        #   ("TOKEN_INCORRECTO", None) el token no es el de esa estación (o no lo ha mandado)
        #   ("FIRMA", None)            la firma no corresponde a la clave pública registrada
        #   ("REGISTRY", None)         el Registry no responde o hay un problema de configuración
        if not self.registry_url or not self.clave_central:
            return "REGISTRY", None
        # 1) El token llega cifrado con NUESTRA clave pública: solo nuestra clave privada lo abre.
        #    Si no se puede abrir se sigue con token vacío: el Registry dirá si la estación ni siquiera está registrada.
        token = ""
        try:
            token = rsa_cod.descifrar(self._rsa, bytes.fromhex(token_cifrado_hex)).decode()
        except (ValueError, rsa_cod.ErrorRSA, UnicodeDecodeError):
            pass
        # 2) El Registry comprueba que la estación existe y que el token es suyo y no ha caducado, y nos da su clave pública
        try:
            codigo, respuesta = self._llamar_registry("POST", f"/stations/{ws_id}/verificar", {"token": token})
        except OSError:
            return "REGISTRY", None
        # el Registry no conoce ese ID: la estación nunca se dio de alta
        if codigo == 404:
            return "NO_REGISTRADA", None
        if codigo == 401:
            return ("TOKEN_CADUCADO" if respuesta.get("motivo") == "TOKEN_CADUCADO" else "TOKEN_INCORRECTO"), None
        if codigo != 200:
            return "REGISTRY", None
        # 3) La firma debe ser de ESTA conversación (ID, los dos nonces y el token cifrado): una firma grabada antes no sirve
        try:
            pub = rsa_cod.publica_de_json(respuesta["clave_publica"])
            firma = bytes.fromhex(firma_hex)
        except (KeyError, ValueError, rsa_cod.ErrorRSA):
            return "FIRMA", None
        if not rsa_cod.verificar(pub, _texto_estacion(ws_id, nonce_m, nonce_c, token_cifrado_hex), firma):
            return "FIRMA", None
        return "OK", pub

    # Cifra la clave simétrica con la clave pública de la estación y la firma, para entregársela al Monitor de forma segura.
    def clave_para_monitor(self, pub_estacion, ws_id, nonce_m, nonce_c, clave_ws):
        # La clave simétrica de la estación se cifra con la clave PÚBLICA RSA de esa estación (solo su clave
        # privada puede abrirla) y se firma para que nadie pueda cambiarla por el camino. Devuelve (cifrada, firma) en hex
        # solo la clave privada de esa estación puede abrir esta clave Fernet (cifrado RSA-OAEP)
        cifrada = rsa_cod.cifrar(pub_estacion, clave_ws.encode()).hex()
        firma = rsa_cod.firmar(self._rsa, _texto_clave(ws_id, nonce_m, nonce_c, cifrada)).hex()
        return cifrada, firma

    ########## CIFRADO DE LOS MENSAJES DE KAFKA ##########

    def empaquetar(self, ws_id, texto):
        # Orden de Central -> Engine: "<ID>#<cifrado>"
        with self._lock:
            clave = self._claves.get(ws_id)
        if clave is None:
            raise ErrorSeguridad(f"la estación {ws_id} no tiene clave de cifrado")
        return f"{ws_id}{SEP}{Fernet(clave.encode()).encrypt(texto.encode()).decode()}"

    # Abre un mensaje cifrado de un Engine: descifra con su clave y comprueba que el ID de dentro es el del remitente.
    def desempaquetar_evento(self, mensaje):
        # Evento de un Engine -> Central. Devuelve el texto en claro (p. ej. "DATA#WS-01#FO-01#12.0#0.20")
        # el mensaje llega como "<ID>#<texto cifrado>": se separa el ID del contenido
        ws_id, _, token = mensaje.partition(SEP)
        if not ws_id or not token:
            raise ErrorSeguridad("mensaje sin cifrar o mal formado")
        with self._lock:
            clave = self._claves.get(ws_id)
        if clave is None:
            raise ErrorSeguridad(f"mensaje de {ws_id}, que no tiene clave vigente")
        try:
            texto = Fernet(clave.encode()).decrypt(token.encode()).decode()
        except (InvalidToken, ValueError):
            raise MensajeIlegible(f"mensaje de {ws_id} que no se puede descifrar (clave distinta o alterado)")
        # Todos los eventos llevan el ID de la estación en el segundo campo: debe coincidir con el
        # del sobre. Así una estación no puede hacerse pasar por otra aunque tenga su propia clave.
        campos = texto.split(SEP)
        if len(campos) < 2 or campos[1] != ws_id:
            raise MensajeIlegible(f"el ID dentro del mensaje no coincide con el remitente {ws_id}")
        return texto

    ########## CIFRADO DEL SOCKET MONITOR <-> CENTRAL (tras la autenticación) ##########

    # Cifra con la clave de la sesión un mensaje para el Monitor (STATUS, OK, KO...). Es la misma clave de Kafka.
    @staticmethod
    def cifrar_sesion(clave, texto):
        return Fernet(clave.encode()).encrypt(texto.encode()).decode()

    # Descifra un mensaje del Monitor; si no se puede (clave distinta o mensaje alterado) lanza MensajeIlegible.
    @staticmethod
    def descifrar_sesion(clave, token):
        try:
            return Fernet(clave.encode()).decrypt(token.encode()).decode()
        except (InvalidToken, ValueError):
            raise MensajeIlegible("mensaje del Monitor que no se puede descifrar (clave distinta o alterado)")
