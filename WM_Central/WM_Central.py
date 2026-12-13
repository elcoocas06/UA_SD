import socket                       # sockets TCP: servidor al que se conectan los Monitor
import threading                    # un hilo por cada Monitor y cerrojos para el estado compartido
import sys                          # leer los argumentos de la línea de comandos
import time                         # pausas, marcas de hora y tiempos de espera
import sqlite3                  # base de datos SQLite
import os                       # variables de entorno (Railway)
import uuid                     # identificador único de consumidor Kafka
import json                     # mensajes con API_Central en JSON
import html                     # para escapar texto en la página web
from collections import deque   # lista con tamaño máximo (para los mensajes del panel)
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer   # servidor web del panel
from urllib.parse import parse_qs                                      # leer formularios web
 
from kafka import KafkaProducer, KafkaConsumer   # enviar órdenes a los Engine y leer sus eventos y las peticiones de los operarios
from kafka.admin import KafkaAdminClient, NewTopic, NewPartitions   # crear los topics de Kafka si no existen
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError, InvalidPartitionsError   # errores que se esperan: broker aún no disponible o topic ya creado

# RELEASE 2: seguridad (claves por estación, verificación con el Registry y cifrado de Kafka)
from seguridad import GestorClaves, ErrorSeguridad, MensajeIlegible   # claves por estación, autenticación RSA y cifrado; MensajeIlegible = mensaje que no se puede descifrar

# Auditoría: la implementa auditoria.py (otro módulo). Si todavía no existe, no se hace nada.
# Firma acordada: auditar(accion, quien, origen, descripcion)
try:
    from auditoria import auditar, FICHERO as FICHERO_AUDITORIA
except ImportError:
    FICHERO_AUDITORIA = None
    def auditar(accion, quien, origen, descripcion=""):
        pass
 
########## CONSTANTES ##########
 
HEADER = 64
FORMAT = 'utf-8'
FIN = "FIN"
SEP = "#"
TIMEOUT_MONITOR = 5             # si un Monitor no envía nada en 5 s => lo damos por desconectado
TIMEOUT_AUTORIZACION = 10        # segundos que esperamos a que la WS empiece a regar tras un START
TIMEOUT_SIN_DATOS = 10          # segundos sin DATA de una WS que riega => damos el riego por interrumpido
ANTIGUEDAD_MAXIMA = 10          # Una petición más antigua (enviada con CENTRAL caída) no se atiende
 
# Topics de Kafka
TOPIC_ORDERS = "wm_ws_orders"       # CENTRAL -> Engines (texto)
TOPIC_EVENTS = "wm_ws_events"       # Engines -> CENTRAL (texto)
TOPIC_REQUESTS = "wm_fo_requests"       # FO -> CENTRAL (texto)   
TOPIC_OPERATORS = "wm_fo_notifications" # CENTRAL -> FO (texto)  
TOPIC_ESTADO = "wm_central_state"   # central -> api central (estado cada segundo) 
TOPIC_CLIMA = "wm_weather"  # api central -> central (alertas de wm_w)
TOPICS = [TOPIC_ORDERS, TOPIC_EVENTS, TOPIC_REQUESTS, TOPIC_OPERATORS, TOPIC_ESTADO, TOPIC_CLIMA]
PARTICIONES = {TOPIC_ORDERS: 3, TOPIC_EVENTS: 3, TOPIC_REQUESTS: 3, TOPIC_OPERATORS: 3, TOPIC_ESTADO: 1, TOPIC_CLIMA: 1}
 
# Estados que se muestran en el panel
DISPONIBLE = "DISPONIBLE"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_SERVICIO = "FUERA DE SERVICIO"
DESCONECTADA = "DESCONECTADA"
 
DURACION_POR_DEFECTO = 20
DB_FILE = os.environ.get("WM_DB", "wm_central.db")     # en Railway: ruta dentro de un volumen

# RELEASE 2: dónde está el Registry y la clave compartida con él (variables de entorno)
REGISTRY_URL = os.environ.get("REGISTRY_URL", "")                # p. ej. https://wm-registry.up.railway.app
REGISTRY_CENTRAL_KEY = os.environ.get("REGISTRY_CENTRAL_KEY", "")
# Fichero con el par de claves RSA de Central. Por defecto junto a la base de datos (en Railway: dentro del volumen)
RSA_FILE = os.environ.get("WM_CENTRAL_RSA") or os.path.join(os.path.dirname(DB_FILE), "central_rsa.json")
OPERARIOS_INICIALES = [("FO-01", "Operario 1"), ("FO-02", "Operario 2"), ("FO-03", "Operario 3"),
                       ("FO-04", "Operario 4"), ("FO-05", "Operario 5")]

# Se pueden dar de alta más desde el panel web ("Dar de alta una estación").
ESTACIONES_INICIALES = [("WS-01", "River Park"), ("WS-02", "Central Park"),
                        ("WS-03", "Riverside Gardens"), ("WS-04", "North Roundabout")]
OPERADORES_ESPECIALES = ("MANUAL", "CENTRAL")           # riego desde la propia WS o desde el panel
 
# Motivos con los que el Engine cierra un riego (mensaje END)
MOTIVOS_END = {"TIEMPO": "tiempo límite alcanzado",
               "STOP": "parada ordenada por CENTRAL",
               "MANUAL": "finalizado desde la propia estación",
               "BLOQUEADA": "bloqueo ordenado por CENTRAL",
               "FUGA": "fuga detectada",
               "MONITOR_CAIDO": "el Monitor de la estación se ha caído",
               "RECUPERADO": "riego recuperado tras reiniciarse la estación",
               "SIN_DATOS": "la estación dejó de enviar datos",
               "AVERIA": "avería detectada por el Monitor (fuga o Engine caído)",   # CAMBIO
               "CLAVE_REVOCADA": "clave de cifrado de la estación revocada por CENTRAL"}
 
# Motivos con los que el Engine rechaza un START (mensaje REJECT)
MOTIVOS_REJECT = {"AVERIA": "la estación tiene una avería",
                  "BLOQUEADA": "la estación está bloqueada",
                  "SIN_MONITOR": "la estación no tiene Monitor",
                  "OCUPADA": "la estación ya está regando",
                  "RIEGO_PENDIENTE": "la estación aún no ha entregado el resumen del riego anterior"}
 
 
########## VARIABLES COMPARTIDAS ##########
 
estaciones = {}                 # id de WS -> diccionario con su información (ver nueva_estacion)
lock_est = threading.Lock()     # Protege el acceso al estado de las estaciones
lock_db = threading.Lock()      # Protege el acceso a SQLite
mensajes = deque(maxlen=60)     # últimos mensajes (se muestran en el panel)
producer = None
listo_peticiones = threading.Event()    # un consumidor para peticiones de los FO...
listo_eventos = threading.Event()       # un consumidor para los eventos de los Engines
 
 
########## LOG ##########
 
def log(texto):
    linea = f"{time.strftime('%H:%M:%S')} {texto}"
    print(linea, flush=True)
    mensajes.append(linea)
 
########## FUNCIONES DE MENSAJERIA ##########
 
def send(sock, msg):
    message = msg.encode(FORMAT)
    msg_length = len(message)
    send_length = str(msg_length).encode(FORMAT)
    send_length += b' ' * (HEADER - len(send_length))
    sock.sendall(send_length)
    sock.sendall(message)
 
 
def recibir_exacto(sock, n):
    datos = b''
    while len(datos) < n:
        trozo = sock.recv(n - len(datos))
        if not trozo:
            raise ConnectionError("conexión cerrada por el otro extremo")
        datos += trozo
    return datos
 
 
def recibir(sock):
    msg_length = int(recibir_exacto(sock, HEADER).decode(FORMAT))
    return recibir_exacto(sock, msg_length).decode(FORMAT)
 
 
 
########## BASE DE DATOS (SQLite) ##########
 
# Ejecuta operaciones SQL
def db_ejecutar(sql, params=(), leer=False):
    # Abre la BD, ejecuta una sentencia SQL y la cierra. El cerrojo evita accesos simultáneos.
    with lock_db:
        con = sqlite3.connect(DB_FILE)
        try:
            cursor = con.execute(sql, params)
            filas = cursor.fetchall() if leer else None
            con.commit()
            return filas
        finally:
            con.close()
 
 
# [R2 · CLAVES] gestor de claves: RSA de Central, clave simétrica de cada estación, verificación y cifrado (seguridad.py)
claves = GestorClaves(db_ejecutar, REGISTRY_URL, REGISTRY_CENTRAL_KEY, RSA_FILE)


# Crea las tablas e inicializa los operarios
def iniciar_db():
    db_ejecutar("CREATE TABLE IF NOT EXISTS operarios (id TEXT PRIMARY KEY, nombre TEXT)")
    db_ejecutar("CREATE TABLE IF NOT EXISTS estaciones "
                "(id TEXT PRIMARY KEY, ubicacion TEXT, estado TEXT)")
    db_ejecutar("CREATE TABLE IF NOT EXISTS riegos "
                "(id INTEGER PRIMARY KEY AUTOINCREMENT, ws TEXT, operario TEXT, "
                "fecha TEXT, duracion REAL, volumen REAL, motivo TEXT)")
    for id_op, nombre in OPERARIOS_INICIALES:
        db_ejecutar("INSERT OR IGNORE INTO operarios VALUES (?, ?)", (id_op, nombre))
    for ws_id, ubicacion in ESTACIONES_INICIALES:                  
        db_ejecutar("INSERT OR IGNORE INTO estaciones VALUES (?, ?, 'ACTIVA')", (ws_id, ubicacion))
    claves.iniciar(log)         # RELEASE 2: tabla de claves, carga de las ya guardadas y claves RSA de Central


# Comprobar si un operario está registrado
def operario_existe(id_op):
    return len(db_ejecutar("SELECT id FROM operarios WHERE id = ?", (id_op,), leer=True)) > 0
 
 
########## ESTACIONES (estado en memoria) ##########
 
def nueva_estacion(ws_id, ubicacion):
    return {"id": ws_id, "ubicacion": ubicacion,
            "conectado": False,      # ¿hay un Monitor conectado por socket?
            "conn": None,            # socket de ese Monitor
            "monitor": "WAIT",       # último estado del Monitor: WAIT (sin Engine) / OK / KO (avería)
            "bloqueada": False,      # CENTRAL la ha puesto fuera de servicio
            "revocada": False,       # RELEASE 2: su clave de cifrado ha sido revocada (fuera de servicio hasta reautenticar)
            "incidencia": None,      # RELEASE 2: None, o "kafka"/"monitor" si sus mensajes por ese canal no se pueden descifrar
                                     #            (clave distinta en un extremo). Se quita sola cuando vuelven a entenderse
            "caudal": 0.0, "volumen": 0.0, "operario": "-",
            "riego_op": None,        # operario del riego en curso (None = no hay riego)
            "riego_inicio": None,
            "ultimo_data": None,     # hora del último DATA recibido
            "pendiente": None,       # START enviado y sin confirmar: (operario, hora)
            "alerta_clima": None,    # motivo de alerta de wm_w
            "error_clima": None}     # RELEASE 2: None, o el texto del error si WM_W no puede consultar OpenWeather
 
 
# Al arrancar, carga de la BD las estaciones dadas de alta (con su bloqueo y revocación) y las marca DESCONECTADAS.
def cargar_estaciones():
    # Al arrancar: cargamos de la BD las estaciones ya dadas de alta. Todas DESCONECTADAS
    # hasta que su Monitor conecte (no conocemos su estado real).
    for ws_id, ubicacion, estado in db_ejecutar("SELECT id, ubicacion, estado FROM estaciones", leer=True):
        estaciones[ws_id] = nueva_estacion(ws_id, ubicacion)
        estaciones[ws_id]["bloqueada"] = (estado == "BLOQUEADA")    # el bloqueo sobrevive a un reinicio
        estaciones[ws_id]["revocada"] = claves.esta_revocada(ws_id)  # la revocación también
        log(f"[BD] Estación {ws_id} ({ubicacion}) cargada: DESCONECTADA hasta que conecte"
            f"{' (bloqueada)' if estado == 'BLOQUEADA' else ''}")
 
 
# Calcula el estado que muestra el panel (FUERA DE SERVICIO si la clave está revocada, DESCONECTADA, FUGA, REGANDO...).
def estado_visible(ws):
    # Calcula el estado que se muestra en el panel. Llamar SIEMPRE con lock_est cogido.
    if ws["revocada"]:
        return FUERA_SERVICIO          # RELEASE 2: sin clave de cifrado, fuera de servicio hasta reautenticar
    if not ws["conectado"] or ws["monitor"] == "WAIT":
        return DESCONECTADA            # sin Monitor, o el Engine todavía no ha conectado
    if ws["monitor"] == "KO":
        return FUGA
    if ws["bloqueada"]:
        return FUERA_SERVICIO
    if ws["riego_op"] is not None:
        return REGANDO
    if ws["alerta_clima"] is not None:
        return FUERA_SERVICIO
    return DISPONIBLE
 
 
########## KAFKA ##########
 
def conectar_kafka():
    global producer
    while producer is None:
        try:
            producer = KafkaProducer(bootstrap_servers=KAFKA_ADDR)
            log(f"[KAFKA] Conectado al broker {KAFKA_ADDR}")
        except NoBrokersAvailable:
            log(f"[KAFKA] Broker {KAFKA_ADDR} no disponible. Reintento en 3s")
            time.sleep(3)
 
def crear_topics():
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_ADDR)
        for topic in TOPICS:
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=PARTICIONES[topic], replication_factor=1)])
            except TopicAlreadyExistsError:
                try:
                    admin.create_partitions({topic: NewPartitions(total_count=PARTICIONES[topic])})
                    log(f"[KAFKA] {topic} ampliado a {PARTICIONES[topic]} particiones")
                except InvalidPartitionsError:
                    pass
        admin.close()
    except Exception as e:
        log(f"[KAFKA] No se han podido crear los topics ({e})")
 
def publicar(topic, texto, clave=None):
    # envío con errores controlados. Si Kafka falla, se registra y CENTRAL sigue funcionando.
    try:
        futuro = producer.send(topic, texto.encode(FORMAT), key=clave.encode(FORMAT) if clave else None)
        futuro.get(timeout=5)
        return True
    except Exception as e:
        log(f"[KAFKA] No se ha podido enviar '{texto}' ({e})")
        return False
 
# [R2 · CIFRADO DE KAFKA] cada orden se cifra con la clave Fernet de la estación destino (ALL = una por estación)
def enviar_orden(texto):
    # Orden de texto para los Engines. RELEASE 2: va CIFRADA con la clave de la estación destino
    # (formato "<ID>#<cifrado>"). Una orden para ALL se envía una vez por estación, cada una con su clave.
    campos = texto.split(SEP)
    destino = campos[1] if len(campos) > 1 else ""
    objetivos = claves.ids_con_clave() if destino == "ALL" else [destino]
    enviado = False
    for ws_id in objetivos:
        try:
            mensaje = claves.empaquetar(ws_id, texto)
        except ErrorSeguridad as e:
            log(f"[SEGURIDAD] Orden '{campos[0]}' no enviada a {ws_id}: {e}")
            continue
        if publicar(TOPIC_ORDERS, mensaje, ws_id):
            enviado = True
    return enviado
 
 
def avisar(operador, mensaje, texto_log=None):
    # mensaje de TEXTO para un operario, con el formato que entiende WM_FO:
    #   TIPO#FO_ID#WS_ID#campos...  (INFO, AUTH, DENIED, STATUS, END, STATIONS)
    # Si se indica texto_log, se muestra también en la pantalla de CENTRAL.
    if texto_log:
        log(f"[CENTRAL -> {operador}] {texto_log}")
    publicar(TOPIC_OPERATORS, mensaje, operador)
 
 
def info(operador, ws_id, texto):
    # paso intermedio de una petición -> INFO#FO_ID#WS_ID#texto
    avisar(operador, f"INFO{SEP}{operador}{SEP}{ws_id}{SEP}{texto}", f"{ws_id}: {texto}")
 
 
def enviar_lista(operador):
    # respuesta a LIST -> STATIONS#FO_ID#WS-01;ubicacion;ESTADO|WS-02;...
    with lock_est:
        filas = [(ws["id"], ws["ubicacion"], estado_visible(ws))
                 for ws in sorted(estaciones.values(), key=lambda w: w["id"])]
    # ';' y '|' separan los datos de la lista: se quitan de la ubicación por si acaso
    lista = "|".join(f"{i};{u.replace(';', ',').replace('|', '/')};{e}" for i, u, e in filas)
    avisar(operador, f"STATIONS{SEP}{operador}{SEP}{lista}", f"Lista de {len(filas)} estaciones enviada")
 
########## LOGICA: PETICIONES DE RIEGO ##########
 
def denegar(operador, ws_id, motivo, origen="kafka"):
    # DENIED#FO_ID#WS_ID#motivo
    avisar(operador, f"DENIED{SEP}{operador}{SEP}{ws_id}{SEP}{motivo}", f"Riego DENEGADO en {ws_id}: {motivo}")
    auditar("RIEGO_DENEGADO", operador, origen, f"{ws_id}: {motivo}")

    if operador == "MANUAL":
        # la petición se hizo desde el menú de la propia WS. Nadie escucha al
        # "operario" MANUAL, así que la respuesta se envía a la estación como orden DENIED.
        enviar_orden(f"DENIED{SEP}{ws_id}{SEP}{motivo}")
 
 
def tratar_peticion(operador, ws_id, duracion, origen="kafka"):
    # Pasos de la mecánica de la solución: validar -> pedir autorización a la WS -> riego
    # origen: IP desde la que el operario (WM_FO) envía la petición; "kafka" si no la ha indicado
    info(operador, ws_id, f"Petición recibida: riego durante {duracion} s")      
    auditar("PETICION_RIEGO", operador, origen, f"riego en {ws_id} durante {duracion} s")

    # 1) ¿Operario válido?
    if operador not in OPERADORES_ESPECIALES and not operario_existe(operador):
        denegar(operador, ws_id, "operario no registrado en CENTRAL", origen)
        return
    if duracion <= 0:
        denegar(operador, ws_id, "duración no válida", origen)
        return
 
    # 2) ¿Existe la WS y está disponible?
    motivo = None                       # si queda None, la petición es válida
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            motivo = "la estación no existe"
        else:
            estado = estado_visible(ws)
            if estado != DISPONIBLE:
                motivo = f"la estación no está disponible (estado: {estado})"
            elif ws["incidencia"]:
                motivo = "los mensajes con la estación no se pueden descifrar (clave de cifrado distinta)"
            elif ws["pendiente"] is not None or ws["riego_op"] is not None:
                motivo = "la estación está atendiendo otra petición"
            else:
                ws["pendiente"] = (operador, time.time())      # reservamos la WS
    if motivo is not None:
        denegar(operador, ws_id, motivo, origen)
        return
 
    # 3) Pedimos autorización a la WS: le enviamos START. Si no puede, contestará REJECT;
    #    si puede, empezará a enviar DATA cada segundo.
    info(operador, ws_id, "Estación disponible. Solicitando autorización a la estación...")   # CAMBIO
    orden = f"START{SEP}{ws_id}{SEP}{operador}{SEP}{duracion}"
    if not enviar_orden(orden):
        with lock_est:
            ws = estaciones.get(ws_id)
            if ws is not None and ws["pendiente"] is not None:
                if ws["pendiente"][0] == operador:
                    ws["pendiente"] = None
        denegar(operador, ws_id, "no se pudo enviar la orden a la estacion")
 
 
def cerrar_riego(ws_id, motivo, volumen=None, duracion=None, operador=None):
    # Da por terminado un riego: lo guarda en la BD y avisa al operario con el resumen.
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            return
        if operador is None:
            operador = ws["riego_op"]
            if operador is None:
                return                  # no había riego que cerrar
        if volumen is None:
            volumen = ws["volumen"]
        if duracion is None:
            duracion = time.time() - ws["riego_inicio"] if ws["riego_inicio"] else 0
        ws["riego_op"] = None
        ws["riego_inicio"] = None
        ws["operario"] = "-"
        ws["caudal"] = 0.0
        ws["volumen"] = 0.0
    db_ejecutar("INSERT INTO riegos (ws, operario, fecha, duracion, volumen, motivo) VALUES (?,?,?,?,?,?)",
                (ws_id, operador, time.strftime("%Y-%m-%d %H:%M:%S"), duracion, volumen, motivo))
    enviar_resumen(operador, ws_id, volumen, duracion, motivo)
    auditar("RIEGO_FINALIZADO", ws_id, "kafka", f"{operador}: {volumen:.2f} L en {duracion:.0f} s ({MOTIVOS_END.get(motivo, motivo)})")

    with lock_est:
        alerta = estaciones[ws_id]["alerta_clima"]
    if alerta is not None:
        enviar_orden(f"BLOCK{SEP}{ws_id}")  #el riego ha terminado: ahora fuera de servicio
 
 
def enviar_resumen(operador, ws_id, volumen, duracion, motivo):
    # END#FO_ID#WS_ID#litros#segundos#motivo
    texto_motivo = MOTIVOS_END.get(motivo, motivo)
    avisar(operador, f"END{SEP}{operador}{SEP}{ws_id}{SEP}{volumen:.2f}{SEP}{duracion:.0f}{SEP}{texto_motivo}",
           f"RESUMEN del riego en {ws_id}: volumen {volumen:.2f} L, duración {duracion:.0f} s, motivo: {texto_motivo}")
 
 
########## LOGICA: EVENTOS QUE LLEGAN DE LOS ENGINES ##########
 
def tratar_data(p, reciente=True):
    # DATA#id#operario#caudal#litros

    if len(p) < 5:
        return

    ws_id, operador = p[1], p[2]
    caudal, litros = float(p[3]), float(p[4])

    with lock_est:
        ws = estaciones.get(ws_id)

        if ws is None:
            return

        # Comprobar que el DATA pertenece al riego pendiente o al ya autorizado
        recuperado = False
        if ws["riego_op"] is None and ws["pendiente"] is None:
            # RECUPERACIÓN: la estación está regando pero Central no lo sabía (Central se reinició durante el riego). Se adopta el riego para no perder la transacción.
            ws["riego_op"] = operador
            ws["riego_inicio"] = time.time()
            recuperado = True
            es_el_primero = False
        elif ws["riego_op"] is None:
            if ws["pendiente"][0] != operador:
                log(f"[AVISO] DATA ignorado de {ws_id}: operario incorrecto")
                return

            # Primer DATA: la estación ha aceptado el START
            ws["riego_op"] = operador
            ws["riego_inicio"] = time.time()
            ws["pendiente"] = None

            es_el_primero = True

        else:
            if ws["riego_op"] != operador:
                log(f"[AVISO] DATA ignorado de {ws_id}: operario no coincide con el riego")
                return

            es_el_primero = False

            if litros < ws["volumen"]:
                return

        ws["caudal"] = caudal
        ws["volumen"] = litros
        ws["operario"] = operador
        ws["ultimo_data"] = time.time()

    if recuperado:
        log(f"[RECUPERACIÓN] {ws_id} estaba regando para {operador}: riego en curso recuperado")
        auditar("RIEGO_RECUPERADO", ws_id, "kafka", f"riego en curso de {operador} recuperado")

    if not reciente:
        return

    if es_el_primero:
        avisar(
            operador,
            f"AUTH{SEP}{operador}{SEP}{ws_id}",
            f"{ws_id} ha AUTORIZADO el riego. Electroválvula abierta"
        )

    print(
        f"{time.strftime('%H:%M:%S')} [RIEGO] {ws_id} | "
        f"{caudal} L/min {litros:.2f} L acumulados | operario {operador}",
        flush=True
    )

    avisar(
        operador,
        f"STATUS{SEP}{operador}{SEP}{ws_id}{SEP}{caudal}{SEP}{litros:.2f}"
    )
 
# Procesa el END de una estación: cierra el riego y envía el resumen al operario (también corrige riegos cortados por avería o clave revocada).
def tratar_end(p):
    # END#id#operario#litros#segundos#motivo

    if len(p) < 6:
        return

    ws_id, operador = p[1], p[2]
    litros, segundos = float(p[3]), float(p[4])
    motivo = p[5]

    with lock_est:
        ws = estaciones.get(ws_id)

        if ws is None:
            return

        abierto = ws["riego_op"] == operador

    if not abierto:
        filas = db_ejecutar(
            "SELECT id, operario, motivo FROM riegos "
            "WHERE ws = ? ORDER BY id DESC LIMIT 1",
            (ws_id,),
            leer=True
        )

        # el riego ya se cerró por avería o clave revocada: este END trae el volumen real, así que se actualiza y se avisa al operario
        if filas and filas[0][1] == operador and filas[0][2] in ("AVERIA", "SIN_DATOS", "CLAVE_REVOCADA"):
            db_ejecutar(
                "UPDATE riegos SET duracion = ?, volumen = ?, motivo = ? WHERE id = ?",
                (segundos, litros, motivo, filas[0][0])
            )

            enviar_resumen(operador, ws_id, litros, segundos, motivo)
            return

        # ¿Es un END repetido de un riego que ya está guardado? (Kafka puede volver a entregarlo)
        if db_ejecutar("SELECT 1 FROM riegos WHERE ws = ? AND operario = ? AND volumen = ? AND duracion = ?", (ws_id, operador, litros, segundos), leer=True):
            return

        # RECUPERACIÓN: Central no conocía este riego (se reinició mientras la estación regaba).
        # Se guarda igualmente para no perder la transacción y se avisa al operario.
        db_ejecutar("INSERT INTO riegos (ws, operario, fecha, duracion, volumen, motivo) VALUES (?,?,?,?,?,?)", (ws_id, operador, time.strftime("%Y-%m-%d %H:%M:%S"), segundos, litros, motivo))
        log(f"[RECUPERACIÓN] Riego de {operador} en {ws_id} recuperado y guardado ({litros:.2f} L, {segundos:.0f} s)")
        auditar("RIEGO_RECUPERADO", ws_id, "kafka", f"riego de {operador}: {litros:.2f} L en {segundos:.0f} s")
        enviar_resumen(operador, ws_id, litros, segundos, motivo)
        return

    cerrar_riego(
        ws_id,
        motivo,
        volumen=litros,
        duracion=segundos,
        operador=operador
    )
 
def tratar_reject(p):
    # REJECT#id#operario#motivo

    if len(p) < 4:
        return

    ws_id, operador, motivo = p[1], p[2], p[3]

    if motivo == "None":
        return

    with lock_est:
        ws = estaciones.get(ws_id)

        if ws is None:
            return

        if ws["pendiente"] is None:
            return

        if ws["pendiente"][0] != operador:
            log(f"[AVISO] REJECT ignorado: operario incorrecto en {ws_id}")
            return

        ws["pendiente"] = None

    denegar(
        operador,
        ws_id,
        f"la estación rechaza el riego ({MOTIVOS_REJECT.get(motivo, motivo)})"
    )
 
# [R2 · INCIDENCIA] la estación manda mensajes que Central no puede descifrar (clave distinta en un extremo)
def marcar_ilegible(ws_id, motivo, origen, reciente=True):
    # Se marca la incidencia de esa estación y se avisa UNA vez (no en cada mensaje). Los mensajes antiguos que se leen
    # al reiniciar Central no cuentan: solo los recientes.
    if not reciente:
        return
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            ws = None
        else:
            era = ws["incidencia"]
            ws["incidencia"] = origen
    if ws is None:                              # ID que no es de ninguna estación: se descarta y se deja constancia
        log(f"[SEGURIDAD] Mensaje descartado de '{ws_id[:32]}' (estación desconocida): {motivo}")
        auditar("EVENTO_DESCARTADO", ws_id[:32], origen, motivo)
    elif not era:
        log(f"[ERROR] Imposible conectar con {ws_id}. Mensajes no comprensibles ({motivo})")
        auditar("MENSAJES_NO_COMPRENSIBLES", ws_id, origen, motivo)


# [R2 · INCIDENCIA] llega un mensaje legible: si había incidencia por ese canal, se da por resuelta
def marcar_legible(ws_id, origen):
    with lock_est:
        ws = estaciones.get(ws_id)
        resuelta = ws is not None and ws["incidencia"] == origen
        if resuelta:
            ws["incidencia"] = None
    if resuelta:
        log(f"[SEGURIDAD] Comunicación con {ws_id} restablecida: los mensajes vuelven a ser comprensibles")
        auditar("COMUNICACION_RESTABLECIDA", ws_id, origen, "los mensajes vuelven a descifrarse")


# [R2 · CIFRADO DE KAFKA] descifra el evento de un Engine; si no se puede (sin clave, alterado) se descarta y se audita
def tratar_evento_cifrado(texto, reciente=True):
    # RELEASE 2: los eventos de los Engines llegan cifrados ("<ID>#<cifrado>"). Se descifran con la
    # clave de esa estación y, si todo es correcto, se tratan igual que antes. Si no, se descartan.
    ws_id = texto.split(SEP)[0][:32]
    try:
        plano = claves.desempaquetar_evento(texto)
    except MensajeIlegible as e:                # clave distinta o mensaje alterado: incidencia de la estación
        marcar_ilegible(ws_id, str(e), "kafka", reciente)
        return
    except ErrorSeguridad as e:
        log(f"[SEGURIDAD] Evento descartado: {e}")
        auditar("EVENTO_DESCARTADO", ws_id, "kafka", str(e))
        return
    marcar_legible(ws_id, "kafka")
    tratar_evento(plano, reciente)

def tratar_error_clima(datos, reciente=True):
    # {"tipo": "ERROR_CLIMA", "ws_id": ..., "ciudad": ..., "error": ...}  -> WM_W no puede consultar OpenWeather
    # {"tipo": "CLIMA_OK", "ws_id": ...}                                    -> OpenWeather vuelve a responder
    # No bloquea ni activa ninguna estación: solo se muestra y se audita.
    ws_id = datos["ws_id"]
    hay_error = datos["tipo"] == "ERROR_CLIMA"
    error = datos.get("error", "sin detalle") if hay_error else None
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            return
        if ws["error_clima"] == error:
            return                      # no ha cambiado nada: no se repite el aviso
        ws["error_clima"] = error
    if not reciente:
        return                          # mensaje antiguo (se relee al arrancar): solo se recupera el estado, sin avisar de nuevo
    if hay_error:
        log(f"[CLIMA] Imposible acceder al clima de {ws_id} ({datos.get('ciudad')}): {error}")
        auditar("ERROR_CLIMA", "WM_W", datos.get("ip", "-"), f"{ws_id}: {error}")
    else:
        log(f"[CLIMA] Acceso al clima restablecido en {ws_id}")
        auditar("CLIMA_RESTABLECIDO", "WM_W", datos.get("ip", "-"), f"{ws_id}: OpenWeather vuelve a responder")

def tratar_clima(texto, reciente=True):
    # Mensajes de API_Central:  {"tipo": "ALERTA", "ws_id": "WS-01", "motivo": "helada", ...}
    #                           {"tipo": "FIN", "ws_id": "WS-01"}
    #                           {"tipo": "ERROR_CLIMA" | "CLIMA_OK", "ws_id": "WS-01", ...}   (RELEASE 2)
    datos = json.loads(texto)
    ws_id = datos["ws_id"]
    if datos.get("tipo") in ("ERROR_CLIMA", "CLIMA_OK"):
        tratar_error_clima(datos, reciente)
        return
    if datos.get("tipo") not in ("ALERTA", "FIN"):
        log(f"[AVISO] Mensaje de clima desconocido: {texto}")      # antes cualquier tipo desconocido se tomaba como FIN
        return
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            return
        regando = ws["riego_op"] is not None
        bloqueada = ws["bloqueada"]
        if datos["tipo"] == "ALERTA":
            ws["alerta_clima"] = datos["motivo"]
        else:
            ws["alerta_clima"] = None

    if datos["tipo"] == "ALERTA":
        log(f"[CLIMA] ALERTA en {ws_id}: {datos['motivo']} ({datos.get('temp')} C en {datos.get('ciudad')})")
        auditar("ALERTA_CLIMA", "WM_W", datos.get("ip", "-"), f"{ws_id}: {datos['motivo']} en {datos.get('ciudad')}")
        if not regando:
            enviar_orden(f"BLOCK{SEP}{ws_id}")  #si esta regando, se envía el riego
    else:
        log(f"[CLIMA] Alerta cancelada en {ws_id}: la estación se restaura")
        auditar("FIN_ALERTA_CLIMA", "WM_W", datos.get("ip", "-"), f"{ws_id}: el clima vuelve a ser favorable")
        if not bloqueada:
            enviar_orden(f"ACTIVATE{SEP}{ws_id}")   # no se activa si CENTRAL la bloqueó a mano

def tratar_evento(texto, reciente=True):
    p = texto.split(SEP)
    tipo = p[0]
    if tipo == "REQUEST":                       # REQUEST#id#MANUAL#segundos
        if not reciente:                        # CAMBIO: enviada mientras CENTRAL estaba caída
            log(f"[AVISO] Petición manual antigua de {p[1]} ignorada (CENTRAL no estaba disponible)")
            return
        tratar_peticion(p[2], p[1], int(p[3]))
    elif tipo == "DATA":
        if reciente: # los data antiguos no se procesan, solo cuenta el end
            tratar_data(p, reciente)
    elif tipo == "END":
        tratar_end(p)
    elif tipo == "REJECT":
        tratar_reject(p)
    elif tipo == "ALIVE":                       # ALIVE#id: latido del Engine. Que se haya podido descifrar ya es suficiente
        pass
    else:
        log(f"[AVISO] Evento desconocido de un Engine: {texto}")
 
 
########## HILOS ##########
 
def tratar_peticion_fo(texto, reciente=True):
    #   REQUEST#FO_ID#WS_ID#segundos[#IP_del_FO]   |   LIST#FO_ID
    #   RELEASE 2: la IP del operario es opcional (un FO antiguo no la envía) y va a la auditoría
    p = texto.split(SEP)
    if p[0] == "REQUEST":
        ip_fo = p[4][:45] if len(p) > 4 and p[4] else "kafka"
        tratar_peticion(p[1], p[2], int(p[3]), ip_fo)
    elif p[0] == "LIST":
        enviar_lista(p[1])
    else:
        log(f"[AVISO] Petición desconocida de un operario: {texto}")
 
 
def hilo_consumidor(topic, grupo, desde, procesar, listo, descripcion):
    # CAMBIO: un consumidor por topic, porque cada uno necesita una política distinta:
    #  - Peticiones de los FO: grupo nuevo en cada arranque + "latest" -> solo se atienden
    #    peticiones nuevas. Las enviadas mientras CENTRAL estaba caída NO se ejecutan.
    #  - Eventos de los Engines: grupo FIJO -> Kafka recuerda hasta dónde se leyó. Si CENTRAL
    #    cae, al volver lee los DATA/END que llegaron mientras tanto: no se pierde ningún riego.
    consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA_ADDR, group_id=grupo, auto_offset_reset=desde)
 
    def procesar_seguro(mensaje):
        # Un mensaje mal formado no debe tumbar el hilo: lo registramos y seguimos
        try:
            reciente = time.time() - mensaje.timestamp / 1000 <= ANTIGUEDAD_MAXIMA
            procesar(mensaje.value.decode(FORMAT), reciente)
        except Exception as e:
            log(f"[ERROR] Mensaje ignorado ({e!r}): {mensaje.value!r}")
            auditar("ERROR", "CENTRAL", "kafka", f"mensaje ignorado: {e!r}")
 
    # Hasta que Kafka asigna el topic no se puede recibir nada. Los mensajes que devuelva
    # poll() mientras tanto también se procesan (antes se descartaban).
    while not consumer.assignment():
        for registros in consumer.poll(timeout_ms=200).values():
            for mensaje in registros:
                procesar_seguro(mensaje)
    listo.set()
    log(f"[KAFKA] CENTRAL escuchando {descripcion}")
    for mensaje in consumer:
        procesar_seguro(mensaje)
 
 
def hilo_estado():
    # Cada segundo: muestra en la pantalla de CENTRAL los cambios de estado de las estaciones.
    # CAMBIO: los operarios ya no reciben la tabla cada segundo (la piden con LIST), y la BD
    # guarda en "estado" si la WS está BLOQUEADA o ACTIVA (lo que hay que recordar tras un reinicio).
    ultimo = {}
    while True:
        with lock_est:
            tabla = [(ws["id"], estado_visible(ws)) for ws in estaciones.values()]
        for ws_id, estado in tabla:
            if ultimo.get(ws_id) != estado:
                if ws_id in ultimo:
                    log(f"[WS {ws_id}] {ultimo[ws_id]} -> {estado}")
                    auditar("CAMBIO_ESTADO", ws_id, "central", f"{ultimo[ws_id]} -> {estado}")
                ultimo[ws_id] = estado
        time.sleep(1)
 
def hilo_publicar_estado():
    #cada segundo envía a API_Central el estado de Central en json
    while True:
        with lock_est:
            lista = [{"id": ws["id"], "ubicacion": ws["ubicacion"], "estado": estado_visible(ws), "caudal": ws["caudal"], "volumen": ws["volumen"], "operario": ws["operario"],"alerta_clima": ws["alerta_clima"], "incidencia": ws["incidencia"],
             "conectado": ws["conectado"], "bloqueada": ws["bloqueada"], "revocada": ws["revocada"]}
            for ws in estaciones.values()]
        operarios = [{"id": i} for (i,) in db_ejecutar("SELECT id FROM operarios", leer=True)]
        estado = {"estaciones": lista, "operarios": operarios, "mensajes": list(mensajes)[-20:]}
        try:
            producer.send(TOPIC_ESTADO, json.dumps(estado).encode(FORMAT))
        except Exception:
            pass    # si kafka falla, central sigue funcioonando
        time.sleep(1)

PERIODO_PING = 5    # segundos entre latidos (PING) de Central a cada Engine


def hilo_vigilar():
    # Cada segundo comprueba tres cosas:
    #  - Si una WS no ha respondido a un START a tiempo, se deniega el riego.
    #  - Si una WS que riega deja de enviar DATA, se da el riego por interrumpido.
    #  - Cada PERIODO_PING segundos envía un PING cifrado a cada estación conectada con clave: así el Engine
    #    detecta enseguida si ya no entiende a Central (clave distinta) sin esperar a la siguiente orden.
    ultimo_ping = 0
    while True:
        if time.time() - ultimo_ping >= PERIODO_PING:
            ultimo_ping = time.time()
            with lock_est:
                destinos = [ws["id"] for ws in estaciones.values() if ws["conectado"] and not ws["revocada"]]
            con_clave = claves.ids_con_clave()
            for ws_id in destinos:
                if ws_id in con_clave:
                    enviar_orden(f"PING{SEP}{ws_id}")
        caducadas = []
        sin_datos = []
        with lock_est:
            ahora = time.time()
            for ws in estaciones.values():
                if ws["pendiente"] is not None and ahora - ws["pendiente"][1] > TIMEOUT_AUTORIZACION:
                    caducadas.append((ws["pendiente"][0], ws["id"]))
                    ws["pendiente"] = None
                if ws["riego_op"] is not None and ws["ultimo_data"] and ahora - ws["ultimo_data"] > TIMEOUT_SIN_DATOS:
                    sin_datos.append(ws["id"])
        for operador, ws_id in caducadas:
            denegar(operador, ws_id, "la estación no ha respondido a la solicitud de autorización")
        for ws_id in sin_datos:
            cerrar_riego(ws_id, "SIN_DATOS")
        time.sleep(1)
 
 
########## LADO SERVIDOR: MONITORES (sockets) ##########
 
# [R2 · AUTENTICACIÓN] un hilo por Monitor: handshake RSA (firmas mutuas) y después el STATUS periódico
def handle_monitor(conn, addr):
    print(f"[NUEVA CONEXION] Monitor {addr} connected.")
    conn.settimeout(TIMEOUT_MONITOR)
    ws_id = None
    try:
        # ---- 1) Autenticación con RSA (RELEASE 2): las dos partes se firman, ninguna clave privada viaja ----
        #   Monitor -> Central:  HELLO#ID#Ubicación#nonce_m
        #   Central -> Monitor:  CHALLENGE#nonce_c#firma_de_Central   (el Monitor comprueba que somos la Central auténtica)
        #   Monitor -> Central:  PROOF#firma#token_cifrado            (el token del Registry va cifrado con la pública de Central;
        #                                                              Central lo comprueba en el Registry y la firma con la pública de la estación)
        #   Central -> Monitor:  OK#clave_cifrada#firma_de_Central    (clave simétrica cifrada con la pública de la estación)
        #                        KO#MOTIVO#texto                      (NO_REGISTRADA, TOKEN_CADUCADO, TOKEN_INCORRECTO, FIRMA, REGISTRY, DUPLICADA)
        # Después de OK, TODO lo que se dice por este socket (STATUS, FIN, respuestas) va cifrado con la clave de la estación.
        # Los nonce son números aleatorios de un solo uso: una conversación grabada no sirve para otra sesión.
        ip = addr[0]
        peticion = recibir(conn).split(SEP)
        if (peticion[0] != "HELLO" or len(peticion) < 4 or not peticion[1].strip()
                or not claves.nonce_valido(peticion[3])):
            send(conn, f"KO{SEP}registro incorrecto")
            return
        nuevo_id, ubicacion, nonce_m = peticion[1].strip(), peticion[2], peticion[3]

        nonce_c = claves.nuevo_nonce()
        send(conn, f"CHALLENGE{SEP}{nonce_c}{SEP}{claves.firmar_reto(nuevo_id, nonce_m, nonce_c)}")
        respuesta = recibir(conn).split(SEP)
        if respuesta[0] != "PROOF" or len(respuesta) < 3:
            send(conn, f"KO{SEP}registro incorrecto")
            return
        estado_auth, pub_estacion = claves.verificar_estacion(nuevo_id, nonce_m, nonce_c, respuesta[1], respuesta[2])
        textos_denegacion = {
            "NO_REGISTRADA": f"la estación {nuevo_id} no está registrada en el Registry",
            "TOKEN_CADUCADO": "el token de la estación ha caducado: debe renovarlo en el Registry",
            "TOKEN_INCORRECTO": "el token no es el de esta estación (o no lo ha enviado)",
            "FIRMA": "la firma no es válida: la clave privada no corresponde a la clave pública registrada",
            "REGISTRY": "no se puede verificar la identidad: el Registry no responde"}
        es_nueva = False
 
        # CAMBIO (#3): autenticación con aceptación o denegación
        #  - KO#NO_REGISTRADA#texto: el ID no está dado de alta en CENTRAL (el Monitor termina)
        #  - KO#DUPLICADA#texto: ya hay un Monitor conectado con ese ID (el Monitor reintenta)
        if estado_auth != "OK":
            denegacion = f"{estado_auth}{SEP}{textos_denegacion.get(estado_auth, 'autenticación denegada')}"
        else:
            with lock_est:
                ws = estaciones.get(nuevo_id)
                if ws is None:
                    # El Registry ha validado a la estación aunque Central no la conociera: alta automática
                    ws = estaciones[nuevo_id] = nueva_estacion(nuevo_id, ubicacion)
                    es_nueva = True
                if ws["conectado"]:
                    denegacion = f"DUPLICADA{SEP}ya hay un Monitor conectado con el ID {nuevo_id}"
                else:
                    denegacion = None
                    if ubicacion != "UNKNOWN":
                        ws["ubicacion"] = ubicacion
                    ubicacion = ws["ubicacion"]
                    ws["conn"] = conn
                    ws["conectado"] = True
                    ws["monitor"] = "WAIT"
                    ws["revocada"] = False          # se ha autenticado de nuevo: vuelve a tener clave
            if es_nueva:
                db_ejecutar("INSERT OR IGNORE INTO estaciones VALUES (?, ?, 'ACTIVA')", (nuevo_id, ubicacion))
        if denegacion:
            motivo_ko, texto_ko = denegacion.split(SEP, 1)
            log(f"[REGISTRO DENEGADO] {nuevo_id}: {texto_ko}")
            auditar("AUTENTICACION_FALLIDA", nuevo_id, ip, f"{motivo_ko}: {texto_ko}")
            send(conn, f"KO{SEP}{denegacion}")
            return
        ws_id = nuevo_id
        db_ejecutar("UPDATE estaciones SET ubicacion = ? WHERE id = ?", (ubicacion, ws_id))
        # Clave simétrica ÚNICA de esta estación (se crea la primera vez o tras una revocación). Se le envía
        # cifrada con su clave pública RSA (solo su clave privada la abre) y firmada por Central
        clave_ws = claves.obtener_o_crear(ws_id)
        clave_sesion = clave_ws                     # con esta clave se cifra TODO el resto de este socket (aunque luego se revoque)
        cifrada, firma = claves.clave_para_monitor(pub_estacion, ws_id, nonce_m, nonce_c, clave_ws)
        send(conn, f"OK{SEP}{cifrada}{SEP}{firma}")
        log(f"[WS {ws_id}] Registro ACEPTADO ({ubicacion}). Monitor autenticado")
        auditar("AUTENTICACION_OK", ws_id, ip, f"ubicación {ubicacion}")
 
        # ---- 2) Estado periódico del Monitor ----
        while True:
            try:
                msg = claves.descifrar_sesion(clave_sesion, recibir(conn)).split(SEP)
            except MensajeIlegible as e:
                # No entendemos al Monitor: incidencia de la estación. Se sigue escuchando por si vuelve a entenderse.
                marcar_ilegible(ws_id, str(e), "monitor")
                send(conn, claves.cifrar_sesion(clave_sesion, f"KO{SEP}ILEGIBLE"))
                continue
            marcar_legible(ws_id, "monitor")
            if msg[0] == FIN:
                print(f"[MONITOR] {ws_id} se despide (FIN)")
                break
            with lock_est:
                revocada = ws["revocada"]
            if revocada:
                # RELEASE 2: la clave ha sido revocada. Se lo decimos al Monitor y cerramos: hasta que
                # el operario de la estación se autentique de nuevo desde su menú, queda fuera de servicio
                send(conn, claves.cifrar_sesion(clave_sesion, f"KO{SEP}REVOCADA{SEP}la clave de {ws_id} ha sido revocada por CENTRAL"))
                break
            if msg[0] == "STATUS" and len(msg) >= 3 and msg[1] == ws_id:
                with lock_est:
                    anterior_estado = ws["monitor"]
                    ws["monitor"] = msg[2]
                if msg[2] == "KO" and anterior_estado != "KO":
                    log(f"[!!! AVERIA !!!] El Monitor de {ws_id} informa de una FUGA")
                    auditar("FUGA", ws_id, ip, "el Monitor informa de una fuga")
                    # CAMBIO: si la WS estaba regando, el riego termina y se avisa en ese momento al
                    # operario que recibía el servicio (lo pide la guía). Si después llega el END de la
                    # estación (FUGA, o RECUPERADO si cayó el Engine), tratar_end corrige el registro.
                    cerrar_riego(ws_id, "AVERIA")
                elif msg[2] == "OK" and anterior_estado == "KO":
                    log(f"[AVERIA RESUELTA] El Monitor de {ws_id} informa de que la fuga está resuelta")
                    auditar("FUGA_RESUELTA", ws_id, ip, "fuga resuelta")
                if msg[2] == "OK" and anterior_estado != "OK":
                    # El Engine acaba de (re)conectar. Si esta WS estaba bloqueada, el Engine
                    # habrá perdido esa orden al reiniciarse: se la repetimos (con un pequeño
                    # retraso para dar tiempo a que empiece a escuchar Kafka).
                    with lock_est:
                        reenviar = ws["bloqueada"] or ws["alerta_clima"] is not None
                    if reenviar:
                        threading.Timer(3, enviar_orden, args=(f"BLOCK{SEP}{ws_id}",)).start()
                send(conn, claves.cifrar_sesion(clave_sesion, "OK"))
            else:
                send(conn, claves.cifrar_sesion(clave_sesion, f"KO{SEP}mensaje desconocido"))
 
    except (socket.timeout, ConnectionError, OSError, ValueError) as e:
        print(f"[MONITOR] Conexión con {ws_id or addr} terminada: {e}")
    finally:
        conn.close()
        if ws_id is not None:
            with lock_est:
                ws = estaciones.get(ws_id)
                era_actual = ws is not None and ws["conn"] is conn   # ¿no nos ha sustituido otro Monitor?
                if era_actual:
                    ws["conectado"] = False
                    ws["conn"] = None
                    ws["monitor"] = "WAIT"
            if era_actual:
                log(f"[WS {ws_id}] DESCONECTADA")
                auditar("DESCONEXION", ws_id, addr[0], "conexión con el Monitor perdida")
 
 
def start_servidor():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", PUERTO))
    server.listen()
    log(f"[LISTENING] CENTRAL a la escucha de Monitores en el puerto {PUERTO}")
    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_monitor, args=(conn, addr), daemon=True).start()
 
 
########## PANEL WEB ##########
 
CSS = """
body{font-family:Segoe UI,Arial,sans-serif;background:#10202b;color:#e8eef2;margin:20px}
h1{font-size:22px;margin:0 0 4px} .sub{color:#8fa6b5;margin-bottom:14px}
table{border-collapse:collapse;width:100%;margin-bottom:14px}
th,td{padding:8px 10px;border-bottom:1px solid #2c4252;text-align:left}
th{color:#8fa6b5;font-weight:600}
.disp{background:#2e7d32} .riego{background:#2e7d32;animation:parpadeo 1s infinite}
.fuga{background:#c62828} .fuera{background:#ef6c00} .desc{background:#757575}
@keyframes parpadeo{50%{opacity:.3}}
.resumen span{display:inline-block;padding:4px 10px;border-radius:12px;margin-right:6px;font-size:13px}
button{padding:4px 9px;margin-right:3px;border:0;border-radius:4px;cursor:pointer}
input{width:50px}
pre{background:#0a141b;padding:10px;border-radius:6px;font-size:12px;line-height:1.5;overflow:auto}
"""
 
CLASES = {DISPONIBLE: "disp", REGANDO: "riego", FUGA: "fuga",
          FUERA_SERVICIO: "fuera", DESCONECTADA: "desc"}
 
 
# Construye el HTML del panel de control con el estado de todas las estaciones.
def generar_pagina():
    with lock_est:
        filas = [(ws["id"], ws["ubicacion"], estado_visible(ws), ws["caudal"], ws["volumen"], ws["operario"], ws["incidencia"])
                 for ws in sorted(estaciones.values(), key=lambda w: w["id"])]
    conteo = {estado: 0 for estado in CLASES}
    for fila in filas:
        conteo[fila[2]] += 1
 
    resumen = "".join(f"<span class='{CLASES[e]}'>{n} {e.capitalize()}</span>" for e, n in conteo.items())
 
    cuerpo = ""
    for ws_id, ubicacion, estado, caudal, volumen, operario, incidencia in filas:
        regando = estado == REGANDO
        texto_estado = "Fuera de Servicio" if estado == FUERA_SERVICIO else estado
        if incidencia:                  # RELEASE 2: mensajes no comprensibles (clave de cifrado distinta en un extremo)
            texto_estado += " · INCIDENCIA: mensajes no comprensibles"
        cuerpo += (f"<tr><td>{html.escape(ws_id)}</td><td>{html.escape(ubicacion)}</td>"
                   f"<td class='{CLASES[estado]}'>{texto_estado}</td>"
                   f"<td>{caudal if regando else '-'}</td><td>{volumen if regando else '-'}</td>"
                   f"<td>{html.escape(operario) if regando else '-'}</td>"
                   f"<td><form method='post'><input type='hidden' name='ws' value='{html.escape(ws_id)}'>"
                   f"<input type='number' name='duracion' value='{DURACION_POR_DEFECTO}' min='1'> s "
                   f"<button name='accion' value='start'>Iniciar riego</button>"
                   f"<button name='accion' value='stop'>Parar riego</button>"
                   f"<button name='accion' value='block'>Bloquear</button>"
                   f"<button name='accion' value='activate'>Activar</button>"
                   f"<button name='accion' value='revocar'>Restaurar claves</button></form></td></tr>")
 
    return ("<!DOCTYPE html><html><head><meta charset='utf-8'><meta http-equiv='refresh' content='2'>"
            "<title>WM_Central</title><style>" + CSS + "</style></head><body>"
            "<h1>WaterManagement · Panel de CENTRAL</h1>"
            f"<div class='sub'>{len(filas)} estaciones registradas · Kafka: {html.escape(KAFKA_ADDR)} · <a href='/auditoria' style='color:#8fb8d8'>Ver auditoría</a></div>"
            f"<div class='resumen'>{resumen}</div><br>"
            "<table><tr><th>ID</th><th>Ubicación</th><th>Estado</th><th>Caudal (L/min)</th>"
            "<th>Volumen (L)</th><th>Operario</th><th>Acciones</th></tr>" + cuerpo + "</table>"
            "<b>Órdenes a TODAS las estaciones:</b> "
            "<form method='post' style='display:inline'><input type='hidden' name='ws' value='*'>"
            f"<input type='number' name='duracion' value='{DURACION_POR_DEFECTO}' min='1'> s "
            "<button name='accion' value='start'>Iniciar riego</button>"
            "<button name='accion' value='stop'>Parar riego</button>"
            "<button name='accion' value='block'>Bloquear</button>"
            "<button name='accion' value='activate'>Activar</button></form>"
            "<br><br><b>Dar de alta una estación:</b> "                                  # CAMBIO (#3)
            "<form method='post' style='display:inline'>"
            "<input name='ws' placeholder='ID (WS-05)' style='width:110px'> "
            "<input name='ubicacion' placeholder='Ubicación' style='width:160px'> "
            "<button name='accion' value='alta'>Dar de alta</button></form>"
            "<h3>Mensajes de la aplicación</h3><pre>" + html.escape("\n".join(list(mensajes)[-18:])) +
            "</pre></body></html>")
 
 
def dar_de_alta(ws_id, ubicacion):
    # CAMBIO (#3): alta de una nueva estación desde el panel. A partir de ese momento su
    # Monitor puede registrarse. '#', ';' y '|' se usan como separadores: no se admiten.
    ws_id, ubicacion = ws_id.strip(), ubicacion.strip() or "UNKNOWN"
    if not ws_id or ws_id == "*" or any(c in ws_id + ubicacion for c in "#;|"):
        log(f"[ALTA] Datos no válidos: '{ws_id}' / '{ubicacion}'")
        return
    with lock_est:
        if ws_id in estaciones:
            log(f"[ALTA] La estación {ws_id} ya estaba dada de alta")
            return
        estaciones[ws_id] = nueva_estacion(ws_id, ubicacion)
    db_ejecutar("INSERT OR IGNORE INTO estaciones VALUES (?, ?, 'ACTIVA')", (ws_id, ubicacion))
    log(f"[ALTA] Estación {ws_id} ({ubicacion}) dada de alta. DESCONECTADA hasta que conecte")
    auditar("ALTA_ESTACION", "CENTRAL", "panel", f"{ws_id} ({ubicacion})")
 
 
# [R2 · REVOCACIÓN] botón "Restaurar claves": borra la clave de la estación, corta su riego y la deja fuera de servicio
def revocar_claves(ws_id):
    # RELEASE 2: "Restaurar claves". Borra la clave de cifrado de UNA estación (por ejemplo, si se sospecha
    # que se ha filtrado). La estación queda fuera de servicio y su Monitor tendrá que autenticarse de nuevo
    # desde su menú para recibir una clave nueva.
    with lock_est:
        ws = estaciones.get(ws_id)
        if ws is None:
            log(f"[SEGURIDAD] No se pueden restaurar las claves de {ws_id}: la estación no existe")
            return
        ws["revocada"] = True
    claves.revocar(ws_id)
    log(f"[SEGURIDAD] Claves de {ws_id} REVOCADAS. La estación queda fuera de servicio hasta que se autentique de nuevo")
    auditar("CLAVE_REVOCADA", "CENTRAL", "panel", f"estación {ws_id}")
    cerrar_riego(ws_id, "CLAVE_REVOCADA")       # si estaba regando, el riego termina y se avisa al operario


# Ejecuta una orden manual de Central (alta, start, bloquear, activar o revocar claves) sobre una o todas las estaciones.
def ejecutar_accion(accion, ws_id, duracion, ubicacion=""):
    # Órdenes manuales de CENTRAL sobre una o todas las WS (punto 11 de la mecánica)
    todas = ws_id == "*"
    if accion == "revocar":                                         # RELEASE 2
        if todas:
            log("[SEGURIDAD] Restaurar claves se hace estación a estación")
        else:
            revocar_claves(ws_id)
    elif accion == "stop":
        # para el riego en curso de una estacion o de todas las que esten regando
        with lock_est:
            objetivos = [ws["id"] for ws in estaciones.values() if (todas or ws["id"] == ws_id) and ws["riego_op"] is not None]
        if not objetivos:
            log(f"[CENTRAL] No hay ningun riego en curso {'en ninguna estacion' if todas else 'en ' + ws_id}")
        for objetivo in objetivos:
            log(f"[CENTRAL] Orden PARAR riego en {objetivo}")
            auditar("PARADA_RIEGO", "CENTRAL", "panel", f"riego de {objetivo} parado desde el panel")
            enviar_orden(f"STOP{SEP}{objetivo}")
    elif accion == "alta":                                            # CAMBIO (#3)
        dar_de_alta(ws_id, ubicacion)
    elif accion == "start":
        with lock_est:
            objetivos = list(estaciones.keys()) if todas else [ws_id]
        for objetivo in objetivos:
            tratar_peticion("CENTRAL", objetivo, duracion, "panel")
    elif accion in ("block", "activate"):
        bloquear = accion == "block"
        with lock_est:
            for ws in estaciones.values():
                if todas or ws["id"] == ws_id:
                    ws["bloqueada"] = bloquear
            ids = [ws["id"] for ws in estaciones.values() if todas or ws["id"] == ws_id]
        for i in ids:                                               # CAMBIO: el bloqueo se guarda en la BD
            db_ejecutar("UPDATE estaciones SET estado = ? WHERE id = ?", ("BLOQUEADA" if bloquear else "ACTIVA", i))
        log(f"[CENTRAL] Orden {'BLOQUEAR' if bloquear else 'ACTIVAR'} a {'todas las WS' if todas else ws_id}")
        auditar("BLOQUEO" if bloquear else "ACTIVACION", "CENTRAL", "panel", "todas las WS" if todas else ws_id)
        enviar_orden(f"{'BLOCK' if bloquear else 'ACTIVATE'}{SEP}{'ALL' if todas else ws_id}")
 
 
def ultimas_lineas_auditoria(n=100):
    # Devuelve las últimas n líneas del registro de auditoría (la más reciente, al final)
    if FICHERO_AUDITORIA is None:
        return "Auditoría no disponible."
    try:
        with open(FICHERO_AUDITORIA, encoding="utf-8") as f:
            lineas = deque(f, maxlen=n)
    except FileNotFoundError:
        return "Todavía no hay eventos de auditoría."
    except OSError as e:
        return f"No se puede leer la auditoría ({e})"
    return "".join(lineas) or "Todavía no hay eventos de auditoría."


class PanelHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split("?")[0] == "/auditoria":     # registro de auditoría en texto plano
            pagina = ultimas_lineas_auditoria().encode(FORMAT)
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(pagina)))
            self.end_headers()
            self.wfile.write(pagina)
            return
        pagina = generar_pagina().encode(FORMAT)
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(pagina)))
        self.end_headers()
        self.wfile.write(pagina)
 
    def do_POST(self):
        longitud = int(self.headers.get("Content-Length", 0))
        datos = parse_qs(self.rfile.read(longitud).decode(FORMAT))
        accion = datos.get("accion", [""])[0]
        ws_id = datos.get("ws", ["*"])[0]
        try:
            duracion = int(datos.get("duracion", [DURACION_POR_DEFECTO])[0])
        except ValueError:
            duracion = DURACION_POR_DEFECTO
        ejecutar_accion(accion, ws_id, duracion, datos.get("ubicacion", [""])[0])   # CAMBIO (#3)
        self.send_response(303)                  # redirigimos al panel
        self.send_header("Location", "/")
        self.end_headers()
 
    def log_message(self, *args):
        pass                                     # no llenamos la consola con cada petición HTTP
 
 
########## MAIN  ##########
 
print("****** WELCOME TO WM_CENTRAL: SISTEMA CENTRAL DE WATERMANAGEMENT ****")
 
# Parametros: 
# - Puerto para monitores
# - Dirección del broker de Kafka (ip y puerto)
if len(sys.argv) in (4, 5):
    PUERTO = int(sys.argv[1])
    KAFKA_ADDR = f"{sys.argv[2]}:{sys.argv[3]}"
    # Puerto web: argumento opcional o variable de entorno
    if len(sys.argv) == 5:
        PUERTO_WEB = int(sys.argv[4])
    else:
        PUERTO_WEB = int(os.environ.get("PUERTO_WEB", "8080"))
 
    # Inicialización de la base de datos (y de las claves RSA de Central)
    try:
        iniciar_db()
    except ErrorSeguridad as e:
        print(f"[ERROR] {e}")
        sys.exit(1)
    cargar_estaciones()
    if not REGISTRY_URL or not REGISTRY_CENTRAL_KEY:
        log("[SEGURIDAD] Faltan REGISTRY_URL y/o REGISTRY_CENTRAL_KEY: ninguna estación podrá autenticarse")
    else:
        log(f"[SEGURIDAD] Las estaciones se verifican en el Registry {REGISTRY_URL}")
        if not REGISTRY_URL.startswith("https://"):
            log("[SEGURIDAD] AVISO: el Registry no usa HTTPS (solo es aceptable en pruebas locales)")
        # Publica la clave pública RSA de Central en el Registry (reintenta hasta conseguirlo y la reenvía cada minuto)
        threading.Thread(target=claves.publicar_en_segundo_plano, args=(log,), daemon=True).start()
    conectar_kafka()
    crear_topics()
 
    # CAMBIO: dos consumidores (ver hilo_consumidor)
    threading.Thread(target=hilo_consumidor, daemon=True,
                     args=(TOPIC_REQUESTS, f"wm-central-{uuid.uuid4()}", "latest", tratar_peticion_fo,
                           listo_peticiones, "peticiones de los operarios")).start()
    threading.Thread(target=hilo_consumidor, daemon=True,
                     args=(TOPIC_EVENTS, "wm-central-eventos", "earliest", tratar_evento_cifrado,
                           listo_eventos, "eventos de las estaciones")).start()
    listo_clima = threading.Event()
    threading.Thread(target=hilo_consumidor, daemon=True, args=(TOPIC_CLIMA, f"wm-central-clima-{uuid.uuid4()}","earliest", tratar_clima, listo_clima, "alertas de clima")).start()
    listo_peticiones.wait() # no seguimos hasta que kafka esté listo para recibir 
    listo_eventos.wait()
    listo_clima.wait()
    threading.Thread(target=hilo_publicar_estado, daemon=True).start()
    threading.Thread(target=hilo_estado, daemon=True).start()
    threading.Thread(target=hilo_vigilar, daemon=True).start()
    threading.Thread(target=start_servidor, daemon=True).start()
 
    log(f"[WEB] Panel de monitorización en http://0.0.0.0:{PUERTO_WEB}")
    try:
        ThreadingHTTPServer(("0.0.0.0", PUERTO_WEB), PanelHandler).serve_forever()   # el hilo principal sirve el panel

    except KeyboardInterrupt:
        print("CENTRAL detenida")
    
# Parametros mal introducidos
else:
    print("Oops!. Parece que algo falló. Necesito estos argumentos: <PuertoSockets> <KafkaIP> <KafkaPuerto> [PuertoWeb]")