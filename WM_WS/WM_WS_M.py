#=================================================================================================================================
# WM_WS_M: MONITOR DE LA WATERING STATION
#
# Uso: python WM_WS_M.py <PuertoEngine> <CentralIP> <CentralPuerto> <ID_WS> [Ubicacion] [RegistryURL]
#
# RELEASE 2: el Monitor tiene un menú para
#   1) Registrar la estación en el Registry (API REST por HTTPS). La estación genera su par de claves RSA, guarda la
#      PRIVADA en un fichero (nunca sale de aquí) y manda al Registry solo la PÚBLICA. El Registry le devuelve un TOKEN
#      CADUCABLE (su credencial) y la clave pública de Central.
#   2) Autenticarse en Central con RSA + token: las dos partes se firman (autenticación mutua) y el Monitor le manda a
#      Central su token CIFRADO con la clave pública de Central (nunca en claro). Central lo comprueba con el Registry
#      (existe y no ha caducado) y le entrega, cifrada con nuestra clave pública, la clave simétrica ÚNICA de la
#      estación. El Monitor se la pasa al Engine, que cifra con ella sus mensajes de Kafka. Desde ese momento los
#      STATUS que el Monitor manda a Central también van cifrados con esa clave. Sirve además para pedir una clave
#      nueva si Central la revoca. Si el token ha caducado, antes de autenticarse el Monitor pide uno nuevo al Registry
#      (si ya caducó, se autentica allí con su clave privada: reto + firma).
#   3) Darse de baja en el Registry.
#   5) Renovar el par de claves RSA de la estación (se sube la nueva clave pública al Registry).
#
# Al arrancar el Monitor siempre intenta autenticarse (como en la Release 1). Si la estación no está registrada,
# CENTRAL la rechaza (KO#NO_REGISTRADA) y hay que usar la opción 1.
#
# Mensajes por socket (tras la autenticación, TODO va cifrado con la clave simétrica de la estación):
#   Monitor -> Central:  HELLO#ID#Ubicacion#nonce | PROOF#firma#token_cifrado | [cifrado] STATUS#ID#OK/KO/WAIT | [cifrado] FIN
#   Central -> Monitor:  CHALLENGE#nonce#firma | OK#clave_cifrada#firma | KO#MOTIVO#texto | [cifrado] OK | [cifrado] KO#REVOCADA
#   Monitor -> Engine:   HEALTH#ID#estado_central#clave
#   Engine -> Monitor:   HEALTH_ANS#OK/KO
#=================================================================================================================================

# GRUPOS DE FUNCIONES (cada uno con su cabecera "##########" más abajo):
#   MENSAJERÍA ........ send, recibir                    -> sockets con cabecera de 64 bytes
#   ESTADO DEL ENGINE . obtener_estado, cambiar_estado   -> salud del Engine (Release 1)
#   SERVIDOR ENGINE ... handle_engine, start_servidor    -> habla con el Engine local y le pasa la clave de cifrado
#   REGISTRY (REST) ... llamar_registry                  -> alta, baja y renovación por HTTPS
#   CLAVES RSA ........ cargar/guardar/borrar_claves, clave_central -> fichero con la clave privada
#   CLIENTE CENTRAL ... sesion_central, hilo_central     -> autenticación RSA y envío de STATUS
#   MENÚ .............. opcion_registrar/autenticar/baja/estado/renovar_claves
#
import json                         # pasar las peticiones/respuestas del Registry y el fichero de claves de texto JSON a diccionario y al revés
import os                           # variables de entorno, carpeta de datos y permisos 600 del fichero de claves
import socket                       # sockets TCP: servidor para el Engine y cliente hacia Central
import ssl                          # validar el certificado HTTPS del Registry
import sys                          # leer los argumentos de la línea de comandos
import threading                    # hilos (Engine, Central, menú), eventos y cerrojos
import time                         # pausas entre mensajes y control del tiempo de espera al Engine
import urllib.error                 # capturar los errores HTTP que devuelve el Registry
import urllib.request               # peticiones HTTPS al Registry sin librerías externas

import rsa_cod                   # nuestro RSA: generar el par de claves y guardarlo/leerlo
import seguridad_ws                 # autenticación con Central: nonce, firmar prueba, comprobar firma de Central y abrir la clave
from seguridad_ws import ClaveEstacion, ErrorSeguridad, MensajeIlegible   # ClaveEstacion guarda y usa la clave simétrica; ErrorSeguridad es su error; MensajeIlegible = mensaje que no se puede descifrar

HEADER = 64
FORMAT = 'utf-8'
FIN = "FIN"
SEP = "#"
PERIODO = 1             # Tiempo de comprobacion de estado de salud de WS
TIMEOUT_ENGINE = 2
TIMEOUT_CENTRAL = 5
TIMEOUT_AUTENTICACION = 10  # durante la autenticación Central consulta al Registry: damos más margen
TIMEOUT_REGISTRY = 8
ESPERA_ENGINE = 8       # 8 s tras autenticarse sin que el Engine conecte -> se dea por caído (KO)
DIR_DATOS = os.environ.get("WM_DATOS", ".")     # carpeta donde se guardan las claves RSA (en Docker: un volumen)

# Posibles estados del Engine (los guardamos como texto)
WAIT = "WAIT"
OK = "OK"
KO = "KO"

# Estado compartido entre hilos
estado_engine = WAIT
lock_estado = threading.Lock()
engine_conectado = False
lock_engine = threading.Lock()

# CENTRAL ya ha validado el ID de esta WS
autenticado = threading.Event()
central_ok = False          # True mientras hay conexion con CENTRAL

# RELEASE 2
clave = ClaveEstacion()                    # clave simétrica de la estación (la da Central al autenticarse)
forzar_auth = threading.Event()            # el hilo de Central debe (re)autenticarse
cerrar_sesion = threading.Event()          # pide terminar la sesión actual con Central
salir_ev = threading.Event()               # el programa se está cerrando
motivo_cierre = None                       # "RENOVAR" o "BAJA": por qué se pide cerrar la sesión


########## FUNCIONES DE MENSAJERIA ##########

# Envía un mensaje por el socket precedido de una cabecera de 64 bytes con su longitud (protocolo del proyecto).
def send(sock, msg):
    message = msg.encode(FORMAT)
    msg_length = len(message)
    send_length = str(msg_length).encode(FORMAT)
    send_length += b' ' * (HEADER - len(send_length))
    sock.sendall(send_length)
    sock.sendall(message)

# Lee del socket exactamente n bytes (recv puede devolver menos, así que se repite hasta completar).
def recibir_exacto(sock, n):
    # recv puede devolver menos bytes de los pedidos: leemos hasta tener n
    datos = b''
    while len(datos) < n:
        trozo = sock.recv(n - len(datos))
        if not trozo:
            raise ConnectionError("conexión cerrada por el otro extremo")
        datos += trozo
    return datos

# Recibe un mensaje completo: primero lee la cabecera con la longitud y después ese número de bytes.
def recibir(sock):
    # la cabecera es el número de bytes del mensaje, rellenado con espacios hasta 64
    msg_length = int(recibir_exacto(sock, HEADER).decode(FORMAT))
    return recibir_exacto(sock, msg_length).decode(FORMAT)


########## ESTADO DEL ENGINE ##########

# Devuelve el estado actual del Engine (WAIT, OK o KO) leyéndolo con el cerrojo, porque lo usan varios hilos.
def obtener_estado():
    with lock_estado:
        return estado_engine


# Cambia el estado del Engine y escribe por pantalla qué ha pasado (avería, avería resuelta...).
def cambiar_estado(nuevo):
    global estado_engine
    with lock_estado:
        anterior = estado_engine
        estado_engine = nuevo

    # Casos posibles al cambio de estado
    if anterior != nuevo:
        if nuevo == KO and anterior == WAIT:
            print(f"\n[!!! AVERIA !!!] El Engine de {WS_ID} no se ha conectado (WAIT -> KO). Se notifica a CENTRAL")
        elif nuevo == KO:
            print(f"\n[!!! AVERIA !!!] Fuga detectada en {WS_ID} ({anterior} -> KO). Se notifica a CENTRAL")
        elif nuevo == OK and anterior == KO:
            print(f"\n[AVERIA RESUELTA] {WS_ID} vuelve a estar operativa (KO -> OK). Se notifica a CENTRAL")
        else:
            print(f"\n[ESTADO] Engine de {WS_ID}: {anterior} -> {nuevo}")

########## LADO SERVIDOR: ENGINE ##########

# Atiende al Engine local: cada segundo le pregunta por su salud y le pasa el estado de Central y la clave de cifrado.
def handle_engine(conn, addr):
    global engine_conectado
    print(f"[NUEVA CONEXION] Engine {addr} connected.")
    conn.settimeout(TIMEOUT_ENGINE)

    try:
        # No empezamos a monitorizar hasta que CENTRAL haya validado el ID
        autenticado.wait()

        connected = True
        while connected:
            estado_central = 'OK' if central_ok else 'KO'
            # Enviamos el ID de la estacion a Engine, el estado de Central y la clave de cifrado (RELEASE 2).
            # La clave va en cada mensaje: si el Engine se reinicia, la recupera sola. Si Central la revoca,
            # el campo va vacío y el Engine se queda sin clave. Este socket es local a la estación.
            # la clave va en cada HEALTH: si el Engine se reinicia la recupera; si se revoca, va vacía
            send(conn, f"HEALTH{SEP}{WS_ID}{SEP}{estado_central}{SEP}{clave.clave_texto() or ''}")
            mensaje = recibir(conn)

            if not mensaje:
                raise ConnectionError("El Engine no ha enviado respuesta")
            respuesta = mensaje.split(SEP)

             # Comprobamos que la respuesta sea correcta
            if (len(respuesta) >= 2 and
                respuesta[0] == "HEALTH_ANS" and
                respuesta[1] == OK):

                cambiar_estado(OK)

            else:
                cambiar_estado(KO)

            time.sleep(PERIODO)

    # el Engine no ha respondido a tiempo o se ha cerrado la conexión
    except (socket.timeout, ConnectionError, OSError, ValueError) as e:
        print(f"[ENGINE] Sin respuesta o conexión interrumpida: {e}")
    finally:
        conn.close()
        with lock_engine:
            engine_conectado = False
        # Si el Engine ya habia estado conectado y se cae -> averia
        if obtener_estado() != WAIT:
            cambiar_estado(KO)
        print("[ENGINE] Conexión cerrada. Esperando a que el Engine vuelva a conectar")


# Gestionamos la conexion de un unico Engine
def start_servidor():
    global engine_conectado
    # No se abre el puerto del Engine hasta que CENTRAL valida la WS. Así el Engine solo
    # ve "Esperando al Monitor" y no se conecta a un Monitor que todavía
    # no le puede atender
    autenticado.wait()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR,1) # reutilizar el puerto al reiniciar
    server.bind(("0.0.0.0", PUERTO))
    server.listen()
    print(f"[LISTENING] Monitor a la escucha del Engine en el puerto {PUERTO}")

    while True:
        conn, addr = server.accept()

        # Cada monitor solo puede tener un Engine
        with lock_engine:
            ocupado = engine_conectado
            if not ocupado:
                engine_conectado = True
        if not ocupado:
            thread = threading.Thread(target=handle_engine, args=(conn, addr), daemon=True)
            thread.start()
        else:
            print("OOppsss... Ya hay un Engine conectado a este Monitor. Conexión rechazada")
            conn.close()


########## REGISTRY (API REST) ##########

# Error propio: no se ha podido hablar con el Registry (sin dirección, sin red o respuesta no válida).
class ErrorRegistry(Exception):
    """No se ha podido hablar con el Registry."""


# Hace una petición HTTPS al Registry (con el token si se indica) y devuelve (código HTTP, respuesta en JSON).
def llamar_registry(metodo, ruta, cuerpo=None, token=None):
    # Hace una petición HTTP(S) al Registry. Devuelve (código HTTP, JSON de la respuesta).
    # Con HTTPS se valida el certificado del servidor. Si el Registry usa un certificado autofirmado, hay que
    # indicar su fichero en la variable WM_CA_CERT.
    if not REGISTRY_URL:
        raise ErrorRegistry("no se ha indicado la dirección del Registry (6.º argumento o variable WM_REGISTRY_URL)")
    datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
    peticion = urllib.request.Request(REGISTRY_URL.rstrip("/") + ruta, data=datos, method=metodo,
                                      headers={"Content-Type": "application/json"})
    if token:
        peticion.add_header("X-Token", token)
    try:
        # contexto TLS: valida el certificado del Registry (WM_CA_CERT permite indicar uno autofirmado)
        contexto = ssl.create_default_context(cafile=os.environ.get("WM_CA_CERT") or None)
        with urllib.request.urlopen(peticion, timeout=TIMEOUT_REGISTRY, context=contexto) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:            # el Registry ha respondido con un error (400, 401, 409...)
        try:
            return e.code, json.loads(e.read().decode() or "{}")
        except ValueError:
            return e.code, {}
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise ErrorRegistry(f"WM_Registry no responde ({e})")


########## CLAVES RSA (fichero local) ##########

# Ruta del fichero donde se guardan el token y las claves RSA de esta estación.
def fichero_claves():
    return os.path.join(DIR_DATOS, f"claves_{WS_ID}.json")


# Lee el fichero de claves y devuelve token, par RSA y clave pública de Central; None si no existe o está dañado.
def cargar_claves():
    # Devuelve {"token", "par" (claves RSA de la estación), "central" (clave pública de Central o None)}, o None si no hay
    try:
        with open(fichero_claves()) as f:
            datos = json.load(f)
        central = datos.get("central")
        return {"token": datos["token"], "par": rsa_cod.par_de_json(datos["rsa"]),
                "central": rsa_cod.publica_de_json(central) if central else None}
    except (OSError, ValueError, KeyError, TypeError, rsa_cod.ErrorRSA):
        return None


# Guarda token y claves en el fichero con permisos 600, para que solo el usuario que ejecuta el Monitor lo lea.
def guardar_claves(token, par, central):
    # Permisos 600: solo el usuario que ejecuta el Monitor puede leer la clave privada
    os.makedirs(DIR_DATOS, exist_ok=True)
    contenido = {"id": WS_ID, "token": token, "rsa": rsa_cod.par_a_json(par),
                 "central": rsa_cod.publica_a_json(central) if central else None}
    # se crea con permisos 600 desde el principio (nunca queda un momento legible por otros)
    fd = os.open(fichero_claves(), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(contenido, f)


# Elimina el fichero de claves (al darse de baja).
def borrar_claves():
    try:
        os.remove(fichero_claves())
    except OSError:
        pass


# Consigue un token vigente: primero lo renueva con el que tiene (el viejo deja de valer); si ya caducó, se autentica
# en el Registry con su clave privada. Devuelve el token a usar o None si no ha sido posible.
def renovar_token(datos):
    try:
        codigo, respuesta = llamar_registry("POST", f"/stations/{WS_ID}/token", token=datos["token"])
    except ErrorRegistry:
        return datos["token"]                          # sin conexión: se prueba con el que ya tenemos
    if codigo == 200:
        datos["token"] = respuesta["token"]
        guardar_claves(datos["token"], datos["par"], datos["central"])
        return datos["token"]
    if codigo == 401:                                  # token caducado (o ya no vale): se pide uno nuevo con la firma RSA
        if respuesta.get("motivo") == "TOKEN_CADUCADO":
            print(f"[REGISTRY] El token de {WS_ID} ha caducado. Se pide uno nuevo autenticándose con la clave privada")
        return token_por_firma(datos)
    return datos["token"]


# Autenticación en el Registry sin token: pide un reto (número aleatorio), lo firma con la clave privada de la estación
# y el Registry, que tiene la pública, comprueba la firma y entrega un token nuevo. La clave privada no sale de aquí.
def token_por_firma(datos):
    try:
        codigo, respuesta = llamar_registry("POST", f"/stations/{WS_ID}/reto")
        if codigo != 200:
            print(f"[REGISTRY] No se puede renovar el token ({codigo}): {respuesta.get('error', '')}")
            return None
        firma = rsa_cod.firmar(datos["par"], f"TOKEN|{WS_ID}|{respuesta['nonce']}".encode()).hex()
        codigo, respuesta = llamar_registry("POST", f"/stations/{WS_ID}/token", cuerpo={"firma": firma})
    except (ErrorRegistry, KeyError) as e:
        print(f"[REGISTRY] No se puede renovar el token: {e}")
        return None
    if codigo != 200:
        print(f"[REGISTRY] Renovación del token rechazada ({codigo}): {respuesta.get('error', '')}")
        return None
    datos["token"] = respuesta["token"]
    guardar_claves(datos["token"], datos["par"], datos["central"])
    print(f"[REGISTRY] Token nuevo obtenido (caduca {respuesta.get('token_expira', '?')})")
    return datos["token"]


# Obtiene la clave pública de Central desde el Registry; si no responde, usa la última guardada.
def clave_central(datos):
    # La clave pública de Central se pide al Registry (canal HTTPS de confianza) cada vez que nos autenticamos, por si
    # Central la ha cambiado. Si el Registry no responde se usa la última guardada
    try:
        codigo, respuesta = llamar_registry("GET", "/central/clave_publica")
        if codigo == 200:
            nueva = rsa_cod.publica_de_json(respuesta["clave_publica"])
            if nueva != datos["central"]:
                guardar_claves(datos["token"], datos["par"], nueva)
                print("[SEGURIDAD] Clave pública de Central obtenida del Registry")
            return nueva
    except (ErrorRegistry, KeyError, rsa_cod.ErrorRSA):
        pass
    return datos["central"]


########## LADO CLIENTE: CENTRAL ##########

# Traduce la respuesta KO de Central en una acción: REINTENTAR (fallo temporal) o DENEGADA (registro rechazado).
def interpretar_denegacion(respuesta):
    # Respuesta KO#MOTIVO#texto de Central. Devuelve qué debe hacer el hilo de Central
    motivo = respuesta[1] if len(respuesta) > 1 else ""
    texto = respuesta[2] if len(respuesta) > 2 else motivo
    if motivo in ("DUPLICADA", "REGISTRY"):
        # DUPLICADA puede ser nuestra conexión anterior, que Central aún no ha dado por cerrada.
        # REGISTRY: Central no ha podido consultar al Registry en este momento.
        print(f"[AUTENTICACION] CENTRAL rechaza {WS_ID} por ahora ({texto})")
        return "REINTENTAR"
    print(f"[REGISTRO DENEGADO] CENTRAL rechaza el registro de {WS_ID}: {texto}")
    if motivo == "NO_REGISTRADA":
        print("   -> La estación no está registrada en el Registry (usa la opción 1 del menú)")
    elif motivo == "TOKEN_CADUCADO":
        print("   -> El token ha caducado: usa la opción 2 (se pedirá uno nuevo al Registry antes de autenticarse)")
    elif motivo == "TOKEN_INCORRECTO":
        print("   -> El token no es el de esta estación. Usa la opción 2; si no se arregla, hay que darla de baja en el Registry y registrarla de nuevo")
    elif motivo == "FIRMA":
        print("   -> Las claves RSA de esta estación no coinciden con las registradas (usa la opción 5 para renovarlas)")
    return "DENEGADA"


# Una sesión completa con Central: se conecta, se autentica con RSA + token y después envía el estado cada segundo (cifrado).
def sesion_central():
    # Una sesión completa con Central: conecta, se autentica y envía el estado cada segundo.
    # Devuelve por qué ha terminado: REINTENTAR (fallo de red), DENEGADA, REVOCADA, FIN, RENOVAR o BAJA
    global central_ok
    datos = cargar_claves()
    if datos is not None:
        pub_central = clave_central(datos)
        if pub_central is None:
            print("[AUTENTICACION] No se conoce la clave pública de Central (el Registry no responde o Central aún no la ha publicado)")
            return "REINTENTAR"
        # Antes de autenticarse se consigue un token vigente (los tokens caducan). Si no se puede, se prueba con el guardado
        token = renovar_token(datos) or datos["token"]
    else:
        # Sin claves la estación no puede demostrar quién es, pero se intenta igualmente: CENTRAL tiene que rechazarla
        print("[AUTENTICACION] Esta estación no tiene credenciales (no se ha registrado). Se intenta autenticar igualmente")
        pub_central = token = None
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.settimeout(TIMEOUT_CENTRAL)
    try:
        print(f"Conectando con CENTRAL en [{ADDR_CENTRAL}] ...")
        client.connect(ADDR_CENTRAL)
        print(f"Establecida conexión en [{ADDR_CENTRAL}]")
        client.settimeout(TIMEOUT_AUTENTICACION)

        # 1) Autenticación mutua con RSA. Mandamos un nonce (número aleatorio) y Central responde con otro y con su
        #    firma. Comprobamos esa firma con la clave pública de Central y entonces firmamos nosotros con la clave
        #    privada de la estación y le mandamos el token CIFRADO con la clave pública de Central. La clave privada
        #    y el token nunca viajan en claro.
        # paso 1: HELLO con nuestro nonce; Central contesta con el suyo y su firma
        nonce_m = seguridad_ws.nuevo_nonce()
        send(client, f"HELLO{SEP}{WS_ID}{SEP}{UBICACION}{SEP}{nonce_m}")
        respuesta = recibir(client).split(SEP)
        nonce_c = None
        if respuesta[0] == "CHALLENGE" and len(respuesta) >= 3:
            nonce_c = respuesta[1]
            if datos is None:
                send(client, f"PROOF{SEP}-{SEP}-")      # no tenemos nada que firmar: Central responderá KO#NO_REGISTRADA
            else:
                # si la firma no es de Central, no seguimos: nunca enviamos nuestra prueba a un impostor
                if not seguridad_ws.comprobar_central(pub_central, WS_ID, nonce_m, nonce_c, respuesta[2]):
                    print("[SEGURIDAD] La firma de quien responde NO es la de la Central auténtica. Conexión cancelada")
                    return "REINTENTAR"
                # paso 2: token cifrado con la pública de Central + firma con la clave privada de la estación
                token_cifrado = seguridad_ws.cifrar_token(pub_central, token)
                firma = seguridad_ws.firmar_prueba(datos["par"], WS_ID, nonce_m, nonce_c, token_cifrado)
                send(client, f"PROOF{SEP}{firma}{SEP}{token_cifrado}")
            respuesta = recibir(client).split(SEP)
        if respuesta[0] != "OK" or len(respuesta) < 3 or nonce_c is None or datos is None:
            return interpretar_denegacion(respuesta)
        # Central nos manda la clave simétrica cifrada con nuestra clave pública y firmada: solo la abre nuestra privada
        try:
            texto_clave = seguridad_ws.abrir_clave(datos["par"], pub_central, WS_ID, nonce_m, nonce_c,
                                                   respuesta[1], respuesta[2])
            clave.cargar(texto_clave)
        except ErrorSeguridad as e:
            print(f"[SEGURIDAD] {e}")
            return "DENEGADA"
        # clave de ESTA sesión con Central: todo lo que sigue por este socket va cifrado con ella (aunque Central la
        # revoque a mitad, el aviso de revocación todavía lo podremos leer)
        sesion = ClaveEstacion()
        sesion.cargar(texto_clave)
        print(f"WS {WS_ID} autenticada y registrada en CENTRAL. Clave de cifrado recibida")

        # Cuando la central valida que el WS está operativo,
        # podemos empezar a monitorizar el Engine
        autenticado.set()
        central_ok = True
        client.settimeout(TIMEOUT_CENTRAL)
        inicio_espera = time.time()     # desde cuando se espera al Engine
        ultimo_estado = None
        ilegible = False                # ¿llevamos mensajes de Central que no se pueden descifrar?

        # 2) Enviar el estado de la WS cada segundo (a central), CIFRADO con la clave simétrica
        while True:
            if salir_ev.is_set() or cerrar_sesion.is_set():
                try:
                    send(client, sesion.cifrar(FIN))    # nos despedimos de CENTRAL
                except OSError:
                    pass
                return "FIN" if salir_ev.is_set() else (motivo_cierre or "RENOVAR")

            estado = obtener_estado()
            # si el Engine no conecta en ESPERA_ENGINE segundos, se considera averiado (KO)
            if estado == WAIT and time.time() - inicio_espera > ESPERA_ENGINE:
                cambiar_estado(KO) # Monitor OK + Engine caído -> averiada
                estado = KO

            send(client, sesion.cifrar(f"STATUS{SEP}{WS_ID}{SEP}{estado}"))
            try:
                respuesta = sesion.descifrar(recibir(client)).split(SEP)   # respuesta de CENTRAL (si no llega en 5s -> timeout)
            except MensajeIlegible:
                # la respuesta de Central no se puede leer (clave distinta o mensaje alterado): se avisa y se sigue
                if not ilegible:
                    print(f"\n[ERROR] Mensajes con WM_Central no comprensibles ({WS_ID}). Se reintenta")
                    ilegible = True
                time.sleep(PERIODO)
                continue
            if ilegible:
                print("\n[INFO] Los mensajes con WM_Central vuelven a ser comprensibles")
                ilegible = False
            # Central ha borrado nuestra clave: dejamos de usarla y la estación queda fuera de servicio
            if respuesta[0] == "KO" and len(respuesta) > 1 and respuesta[1] == "REVOCADA":
                clave.cargar(None)             # el Engine se quedará sin clave en el siguiente HEALTH
                print("\n[SEGURIDAD] CENTRAL ha REVOCADO la clave de esta estación. Queda fuera de servicio.")
                print("            Usa la opción 2 del menú para autenticarte de nuevo y recibir una clave nueva")
                return "REVOCADA"
            if estado != ultimo_estado:         # solo se muestra cuando cambia, para no ensuciar el menú
                print(f"\n[SALUD {time.strftime('%H:%M:%S')}] Engine {WS_ID}: {estado} -> enviado a Central")
                ultimo_estado = estado
            time.sleep(PERIODO)

    # Cualquier fallo de red: el hilo esperará y volverá a intentarlo
    except (socket.timeout, ConnectionError, OSError, ValueError) as e:
        print(f"Imposible conectar con WM_Central: conexión perdida ({e})")
        return "REINTENTAR"
    finally:
        central_ok = False
        client.close()


# Hilo que repite sesiones con Central mientras se pida, con espera creciente entre reintentos si falla la red.
def hilo_central():
    # Repite sesiones con Central mientras se pida (forzar_auth). Si hay un fallo de red espera y reintenta
    # con espera creciente (1, 2, 4... hasta 10 s). Si Central deniega, revoca la clave o el operario cierra,
    # se queda esperando a que se vuelva a pedir desde el menú.
    espera = 1
    while not salir_ev.is_set():
        if not forzar_auth.wait(0.5):
            continue
        cerrar_sesion.clear()
        resultado = sesion_central()
        if resultado == "REINTENTAR":
            print(f"Reintento en {espera}s")
            salir_ev.wait(espera)
            espera = min(espera * 2, 10)
        else:
            espera = 1
            if resultado != "RENOVAR":      # RENOVAR: se vuelve a autenticar enseguida
                forzar_auth.clear()


########## MENÚ ##########

TEXTO_MENU = ("\n1) Registrarse en el Registry   2) Autenticarse en Central (clave nueva)   3) Darse de baja\n"
              "4) Ver estado   5) Renovar claves RSA   0) Salir")


# Opción 1 del menú: genera las claves RSA, da de alta la estación en el Registry y guarda token y claves.
def opcion_registrar():
    if cargar_claves():
        print("Esta estación ya tiene claves RSA guardadas. Usa la opción 2 para autenticarte")
        return
    print("Generando el par de claves RSA de la estación (2048 bits)...")
    par = rsa_cod.generar_par()
    try:
        codigo, datos = llamar_registry("POST", "/stations", {"id": WS_ID, "ubicacion": UBICACION,
                                        "clave_publica": rsa_cod.publica_a_json(rsa_cod.publica(par))})
    except ErrorRegistry as e:
        print(f"[REGISTRY] Error: {e}")
        return
    if codigo == 201:
        try:
            central = rsa_cod.publica_de_json(datos.get("clave_publica_central"))
        except rsa_cod.ErrorRSA:
            central = None                      # Central aún no la ha publicado: se pedirá al autenticarse
        guardar_claves(datos["token"], par, central)
        print(f"[REGISTRY] Alta correcta de {WS_ID}. Claves RSA guardadas (la privada no sale de aquí). "
              "Usa la opción 2 para autenticarte")
    elif codigo == 409:
        print(f"[REGISTRY] {WS_ID} ya estaba registrada y aquí no están sus claves. "
              "Hay que darla de baja en el Registry para poder registrarla de nuevo")
    else:
        print(f"[REGISTRY] Alta rechazada ({codigo}): {datos.get('error', '')}")


# Opción 2 del menú: pide al hilo de Central que se autentique (o lo haga de nuevo) para recibir una clave de cifrado nueva.
def opcion_autenticar():
    if not cargar_claves():
        print("Esta estación no tiene credenciales: se intenta autenticar igualmente y CENTRAL la rechazará si no está registrada (opción 1)")
    if central_ok:                       # ya hay sesión: se cierra y se abre otra
        global motivo_cierre
        motivo_cierre = "RENOVAR"
        cerrar_sesion.set()
    forzar_auth.set()
    print("Autenticando en Central...")


# Opción 3 del menú: da de baja la estación en el Registry y borra sus claves locales.
def opcion_baja():
    datos = cargar_claves()
    if not datos:
        print("Esta estación no tiene claves guardadas: no está registrada desde este Monitor")
        return
    if input(f"¿Dar de baja {WS_ID} en el Registry? (s/n): ").strip().lower() != "s":
        return
    if renovar_token(datos) is None:                   # no se ha podido conseguir un token vigente
        print("[REGISTRY] No se puede dar de baja sin un token vigente")
        return
    try:
        codigo, respuesta = llamar_registry("DELETE", f"/stations/{WS_ID}", token=datos["token"])
    except ErrorRegistry as e:
        print(f"[REGISTRY] Error: {e}")
        return
    if codigo == 200:
        global motivo_cierre
        borrar_claves()
        clave.cargar(None)
        motivo_cierre = "BAJA"
        cerrar_sesion.set()
        forzar_auth.clear()
        print(f"[REGISTRY] {WS_ID} dada de baja. Ya no podrá autenticarse")
    else:
        print(f"[REGISTRY] Baja rechazada ({codigo}): {respuesta.get('error', '')}")


# Opción 4 del menú: muestra si hay claves, si hay conexión con Central, si hay clave de cifrado y cómo está el Engine.
def opcion_estado():
    print(f"[ESTADO] Estación {WS_ID} ({UBICACION})")
    print(f"   Claves RSA guardadas:    {'sí' if cargar_claves() else 'no'}")
    print(f"   Conectada a Central:     {'sí' if central_ok else 'no'}")
    print(f"   Clave de cifrado:        {'sí' if clave.hay_clave() else 'no'}")
    print(f"   Engine:                  {obtener_estado()}")


# Opción 5 del menú: genera un par RSA nuevo, sube la clave pública al Registry y se autentica con él.
def opcion_renovar_claves():
    # Genera un par RSA nuevo, sube la clave pública al Registry (PUT) y se autentica de nuevo con él
    datos = cargar_claves()
    if not datos:
        print("Primero hay que registrarse (opción 1)")
        return
    if renovar_token(datos) is None:                   # no se ha podido conseguir un token vigente
        print("[REGISTRY] No se pueden renovar las claves sin un token vigente")
        return
    print("Generando un par de claves RSA nuevo (2048 bits)...")
    par = rsa_cod.generar_par()
    try:
        codigo, respuesta = llamar_registry("PUT", f"/stations/{WS_ID}", token=datos["token"],
                                            cuerpo={"clave_publica": rsa_cod.publica_a_json(rsa_cod.publica(par))})
    except ErrorRegistry as e:
        print(f"[REGISTRY] Error: {e}")
        return
    if codigo != 200:
        print(f"[REGISTRY] Renovación rechazada ({codigo}): {respuesta.get('error', '')}")
        return
    guardar_claves(datos["token"], par, datos["central"])
    print("[REGISTRY] Claves RSA renovadas. Se autentica de nuevo con ellas")
    opcion_autenticar()


# Bucle del menú del Monitor; si no hay teclado (Docker sin -it) lo desactiva y el Monitor sigue funcionando.
def menu():
    while True:
        try:
            print(TEXTO_MENU)
            op = input("> ").strip()
        except EOFError:
            # Docker sin -it: no hay teclado. El Monitor sigue funcionando sin menú
            print("[INFO] No hay terminal interactiva: menú desactivado")
            while not salir_ev.is_set():
                time.sleep(1)
            return
        if op == "1":
            opcion_registrar()
        elif op == "2":
            opcion_autenticar()
        elif op == "3":
            opcion_baja()
        elif op == "4":
            opcion_estado()
        elif op == "5":
            opcion_renovar_claves()
        elif op == "0":
            return
        else:
            print("Opción no válida")


######################### MAIN ##########################

print("****** WELCOME TO WM_WS_M: MONITOR DE LA WATERING STATION ****")

# Parametros:
# - Puerto para el engine
# - Ip y puerto de la central
# - ID de la WS
# - Ubicación de la estación (Opcional)
# - URL del Registry (Opcional: también se puede dar con la variable WM_REGISTRY_URL)
if len(sys.argv) in (5, 6, 7):
    PUERTO = int(sys.argv[1])
    ADDR_CENTRAL = (sys.argv[2], int(sys.argv[3]))
    WS_ID = sys.argv[4]
    UBICACION = sys.argv[5] if len(sys.argv) >= 6 else "UNKNOWN"
    REGISTRY_URL = sys.argv[6] if len(sys.argv) == 7 else os.environ.get("WM_REGISTRY_URL", "")

    if REGISTRY_URL and not REGISTRY_URL.startswith("https://"):
        print("[SEGURIDAD] AVISO: el Registry no usa HTTPS (solo es aceptable en pruebas locales)")

    # Hilo servidor (Engine) y hilo cliente de CENTRAL en segundo plano; el hilo principal atiende el menú
    threading.Thread(target=start_servidor, daemon=True).start()
    hilo = threading.Thread(target=hilo_central, daemon=True)
    hilo.start()

    # Al arrancar siempre se intenta autenticar (como en la Release 1). Con claves guardadas la sesión pide antes un token
    # nuevo, para que no caduque con la estación en uso. Sin claves, CENTRAL la rechazará: hay que registrarla (opción 1)
    if cargar_claves():
        print("Claves RSA encontradas: autenticando en Central...")
    else:
        print("Esta estación aún no tiene claves: usa la opción 1 del menú para registrarla")
    forzar_auth.set()

    try:
        menu()
    except KeyboardInterrupt:
        pass
    print("\n[FIN] Monitor detenido")
    salir_ev.set()                  # el hilo de Central se despide de CENTRAL (FIN) y termina
    hilo.join(timeout=3)

# Parametros mal introducidos
else:
    print("Oops!. Parece que algo falló. Necesito estos argumentos: <Puerto> <CentralIP> <CentralPuerto> <ID_WS> [Ubicacion] [RegistryURL]")
