# Cada 4 segundos consulta en openweather el clima de la ciudad de cada estación y:
# - informa del clima a api_central (PUT /weather/ws_id)
# - avisa de una alerta (POST /alerts)
# - avisa de que la alerta se cancela (DELETE /alerts/ws_id)
# La API key se lee del fichero config/api_key.txt en cada ciclo (se puede cambiar sin reiniciar)

import json
import os
import sys
import threading
import time
import requests
import getpass # pedir la api key 

url_openweather = "https://api.openweathermap.org/data/2.5/weather"
periodo = 4
timeout_http = 5 
api_key = None
api_key_anterior = None # para avisar cunado la clave del fichero cambia
api_central = None
fichero_ciudades = "localizacion/ciudades.json"
fichero_api_key = "config/api_key.txt"

lock = threading.Lock() 
ultimo_clima = {}
estado = {}     # motivo de la alerta ya notificada
api_ok = True   # para mostrar la caida de api_central una sola vez


### OPENWEATHER ###

def consultar_clima(ciudad):
    # devuelve temperatura
    r = requests.get(url_openweather, params={"q": ciudad, "appid": api_key, "units": "metric"}, timeout=timeout_http)

    if r.status_code == 401:
        raise ValueError("API key no válida")
    if r.status_code == 404:
        raise ValueError(f"ciudad no encontrada: {ciudad}")
    r.raise_for_status()
    datos = r.json()
    return datos["main"]["temp"]

def evaluar(temp):
    # devuelve el motivo de la alerta o none si se puede regar
    if temp < 0:
        return "helada"
    return None


### ciudades ###

def leer_ciudades():
    with lock:
        with open(fichero_ciudades, encoding="utf-8") as f:
            return json.load(f)

def guardar_ciudades(ciudades):
    # se escribe primero un fichero temporal y luego se renombra 
    with lock:
        tmp = fichero_ciudades + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(ciudades, f, indent=2, ensure_ascii=False)
        os.replace(tmp, fichero_ciudades)


### api_central ###

def llamar_api(metodo, ruta, datos = None):
    # hace la peticion y devuelve el codigo http, o none si api_central no responde
    global api_ok
    try:
        r = requests.request(metodo, f"{api_central}{ruta}", json=datos, timeout=timeout_http)
        
        if not api_ok:
            print("[API_CENTRAL] Conexion reestablecida")
            api_ok = True
        return r.status_code
    except requests.RequestException:
        if api_ok:
            print("[ERROR] API_Central no responde.")
            api_ok = False
        return None

def notificar_alerta(ws_id, motivo, temp, ciudad):
    codigo = llamar_api("POST", "/alerts", {"ws_id" : ws_id, "motivo" : motivo, "temp" : temp, "ciudad": ciudad})
    return codigo in (200,201,202)

def notificar_cancelacion(ws_id):
    return llamar_api("DELETE", f"/alerts/{ws_id}") in (200,202, 204, 404)

def informar_clima(ws_id, datos):
    llamar_api("PUT", f"/weather/{ws_id}", datos) # si falla se repite en 4 segundos


### ciclo de consulta ###

def leer_api_key():
    # la api se lee del fichero en cada ciclo. Si se edita el cambio se aplica sin reiniciar
    global api_key, api_key_anterior
    with open(fichero_api_key, encoding="utf-8") as f:
        api_key = f.read().strip()
    if api_key_anterior is not None and api_key != api_key_anterior:
        print("[INFO] La API key del fichero ha cambiado. Se usa desde este ciclo")
    api_key_anterior = api_key

def ciclo():
    try:
        leer_api_key()
    except OSError as e:
        print(f"[ERROR] No se puede leer la API key de {fichero_api_key} ({e}). Se reintenta en el siguiente ciclo")
        return
    try:
        ciudades = leer_ciudades()
    except (OSError, ValueError) as e:
        print(f"[ERROR] No se puede leer {fichero_ciudades} ({e}). Se reintenta en el siguiente ciclo")
        return
    
    cache = {} # si dos ws estan en la misma ciuadd, se consulta solo una vez
    
    for ws_id, ciudad in ciudades.items():
        if ciudad not in cache:
            try:
                cache[ciudad] = consultar_clima(ciudad)
            except (requests.RequestException):
                cache[ciudad] = "conexion con OpenWeather no disponible"
            except ValueError as e:
                cache[ciudad] = str(e)

        temp = cache[ciudad]
        
        if isinstance(temp, str):
            texto_clima = f"{ciudad}: imposible acceder al clima ({temp})"
            if ultimo_clima.get(ws_id) != texto_clima:
                print(f"[ERROR] {ws_id} | {texto_clima}")
                ultimo_clima[ws_id] = texto_clima
            informar_clima(ws_id, {"ciudad": ciudad, "error": f"Imposible acceder al clima. ({temp})"})
            continue

        motivo = evaluar(temp)

        texto_clima = f"{ciudad}: {temp:.0f} C{' -> ALERTA (' + motivo + ')' if motivo else ''}"
        if ultimo_clima.get(ws_id) != texto_clima:
            print(f"[CLIMA] {ws_id} | {texto_clima}")
            ultimo_clima[ws_id] = texto_clima
        informar_clima(ws_id, {"ciudad": ciudad, "temp": temp, "alerta": motivo})

        # solo se avisa a api central cuando la situacion cambia
        anterior = estado.get(ws_id)
        if motivo == anterior:
            continue 
        if motivo:
            ok = notificar_alerta(ws_id, motivo, temp, ciudad)
            texto = f"[ALERTA] {ws_id}: {motivo} ({temp:.1f} C en {ciudad})"
        else:
            ok = notificar_cancelacion(ws_id)
            texto = f"[ALERTA CANCELADA] {ws_id}: el clima vuelve a ser favorable en {ciudad}"
        if ok:
            estado[ws_id] = motivo  # solo se apunta si api central lo ha recibido
            print(texto + ". Notificado a API_Central")


### hilo consultas ###

def hilo_consulta():
    siguiente = time.time()
    while True:
        ciclo()
        siguiente += periodo
        time.sleep(max(0,siguiente-time.time()))


### menu ###

def menu():
    global api_key
    while True:
        print("\n1) Ver ciudades  2) Cambiar/añadir ciudad de una WS  3) Quitar WS  4) Ver alertas  5) Cambiar API key")
        op = input("").strip()
        if op == "1":
            for ws_id, ciudad in leer_ciudades().items():
                print(f" {ws_id}: {ciudad}")
        elif op == "2":
            ws_id = input("ID de la ws: ").strip()
            ciudad = input("Ciudad: ").strip()
            if ws_id and ciudad:
                ciudades = leer_ciudades()
                ciudades[ws_id] = ciudad
                guardar_ciudades(ciudades)
                print(f"[CIUDADES] {ws_id} -> {ciudad}. Se aplica en el siguiente ciclo")
        elif op == "3":
            ws_id = input("ID de la WS: ").strip()
            ciudades = leer_ciudades()
            if ciudades.pop(ws_id, None) is not None:
                guardar_ciudades(ciudades)
                if estado.get(ws_id):
                    notificar_cancelacion(ws_id)
                estado.pop(ws_id, None)
                print(f"[CIUDADES] {ws_id} eliminada")
            else:
                print(f"[CIUDADES] {ws_id} no estaba en el fichero")
        elif op == "4":
            activas = {w: m for w, m in estado.items() if m}
            print("  Sin alertas" if not activas else
                  "\n".join(f"  {w}: {m}" for w, m in activas.items()))
        elif op == "5":
            nueva = getpass.getpass("Nueva API key de Openweather: ").strip()
            if nueva:
                api_key = nueva
                print("[INFO] API key cambiada. Se usa en el siguiente ciclo")
        else:
            print("Opción no válida")


### main ### 

print(" OFICINA METEREOLÓGICA ")
if len(sys.argv) not in (2,3):
    print("Argumentos necesarios: <URL_API_Central> [fichero_ciudades]")
    sys.exit(1)
api_central = sys.argv[1].rstrip("/")
if len(sys.argv) == 3:
    fichero_ciudades = sys.argv[2]

print(f"[INFO] API_Central: {api_central} | ciudades: {fichero_ciudades} | consulta cada {periodo} s")

# hilo en segundo plano que termina solo cuando acaba el programa
threading.Thread(target=hilo_consulta, daemon=True).start()

try:
    menu()
except KeyboardInterrupt:
    print("\n[FIN] WM_W detenido")
