# registro de auditoria de central 
# cada evento se gusrda en una linea con: fecha, accion, quien, origen y descripcion
#
# el fichero va junto a la base de datos (en railway, dentro del volumen /data),
# asi no se pierde al reiniciar. Se puede cambiar con la variable de entorno WM_AUDIT

import json
import os
import threading
import time

FICHERO = os.environ.get("WM_AUDIT") or os.path.join(
    os.path.dirname(os.environ.get("WM_DB", "wm_central.db")), "auditoria.log")

lock = threading.Lock() # varios hilos de central auditan a la vez

def auditar(accion, quien, origen, descripcion=""):
    evento = {"fecha": time.strftime("%Y-%m-%d %H:%M:%S"),
              "accion": accion,
              "quien": quien,
              "origen": origen,
              "descripcion": descripcion}
    linea = json.dumps(evento, ensure_ascii=False)
    with lock:
        try:
            with open(FICHERO, "a", encoding="utf-8") as f:
                f.write(linea + "\n")
        except OSError as e:
            # si no se puede escribir, central sigue funcionando: solo se avisa
            print(f"[AUDITORIA] No se puede escribir en {FICHERO} ({e})", flush=True)





