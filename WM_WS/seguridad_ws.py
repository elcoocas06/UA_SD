# ==================================================================================================
# seguridad_ws: funciones de seguridad de la estación (las usan el Monitor y el Engine)
#
# 1) Autenticación del Monitor ante Central con RSA (ver rsa_cod.py):
#      cifrar_token(...)            -> cifra el token del Registry con la clave PÚBLICA de Central (el token nunca viaja en claro)
#      firmar_prueba(...)           -> firma, con la clave PRIVADA de la estación, el reto de Central
#      comprobar_central(...)       -> comprueba, con la clave PÚBLICA de Central (la da el Registry), que quien
#                                      nos habla es la Central auténtica
#      abrir_clave(...)             -> comprueba la firma de Central y abre, con nuestra clave privada, la clave
#                                      simétrica que nos envía cifrada
#    La clave privada no sale nunca de la estación. Lo que viaja por el socket son solo firmas y datos cifrados.
# 2) Cifrado simétrico de todo lo que sigue a la autenticación (Kafka del Engine y STATUS del Monitor):
#      ClaveEstacion                -> guarda la clave simétrica y cifra/descifra con ella
#
# GRUPOS DE FUNCIONES: AUTENTICACIÓN (RSA) -> nuevo_nonce, comprobar_central, cifrar_token, firmar_prueba, abrir_clave
#                      CLAVE SIMÉTRICA     -> clase ClaveEstacion (cargar, cifrar, descifrar...)
#
# Por qué dos cifrados: RSA (asimétrico) es lento y solo sirve para mensajes cortos, así que se usa únicamente
# para autenticarse y para recibir la clave. Los mensajes de Kafka se cifran con esa clave simétrica.
#
# Algoritmo simétrico: Fernet (librería "cryptography"). Es AES-128 en modo CBC con firma HMAC-SHA256:
# además de cifrar, detecta si el mensaje ha sido modificado. Se elige porque es estándar, está bien
# probado y es muy difícil usarlo mal (no hay que escoger modos ni vectores de inicialización).
# ==================================================================================================

import secrets                      # generar el nonce aleatorio de cada autenticación
import threading                    # Lock: varios hilos del Monitor/Engine usan la misma clave a la vez

from cryptography.fernet import Fernet, InvalidToken   # cifrado simétrico Fernet; InvalidToken = mensaje alterado o clave distinta

import rsa_cod                   # nuestro RSA: verificar a Central, firmar nuestra prueba y descifrar la clave


# Error propio de este módulo: clave no válida, mensaje que no se puede descifrar, firma incorrecta...
class ErrorSeguridad(Exception):
    """Cualquier fallo de seguridad: clave no válida, mensaje que no se puede descifrar, etc."""


# Mensaje que llega pero NO se puede leer (clave distinta o mensaje alterado): se muestra como incidencia de comunicación.
class MensajeIlegible(ErrorSeguridad):
    """Mensaje que no se puede descifrar (clave distinta o mensaje alterado)."""


########## AUTENTICACIÓN (RSA) ##########

# Textos que se firman. Deben ser IDÉNTICOS en seguridad.py (Central firma y comprueba lo mismo)
def _texto_central(ws_id, nonce_m, nonce_c):
    return f"CENTRAL|{ws_id}|{nonce_m}|{nonce_c}".encode()


# Texto que firma la estación en el PROOF (igual que en Central) para demostrar que tiene su clave privada.
# Incluye el token cifrado para que nadie pueda cambiarlo por el camino.
def _texto_estacion(ws_id, nonce_m, nonce_c, token_cifrado_hex):
    return f"ESTACION|{ws_id}|{nonce_m}|{nonce_c}|{token_cifrado_hex}".encode()


# Texto firmado por Central al entregar la clave cifrada; la estación lo reconstruye para comprobar la firma.
def _texto_clave(ws_id, nonce_m, nonce_c, clave_cifrada_hex):
    return f"CLAVE|{ws_id}|{nonce_m}|{nonce_c}|{clave_cifrada_hex}".encode()


# Genera un número aleatorio de un solo uso (nonce) para el HELLO: impide reutilizar un mensaje grabado.
def nuevo_nonce():
    return secrets.token_hex(16)                # número aleatorio de un solo uso (lo elegimos nosotros)


# Comprueba con la clave pública de Central que el CHALLENGE viene de la Central auténtica; devuelve True o False.
def comprobar_central(pub_central, ws_id, nonce_m, nonce_c, firma_hex):
    # Primer paso: ¿la firma del CHALLENGE es de la Central auténtica? Evita que alguien se haga pasar por ella
    # la firma llega en hexadecimal: si no lo es, es inválida
    try:
        firma = bytes.fromhex(firma_hex)
    except ValueError:
        return False
    return rsa_cod.verificar(pub_central, _texto_central(ws_id, nonce_m, nonce_c), firma)


# Cifra el token del Registry con la clave pública de Central (RSA-OAEP): solo la clave privada de Central lo abre.
def cifrar_token(pub_central, token):
    return rsa_cod.cifrar(pub_central, token.encode()).hex()


# Firma con la clave privada de la estación los datos de esta sesión: es el PROOF que demuestra quién es.
def firmar_prueba(par, ws_id, nonce_m, nonce_c, token_cifrado_hex):
    # Nuestra respuesta al reto: la firma solo la puede hacer quien tiene la clave privada de la estación.
    # El texto incluye los dos nonce, así que no sirve repetirla en otra sesión
    return rsa_cod.firmar(par, _texto_estacion(ws_id, nonce_m, nonce_c, token_cifrado_hex)).hex()


# Verifica la firma de Central y descifra con la clave privada la clave simétrica que nos entrega.
def abrir_clave(par, pub_central, ws_id, nonce_m, nonce_c, clave_cifrada_hex, firma_hex):
    # Central nos manda la clave simétrica cifrada con nuestra clave pública y firmada. Primero se comprueba la
    # firma (nadie la ha cambiado por el camino) y después se descifra con nuestra clave privada
    try:
        firma = bytes.fromhex(firma_hex)
        cifrada = bytes.fromhex(clave_cifrada_hex)
    except ValueError:
        raise ErrorSeguridad("la respuesta de Central no tiene el formato esperado")
    # se comprueba la firma ANTES de descifrar: si falla, la clave pudo ser cambiada por el camino
    if not rsa_cod.verificar(pub_central, _texto_clave(ws_id, nonce_m, nonce_c, clave_cifrada_hex), firma):
        raise ErrorSeguridad("la clave enviada por Central no lleva una firma válida (Central no autenticado "
                             "o respuesta alterada)")
    try:
        # solo nuestra clave privada puede abrir la clave simétrica (RSA-OAEP)
        return rsa_cod.descifrar(par, cifrada).decode()
    except (rsa_cod.ErrorRSA, UnicodeDecodeError):
        raise ErrorSeguridad("no se ha podido descifrar la clave enviada por Central "
                             "(¿se ha cambiado el par de claves RSA de la estación?)")


########## CLAVE SIMÉTRICA DE LA ESTACIÓN ##########

class ClaveEstacion:
    # Guarda la clave de la estación. Varios hilos la usan a la vez (hilo del Monitor, de órdenes, de riego...),
    # por eso todo el acceso va protegido con un cerrojo.

    def __init__(self):
        self._fernet = None
        self._texto = None
        self._alterada = False          # True mientras la clave está alterada a propósito (prueba de la guía de corrección)
        self._lock = threading.Lock()

    # Guarda la clave simétrica recibida (o la olvida si llega vacía, porque se ha revocado).
    def cargar(self, clave):
        # clave = texto de la clave, o None/"" para olvidarla (clave revocada)
        with self._lock:
            if not clave:
                self._fernet, self._texto = None, None
                return
            try:
                # Fernet falla si el formato no es una clave válida (32 bytes en base64)
                self._fernet = Fernet(clave.encode())      # comprueba que el formato es válido
            except (ValueError, TypeError):
                self._fernet, self._texto = None, None
                raise ErrorSeguridad("la clave recibida no tiene un formato válido")
            self._texto = clave

    # PRUEBA: cambia la clave SOLO en este extremo por otra distinta, como pide la guía de corrección ("un cambio en una
    # clave en solo uno de los extremos provoca una incidencia"). Mientras esté alterada se ignora la que manda el Monitor.
    # Devuelve True si queda alterada y False si se restaura (el Monitor volverá a dar la clave buena).
    def alternar_alteracion(self):
        with self._lock:
            self._alterada = not self._alterada
            if self._alterada:
                self._fernet, self._texto = Fernet(Fernet.generate_key()), None   # clave distinta de la de Central
            else:
                self._fernet, self._texto = None, None      # se olvida la clave falsa: la buena llega en el siguiente HEALTH
            return self._alterada

    # Indica si la clave está alterada a propósito (prueba).
    def alterada(self):
        with self._lock:
            return self._alterada

    # Indica si la estación tiene ahora una clave de cifrado válida.
    def hay_clave(self):
        with self._lock:
            return self._fernet is not None

    # Devuelve la clave en texto (para compararla o guardarla).
    def clave_texto(self):
        with self._lock:
            return self._texto

    # Cifra un mensaje con Fernet antes de enviarlo a Central; si no hay clave, lanza ErrorSeguridad.
    def cifrar(self, texto):
        with self._lock:
            if self._fernet is None:
                raise ErrorSeguridad("no hay clave de cifrado")
            return self._fernet.encrypt(texto.encode()).decode()

    # Descifra un mensaje de Central y detecta si ha sido alterado o si la clave no es la correcta.
    def descifrar(self, token):
        with self._lock:
            if self._fernet is None:
                raise ErrorSeguridad("no hay clave de cifrado")
            try:
                return self._fernet.decrypt(token.encode()).decode()
            except (InvalidToken, ValueError, TypeError):
                raise MensajeIlegible("mensaje que no se puede descifrar (clave distinta o mensaje alterado)")
