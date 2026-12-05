# ==================================================================================================
# rsa_cod: RSA usando la librería "cryptography" (la parte difícil la hace la librería, ya probada y auditada)
#
# Qué es RSA (versión corta para explicarlo):
#   - Cada parte tiene un PAR de claves: una PÚBLICA que se puede dar a todo el mundo y una PRIVADA que no sale
#     nunca de su fichero.
#   - Lo que se cifra con la pública solo lo abre la privada          -> CONFIDENCIALIDAD
#   - Lo que se firma con la privada lo comprueba cualquiera con la pública -> AUTENTICIDAD
#
# Qué hace este fichero: es una capa fina sobre la librería con las mismas funciones que usa el resto del programa.
#   generar_par ........ crea un par RSA de 2048 bits
#   publica ............ saca la parte pública (lo único que se entrega a otros)
#   cifrar / descifrar . RSA-OAEP con SHA-256 (se usa para entregar la clave simétrica y el token)
#   firmar / verificar . RSA PKCS#1 v1.5 con SHA-256 (se usa para demostrar quién eres)
#   *_a_json / *_de_json  guardar y leer las claves en texto (ficheros y API del Registry)
#
# Las claves se guardan como números en hexadecimal: {"n", "e", "d"} (la privada incluye "d").
# Este fichero es IDÉNTICO en WM_Central/, WM_WS/ y WM_Registry/ (cada una se despliega por separado en Railway).
# ==================================================================================================

from functools import lru_cache

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

LONGITUD_CLAVE = 2048              # bits del módulo n
E_PUBLICO = 65537                  # exponente público habitual
_LONGITUD_HASH = 32                # SHA-256 = 32 bytes


class ErrorRSA(Exception):
    pass


# OAEP con SHA-256 para cifrar; PKCS#1 v1.5 con SHA-256 para firmar
_OAEP = padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None)


########## 1) CLAVES ##########

def generar_par(bits=LONGITUD_CLAVE):
    # Devuelve {"n", "e", "d"} (enteros). La parte pública es (n, e); la privada es d.
    if bits < 1024 or bits % 2:
        raise ErrorRSA("la longitud de la clave debe ser par y de al menos 1024 bits")
    nums = rsa.generate_private_key(public_exponent=E_PUBLICO, key_size=bits).private_numbers()
    return {"n": nums.public_numbers.n, "e": nums.public_numbers.e, "d": nums.d}


def publica(par):
    # Parte pública de un par de claves: es lo único que se entrega a otros
    return {"n": par["n"], "e": par["e"]}


# La librería necesita p y q para trabajar con la privada: se recuperan a partir de (n, e, d)
@lru_cache(maxsize=32)
def _privada(n, e, d):
    try:
        p, q = rsa.rsa_recover_prime_factors(n, e, d)
        return rsa.RSAPrivateNumbers(p, q, d, rsa.rsa_crt_dmp1(d, p), rsa.rsa_crt_dmq1(d, q),
                                     rsa.rsa_crt_iqmp(p, q), rsa.RSAPublicNumbers(e, n)).private_key()
    except ValueError:
        raise ErrorRSA("clave privada no válida")


@lru_cache(maxsize=32)
def _publica(n, e):
    try:
        return rsa.RSAPublicNumbers(e, n).public_key()
    except ValueError:
        raise ErrorRSA("clave pública no válida")


def _longitud(n):
    return (n.bit_length() + 7) // 8                 # bytes que ocupa el módulo


########## 2) FORMATO JSON (enteros grandes como texto hexadecimal) ##########

def publica_a_json(pub):
    return {"n": format(pub["n"], "x"), "e": format(pub["e"], "x")}


# Convierte una clave pública recibida como texto en números, comprobando que es razonable.
def publica_de_json(datos):
    try:
        n, e = int(datos["n"], 16), int(datos["e"], 16)
    except (KeyError, TypeError, ValueError):
        raise ErrorRSA("clave pública mal formada")
    if not 1024 <= n.bit_length() <= 4096 or n % 2 == 0 or e < 3 or e % 2 == 0 or e >= n:
        raise ErrorRSA("clave pública no válida")
    return {"n": n, "e": e}


def par_a_json(par):
    return {"n": format(par["n"], "x"), "e": format(par["e"], "x"), "d": format(par["d"], "x")}


# Lee un par guardado en texto y comprueba que la clave privada es coherente con la pública.
def par_de_json(datos):
    pub = publica_de_json(datos)
    try:
        d = int(datos["d"], 16)
    except (KeyError, TypeError, ValueError):
        raise ErrorRSA("clave privada mal formada")
    if not 1 < d < pub["n"]:
        raise ErrorRSA("clave privada no válida")
    par = {"n": pub["n"], "e": pub["e"], "d": d}
    _privada(par["n"], par["e"], par["d"])            # lanza ErrorRSA si (n, e, d) no es un par RSA válido
    return par


########## 3) CIFRADO (RSA-OAEP con SHA-256) ##########

def cifrar(pub, mensaje):
    # Cifra bytes con la clave PÚBLICA del destinatario. Máximo: tamaño de clave - 66 bytes (190 con 2048 bits)
    if len(mensaje) > _longitud(pub["n"]) - 2 * _LONGITUD_HASH - 2:
        raise ErrorRSA("mensaje demasiado largo para esta clave RSA")
    return _publica(pub["n"], pub["e"]).encrypt(mensaje, _OAEP)


def descifrar(par, cifrado):
    # Descifra con la clave PRIVADA. Cualquier problema da el mismo error, para no dar pistas a un atacante
    try:
        return _privada(par["n"], par["e"], par["d"]).decrypt(cifrado, _OAEP)
    except ValueError:
        raise ErrorRSA("no se puede descifrar (clave equivocada o mensaje alterado)")


########## 4) FIRMA (PKCS#1 v1.5 con SHA-256) ##########

def firmar(par, mensaje):
    # Firma con la clave PRIVADA: solo quien la tiene puede producir una firma que la pública acepte
    return _privada(par["n"], par["e"], par["d"]).sign(mensaje, padding.PKCS1v15(), hashes.SHA256())


def verificar(pub, mensaje, firma):
    # Comprueba con la clave PÚBLICA que la firma corresponde a ese mensaje. Devuelve True/False
    if len(firma) != _longitud(pub["n"]):
        return False
    try:
        _publica(pub["n"], pub["e"]).verify(firma, mensaje, padding.PKCS1v15(), hashes.SHA256())
        return True
    except InvalidSignature:
        return False
