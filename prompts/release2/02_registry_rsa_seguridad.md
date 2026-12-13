# WM_Registry, RSA y seguridad

Diseño del Registry, autenticación con RSA y cifrado simétrico.

### Prompt 1

> como ves este registry?

**Uso:** revisión de `WM_Registry.py` (alta, baja y consulta por REST, tokens, HTTPS). Mejoras valoradas: guardar solo el hash del token, exigir `https://` y comprobar el registro en cada autenticación.

### Prompt 2

> que hace el RSA en el registry?

**Uso:** explicación sencilla de qué hace RSA: el Registry solo guarda y entrega claves públicas; la firma la hacen la estación y Central.

### Prompt 3

> una cosa, el caso es que para que uso el cifrado RSA, donde, y si habria otras opciones propuestas

**Uso:** explicación de dónde se usa RSA (autenticación mutua por firmas y entrega de la clave simétrica de cada estación) y por qué los mensajes de Kafka se cifran con Fernet y no con RSA.

### Prompt 4

> el codigo de seguridad.py es obligatorio? dime porque

**Uso:** aclaración de qué partes de `seguridad.py` exige el enunciado (autenticación con credenciales del Registry, clave única por estación, revocación, cifrado de todos los mensajes, incidencia por clave distinta) y cuáles son decisiones de diseño.

### Prompt 5

> quiero que cambies a RSA

**Uso:** sustituir la autenticación con HMAC por firmas RSA. Se acordó usar RSA para autenticar y para entregar la clave simétrica, y Fernet para el resto de mensajes.

### Prompt 6

> RSA manual es obligatorio? lo digo porque no se muy bien como va un RSA, entonces me gustaria tenerlo lo mas simple posible

**Uso:** aclarar que el enunciado no obliga a escribir el RSA a mano y valorar usar la librería `cryptography`. El módulo final es `rsa_cod.py`.

### Prompt 7

> el codigo WM Registry cumple con los requisitos del enunciado? se breve y estricturado con cada punto que pide

**Uso:** tabla de requisitos del enunciado frente al código del Registry (alta, baja, consulta, token, HTTPS) y huecos pendientes.

### Prompt 8

> en wm_central se tendria que poder dar de baja a una estacion? ten en cuenta los ficheros de la practica 2 (enunciado y rubrica)

**Uso:** contraste con el enunciado: la baja se hace en el Registry (`DELETE /stations/<id>`). Central solo comprueba que la estación sigue registrada al autenticarse y puede revocar sus claves.
