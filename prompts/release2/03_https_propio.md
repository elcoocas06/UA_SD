# HTTPS propio en el Registry

Cambio del HTTPS de Railway por un HTTPS propio del Registry, con certificado autofirmado.

### Prompt 1

> Por cierto, entonces CERT y CLAVE_PRIVADA no se usan? tambien quiero que me digas de forma breve para que se usa cada libreria que he importado y revises si todas son necesarias

**Uso:** explicación de que `REGISTRY_CERT` y `REGISTRY_KEY` son opcionales (si existen las dos el Registry sirve HTTPS por sí mismo; en Railway el HTTPS lo aporta la plataforma) y revisión de cada `import` de `WM_Registry.py`.

### Prompt 2

> una cosa, el resgistry que uso, como implementa el https? que solo veo el http

**Uso:** explicación de que el Registry solo sirve HTTPS por sí mismo si recibe certificado y clave. En Railway, el proxy de la plataforma termina el HTTPS y reenvía HTTP al contenedor.

### Prompt 3

> el caso es que debo usar un https que implemente yo y no uno que me de railway, asi que dime como

**Uso:** plan para que el Registry cifre con su propio certificado: TCP Proxy de Railway (paso directo del tráfico, sin que lo cifre la plataforma), certificado autofirmado con el nombre del proxy y variables de entorno para el certificado y la clave.

### Prompt 4

> a ver, que no entiendo bien los problemas

**Uso:** explicación sencilla de los dos problemas de activar TLS en Railway: el dominio público dejaría de funcionar y la Central no reconocería un certificado autofirmado.

### Prompt 5

> que es tls? seria mejor usar tls antes que https?

**Uso:** diferencia entre TLS (capa de cifrado) y HTTPS (HTTP sobre TLS).

### Prompt 6

> antes de hacer ningun cambio, quiero que me explique de forma breve los cambios y como afectan al codigo actual

**Uso:** resumen de los cambios: siete líneas nuevas en `WM_Registry.py` y una modificada en `seguridad.py`. Sin las variables, el Registry sigue arrancando en HTTP.

### Prompt 7

> dime de forma esquematica y muy breve, como son ahora las comunicaciones en cuanto a seguridad, metodos que suan

**Uso:** tabla de cada canal (Registry, Monitor-Central, Monitor-Engine, Kafka) con el método de seguridad que usa.

### Prompt 8

> y como serian despues de hacer los cambios?

**Uso:** la misma tabla tras el cambio: solo los dos canales del Registry pasan a TLS con certificado propio.

### Prompt 9

> diferencia entre https y ssl

**Uso:** SSL es el nombre antiguo de TLS; HTTPS es HTTP dentro de TLS.

### Prompt 10

> estado actual del repositorio

**Uso:** comprobar que el commit "HTTPS propio implementado" está en `main` y que no hay ficheros `.pem` en el repositorio.
