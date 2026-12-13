# Imágenes Docker y laboratorio

Construcción y subida de las imágenes a Docker Hub y comandos del laboratorio.

### Prompt 1

> quiero que me salga con docker ya que en la correccion se hace usando exclusivamente docker

**Uso:** Dockerfiles de WM_W, API_Central y Front, y red de Docker para que los contenedores se comuniquen por nombre en el portátil.

### Prompt 2

> pero lo quiero hacer sin parar la ejecucion que es como se hara en la correccion

**Uso:** pruebas de caída tirando un solo módulo (Ctrl+C, `docker kill` o Restart en Railway) y relanzándolo con el mismo comando, sin parar el resto del sistema.

### Prompt 3

> dime como desplegar todo como en el dia de la correccion

(Se adjuntaron capturas de Docker Hub y Docker Desktop.)

**Uso:** plan de despliegue en tres fases: preparar y subir las imágenes, comprobar la parte cloud en Railway y lanzar los módulos en los PC del laboratorio.

### Prompt 4

> dime si estan hechos todos los cambios necesarios para empezar el despliegue

(Se adjuntó el zip del repositorio.)

**Uso:** revisión del repositorio antes de desplegar: cambios pendientes en Central, comandos de laboratorio desactualizados (falta la URL del Registry, volúmenes y `--rm`) e imágenes antiguas en Docker Hub.

### Prompt 5

> hazlo con mi cuenta

**Uso:** construir y subir las imágenes `ws`, `fo` y `w` al repositorio de Docker Hub `javierr11/ua_sd`.

### Prompt 6

> cambialo en el paso 6 y generalo por pantalla y dime en que terminal lanzar las cosas como el dia de la correccion

**Uso:** nuevo `comandos_pruebas_watermanagement.txt` con las imágenes de `javierr11`, la URL del Registry en el Monitor, volúmenes por estación y el comando de WM_W.

### Prompt 7

> dimelo por partes. pc 1 y  los comandos de terminal y pc 2 y los comandos

**Uso:** comandos separados por ordenador según el enunciado: PC 1 con los operarios y WM_W, PC 2 con el Monitor y el Engine de cada estación, terminal por terminal.

### Prompt 8

> si hago las imagenes ahora y luego modifico por ejemplo algo del repo que no sea codigo como el comandos pruebas no pasa nada no?

**Uso:** aclarar qué ficheros entran en cada imagen (solo los que copia su Dockerfile) y cuándo hay que reconstruirlas, además del aviso de que cada push a `main` vuelve a desplegar Railway.
