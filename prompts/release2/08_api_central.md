# API_Central

API REST en Node.js: rutas de consulta, recepción de alertas y comunicación con la Central por Kafka.

### Prompt 1

> este documento sirve para esto?

(Se adjuntó el PDF del tutorial de API REST de la asignatura.)

**Uso:** comprobar que el tutorial del profesor (Node.js con Express) sirve para hacer API_Central, y decidir hacerla en Node en lugar de en Python.

### Prompt 2

> damela por pasos y lo mas sencilla cumpliendo lo de la practica exclusivamente, no añadas cosas ni sugerencias y hazme una expliacion de cada cosa por que esta

**Uso:** API_Central construida por pasos (Express, productor y consumidor de Kafka, rutas GET para el Front y rutas de WM_W), con la explicación de cada parte.

### Prompt 3

> me salen errores y no se puede hacer mas sencillo cumpliendo con todo?

**Uso:** corrección de los errores de arranque y simplificación del código manteniendo solo lo que pide la práctica.

### Prompt 4

> ya hicimos el 1 y 2. Mira en todas las carpetas y dime donde tengo que modificar los mensajes o los modulos donde ponga localhost y dime porque api_central se ve asi. es porque central no esta desplegada y por eso no tiene datos?

(Se adjuntaron capturas de Railway.)

**Uso:** búsqueda de `localhost` en todo el repositorio (solo aparecía como valor por defecto de variables de entorno) y configuración de `KAFKA_ADDR` en Railway para que API_Central recibiera el estado de la Central.



