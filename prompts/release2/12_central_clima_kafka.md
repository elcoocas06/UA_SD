# Cambios en WM_Central: clima, correcciones de la Release 1 y particiones de Kafka

Cambios en la Central (alertas de clima, estado para API_Central) y correcciones que pidió el profesor de la Release 1, incluida la escalabilidad de Kafka.

### Prompt 1

> vamos con central

**Uso:** cambios en `WM_Central.py` para el clima: topics `wm_central_state` y `wm_weather`, campo `alerta_clima` en cada estación, función `tratar_clima` (BLOCK si no riega, BLOCK al terminar el riego si riega, ACTIVATE al cancelar) y publicación del estado cada segundo.

### Prompt 2

> vamos a solucionar los errores paso a paso

(Se adjuntó la captura con las correcciones del profesor de la Release 1.)

**Uso:** resolver uno a uno los fallos de la Release 1: botón para parar el riego desde la Central, recuperación de un riego en curso cuando la Central se reinicia, guardado de un END que llega sin riego abierto y que al FO solo le llegue el resultado final.

### Prompt 3

> explicame el punto 2 porque es necesario poner particiones para la escalabilidad

**Uso:** explicación de las particiones como unidad de reparto del trabajo en Kafka, de por qué con una sola no se puede escalar y de la clave del mensaje para mantener el orden de cada estación.

### Prompt 4

> cuantas particiones deberiamos hacer? o que es aconsejable y porque

**Uso:** decisión de usar 3 particiones en los topics de estaciones y operarios y 1 en los de estado y clima, con la justificación para la memoria.

### Prompt 5

> vale y si ponemos 3 particiones que tenemos que modificar de la practica

**Uso:** lista de cambios: `KAFKA_NUM_PARTITIONS` en Kafka, diccionario `PARTICIONES` y `crear_topics` en la Central, y clave del mensaje en la Central, el Engine y el FO.

