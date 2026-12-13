# Front

Panel web que consulta a API_Central.

### Prompt 1

> vamos a hacer primero el front

**Uso:** estructura del Front: servidor Express que sirve la página y reenvía las peticiones a API_Central, `index.html` con las tablas y `app.js` que actualiza los datos cada segundo.

### Prompt 2

> esto no me sirve?

(Se adjuntó el código del panel web de WM_Central.)

**Uso:** reutilizar el estilo y los colores de estado del panel de la Central en el Front, para que los dos se vean igual.

### Prompt 3

> vamos a arreglar el front

**Uso:** añadir la columna "Autenticación" (autenticada, no autenticada, mensajes no comprensibles, claves revocadas) a partir de los campos `conectado`, `incidencia` y `revocada` que publica la Central, para cumplir lo que pide la guía de corrección sobre el registro y el token de cada estación.
