# Análisis del repositorio y reparto del trabajo

Revisión del repositorio de partida de la Release 1 y reparto de tareas entre las dos personas.

### Prompt 1

> puedes ver mi repositorio de github UA_SD? vamos a trabajar ahi a partir de ahora. Quiero que lo analices y me digas de forma estructurada lo bueno y lo malo que tiene (esta creado orientado a la practica 1)

**Uso:** informe del estado del repositorio de la Release 1 (puntos fuertes, riesgos y lo que faltaba para la Release 2). Sirvió para decidir el orden de trabajo.

### Prompt 2

> acabo de hacer el repo privado, revisa esta forma de repartir el trabajo

**Uso:** revisión del reparto de tareas entre las dos personas; se acordaron las interfaces entre módulos antes de programar en paralelo.

### Prompt 3

> que debo hacer yo de la practica? (soy la persona 1, dimelo de forma breve y simple)

**Uso:** lista de ficheros a crear y a modificar (Registry, seguridad en Central y en la estación, Monitor, Engine) y orden de trabajo.

### Prompt 4

> revisa de nuevo el enunciado de la practica 3 de SD, y verifica si lo que se encarga a la persona 1 tiene sentido y si realmente se debe hacer de esa forma. Se muy estricto, simple y breve, para que pueda entenderlo y ponerme en situacion.

(La "práctica 3" es la Release 2.)

**Uso:** contraste con el enunciado y la guía de corrección. Correcciones que se aplicaron: la autenticación se hace en Central (no en el Registry), Central comprueba el registro consultando al Registry, los datos de identificación no viajan en claro y todos los mensajes Central-WS (sockets y Kafka) van cifrados.
