# Auditoría

Registro estructurado de eventos de la Central: fecha, quién y desde dónde, acción y descripción.

### Prompt 1

> en el codigo de central ya no se cubre esa parte?

**Uso:** revisión de qué eventos ya auditaba la Central (autenticaciones, revocación, clima) y cuáles faltaban (riegos, fugas, cambios de estado, bloqueos, desconexiones y errores). Se creó `auditoria.py` con la función `auditar(accion, quien, origen, descripcion)`, que escribe una línea JSON por evento en el volumen de la Central.


