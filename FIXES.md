# v3 — Correcciones respecto de Rabbit Enterprise v2

## Cambios funcionales

1. **Retry e idempotencia.** En v2 se marcaba el mensaje como procesado después de enviarlo a retry, pero conservaba el mismo ID: al volver de TTL se descartaba. Ahora la unidad de trabajo se identifica por ID y número de intento. El ID de transporte de cada retry es estable y distinto; el evento de negocio conserva su identidad original. Los eventos de timeline de retry también incluyen intento, no worker, en el ID.
2. **Inbox transaccional.** INSERT ... ON CONFLICT DO NOTHING RETURNING dentro de la misma transacción que las escrituras de negocio y outbox. Dos workers no pueden aplicar simultáneamente la misma entrega; PostgreSQL arbitra el conflicto. Si la transacción falla, el inbox también revierte.
3. **Outbox transaccional.** Pedido y publicaciones pendientes se escriben juntos. `outbox-relay` lee pendientes con FOR UPDATE SKIP LOCKED, publica con confirmación y mandatory, y registra published_at. Si muere tras publicar pero antes de confirmar en SQL, puede republicar: el inbox deduplica. No se promete exactly-once de extremo a extremo.
4. **ACK/NACK.** ACK al finalizar la transacción durable; si falla, NACK con requeue y espera de 1 segundo. JSON inválido, intento inválido o tipo inesperado se copia a invalid.messages.queue con motivo y cola de origen, con confirmación antes del ACK. Errores de conexión reinician el proceso mediante la política Compose.
5. **DLQ reales.** stock.dlq.queue y payment.dlq.queue se enlazan al exchange dlq.events, aparte de notification.failure.queue. Se conserva un evento terminal con etapa, error e información original. La notificación de fallo no vacía la DLQ. notification.audit.queue retiene eventos de notificación 24 horas y evita publicaciones sin destino.
6. **Arranque y durabilidad.** Topología común declarada completa por cada proceso, volumen RabbitMQ y hostname estable, schema-init y healthchecks. No depende de que un consumidor se arranque antes que el productor.
7. **Timeline y frontend.** IDs estables, deduplicación del consumidor y de SSE en UI, status_rank evita que eventos anteriores regresen el estado, historial reciente se recupera desde PostgreSQL al reiniciar, heartbeat SSE. Webhooks se consultan realmente al receptor (antes la UI mostraba eventos SSE como si fueran webhooks recibidos). API valida datos y UI muestra fallos HTTP.
8. **Infraestructura.** DNS SD de Prometheus, bind OTLP a todas las interfaces del contenedor, build argument para NEXT_PUBLIC_API_URL, puertos del host limitados a localhost, `.gitignore`, `.dockerignore`, `.env.example`, Next.js 15.5.29 (actualización por avisos de seguridad; https://nextjs.org/blog/november-2026-security-release). Se mantiene React 18 y el resto del stack original; se necesita probar build y revisar dependencias antes de un despliegue real.

## Semántica y limitaciones deliberadas

- La simulación de stock/pago conserva el comportamiento de v2: una bandera true falla en todos los intentos. No existe reserva de inventario ni cobro real.
- Entrega at-least-once con deduplicación de operaciones SQL, no exactly-once global. Un POST repetido por un cliente crea otro pedido; faltaría una clave de idempotencia HTTP.
- TTL fijo (4 s) y colas clásicas en un solo broker: el dead-lettering clásico no garantiza entrega sin pérdidas en todos los escenarios de caída. Para producción usar quorum queues con dead-lettering at-least-once correctamente configurado, alta disponibilidad, políticas y pruebas de fallos. Se conserva RabbitMQ 3.13 para compatibilidad didáctica; revisar soporte y migración antes de producción.
- Errores inesperados recuperables se reencolan indefinidamente con pausa; faltan límite de reentregas por fallo técnico, parking automático por error persistente y redrive auditado. Validación de envelope no equivale a validación completa de esquema de cada evento. La cola de inválidos puede recibir duplicados si se pierde un ACK.
- Relay único y FIFO aproximado por ID; un mensaje permanentemente no enrutable puede bloquear publicaciones posteriores. No se implementó limpieza de outbox ni escalado/particionado del relay. Se conserva historial para aprendizaje.
- Webhook HTTP sigue siendo best-effort después del commit/ACK; el receptor es en memoria. No hay garantía de entrega, autenticación, firma, replay ni outbox HTTP. SSE tiene historial reciente y deduplicación en UI, no protocolo completo de reanudación distribuida.
- El modelo conserva una base compartida por conveniencia. No hay Saga de compensación real, TLS, autenticación API, gestión profesional de secretos, trazas AMQP distribuidas, ni alertas completas. No publicar a Internet.
- No es una migración transparente de datos/mensajes v2: usar volúmenes nuevos. `schema-init` solo añade DDL compatible; las identidades y estados antiguos no se convierten automáticamente.

## Validación realizada al preparar el ZIP

- Cinco pruebas unitarias de lógica ejecutadas con Node 22: todas pasaron.
- Comprobación `node --check` de archivos JS no JSX y parseo de configuraciones YAML/JSON.
- No se dispuso de Docker ni de un broker/PostgreSQL en el entorno de revisión. No se ejecutó el build de Next.js ni la prueba de integración; deben realizarse localmente siguiendo README. No se certifica funcionamiento integral ni ausencia de vulnerabilidades.
