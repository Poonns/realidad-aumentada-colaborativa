# Protocolo UDP de RAC

Contrato de `core/protocol.py` y de la implementación actual. El flujo es REGISTRO → confirmar N registros → INICIO → I iteraciones POSICION/ACK → METRICAS → comprobación y cierre. El transporte es UDP con ARQ, no TCP; no hay una barrera global entre iteraciones. La ejecución se describe en [arquitectura.md](arquitectura.md).

## Formato e identidad

Cada datagrama contiene un objeto JSON UTF-8 de hasta 8192 bytes. Un datagrama habitual lleva un mensaje lógico. El modo con batching admite también una envoltura con varios mensajes. El ejemplo corresponde a la versión 1 del modo `independent`.

```json
{"version":1,"sesion":"run-001","tipo":"ACK","origen":2,"grupo":1,"datos":{"destino":1,"iteracion":3}}
```

`sesion` identifica la simulación y `instancia` distingue cada arranque del servidor. Los identificadores admiten 1–64 caracteres ASCII alfanuméricos, guion y guion bajo. Cada generador dispone de ID, nonce de control, secuencia y SHA-256 del manifiesto; cada cliente tiene un token de registro estable.

N/V/I son positivos y N es múltiplo de V. V incluye al propio cliente; cada operación espera V−1 vecinos. El servidor asigna IDs según el orden real de registro y grupo `1 + (ID−1)//V`, sin afinidad por generador. El cliente acepta identidad y grupo solo al recibir REGISTRO_ACK válido. La telemetría utiliza ese grupo asignado, sin reconstruirlo por su cuenta.

Se rechazan datagramas truncados, JSON inválido, versión/tipo desconocidos, números no finitos y tipos incorrectos, incluido bool como entero. La validación de estado exige sesión, endpoint, identidad, grupo, destino, instancia e iteración correctos.

## Registro e inicio

| Mensaje | Datos y garantía |
|---|---|
| GENERADOR_HOLA / GENERADOR_HOLA_ACK | ID G, nonce, secuencia, SHA del manifiesto y N/V/I/N local; respuesta con instancia, endpoint observado y plazo restante de registro. |
| REGISTRO | Token, generador, N global, V e I. La confirmación añade el ID y la instancia recibidos. |
| REGISTRO_ACK | ID y grupo asignados, N/V/I, token e instancia. El recibo de confirmación añade `confirmado: true`. |
| INICIO / INICIO_ACK | Destino/token/instancia y confirmación del cliente registrado. |

El manifiesto valida IDs G únicos, suma exacta de N locales y coherencia de parámetros/presupuestos. Cada G crea solo N local, pero solicita registro usando N global. `(generador, token)` identifica una solicitud idempotente: repetirla conserva el ID y endpoint, sin consumir otro cupo.

Solo worker 0 recibe inicialmente. Con los N registros confirmados, publica rutas inmutables y espera readiness de todos los workers antes de INICIO. Después, cualquier worker puede contestar registros repetidos con la misma identidad. Worker 0 publica el instante del primer intento de INICIO antes de llamar a UDP. Cada receptor consulta la tabla sincronizada una vez por cliente activo y conserva la marca localmente. POSICION y las confirmaciones que requieren INICIO se rechazan si todavía falta esa autorización. Un vecino puede enviar ACK por una POSICION recibida antes de su propio INICIO. La opción `--start-publication broadcast` conserva la difusión anterior y su cuarentena acotada.

### Barrera global de confirmación

REGISTRO no tiene plazo global: la fase termina cuando el servidor ha recibido la confirmación de los N clientes, dure lo que dure. Cada intento conserva su RTO con backoff, y la tasa de registro, el subpresupuesto RETRY y la ventana de registro limitan el ritmo de envío, de modo que un registro largo no produce ráfagas. Un `ERROR` del servidor, un fallo de socket o la cancelación siguen deteniendo la fase. Si el registro deja de progresar, RAC Studio lo indica (clientes pendientes, sin asignar y tiempo sin progreso), pero no cancela la simulación: decide el usuario. El deadline administrativo del servidor y de cada generador (`--deadline`) acota DATA y el cierre y empieza a contar cuando REGISTRO se completa; en el generador, desde el primer INICIO aceptado. La espera de INICIO de un cliente que ya terminó su registro no tiene límite mientras el servidor no cierre REGISTRO para todos.

Solo para pruebas dirigidas se puede fijar un plazo con `registration_timeout` en el manifiesto (`python3 -m core.distributed_config --registration-timeout SEGUNDOS ...`). En ese caso `GENERADOR_HOLA_ACK` incluye el campo opcional `registro_restante`; sin plazo, el campo se omite. Los informes `generator.json` y `server.json` indican `registration.timeout_seconds: null` y `registration.global_timeout_disabled: true`.

1. `REGISTRO` solicita un ID y grupo. El servidor responde con `REGISTRO_ACK`. Un reintento conserva el mismo ID, grupo y endpoint para la pareja generador/token.
2. Tras validar el ACK, el cliente envía un `REGISTRO` de confirmación con `confirmacion: {cliente_id, instancia}`. El servidor comprueba la identidad, el grupo implícito y el endpoint original. Devuelve `REGISTRO_ACK` con `confirmado: true`. Los duplicados devuelven el mismo recibo. Cada token tiene su propia confirmación aunque cinco clientes compartan el socket.
3. El servidor publica las rutas cuando ha recibido las N confirmaciones. Abre los receptores restantes y envía `INICIO`. Si se pierde el recibo final de una confirmación, `INICIO` acredita que el servidor ya la recibió. Si vence el plazo con pendientes, la sesión queda incompleta y DATA no comienza.

Los dos pasos consumen la ventana y la tasa de registro y el presupuesto de solicitudes. Los reintentos consumen además el presupuesto de reintentos existente. Cada cliente deja de repetir un paso cuando recibe su respuesta válida. La renovación NAT sigue siendo un REGISTRO idempotente por flujo. El informe distingue sus envíos de los intentos necesarios para completar el registro. Usa la misma implementación en servidor y generadores. La ampliación afecta al control de registro, con los mensajes DATA v2 habituales.

## Una iteración

1. El cliente obtiene admisión y envía POSICION al servidor, con iteración y tres coordenadas finitas.
2. El servidor reenvía a sus V−1 vecinos del mismo grupo.
3. Cada vecino responde ACK al servidor, indicando destino e iteración.
4. El servidor reenvía el ACK al origen. No hay ACK directo entre clientes.
5. El cliente completa la operación al reunir exactamente los V−1 ACK únicos y mide RTT desde el envío inicial hasta el último ACK necesario.

El estado se conserva por operación y vecino. Un ACK duplicado o de otra iteración no incrementa el progreso de la operación actual. Una POSICION duplicada coherente recibe otro ACK, sin volver a contabilizar posición o latencia; una contradicción se rechaza. Con V=1 se envía la posición y se completa sin esperar vecinos inexistentes.

## ARQ y carga

Las confirmaciones se recuperan con retransmisiones limitadas, backoff exponencial y jitter. Las retransmisiones POSICION incluyen `pendientes` cuando se conocen los ACK recibidos, por lo que solo se reenvía a los vecinos que faltan. Un ACK parcial no reinicia indefinidamente el RTO ni permite saltarse el límite de intentos.

REQUEST y las ventanas limitan las operaciones ofrecidas; los reintentos consumen también REQUEST y el subpresupuesto RETRY. Un ACK que completa la operación mientras se espera admisión cancela el envío obsoleto. Los vecinos siguen respondiendo a posiciones tardías mientras se coordina la finalización.

Para REGISTRO, el perfil conserva 250 ms iniciales, un máximo de 2 s entre intentos y jitter de hasta el 20 %. REGISTRO no tiene plazo global (ver «Barrera global de confirmación»). Los otros intercambios conservan su política propia. En la campaña LAN de expiración, POSICION conserva un RTO de 2,5 s, como máximo una retransmisión y un plazo absoluto de 5 s.

## Métricas, grupos y cierre global

| Mensaje | Datos y garantía |
|---|---|
| METRICAS | Media RTT, I completadas y número exacto de ACK únicos. |
| METRICAS_ACK | Confirmación explícita con destino/token/instancia. |
| GRUPO_FIN / GRUPO_FIN_ACK | Cierre fiable después de las métricas e inicios de todos los miembros del grupo. |
| ESTADO_RUN / ESTADO_RUN_ACK | Consulta por G, nonce, secuencia, SHA e instancia; certificado cuando la simulación está completa. |
| GENERADOR_FIN / GENERADOR_FIN_ACK | Confirmación de fin de cada G después de validar el certificado y cerrar sus endpoints. |

Las métricas se retransmiten hasta recibir METRICAS_ACK. El servidor conserva una media por cliente: un duplicado igual recibe confirmación y uno contradictorio se rechaza. No acepta métricas que declaren iteraciones o ACK únicos incompletos.

**GRUPO_FIN nunca sustituye a METRICAS_ACK.** Si el cierre de grupo se adelanta, el cliente lo recuerda y retiene GRUPO_FIN_ACK hasta confirmar sus métricas; así el servidor sigue disponible para recuperar una confirmación perdida. El cierre de grupo y su ACK también son idempotentes y recuperables.

El certificado incluye sesión, instancia, SHA del manifiesto, N/V/I, éxito, N registros/inicios/métricas/cierres, N×I operaciones y N/V grupos completos. Cada generador lo valida antes de cerrar sus clientes y enviar FIN. El servidor exige FIN de los cinco G y conserva la retención terminal existente para contestar controles repetidos; el mero paso del tiempo no demuestra éxito.

No se necesita que los generadores lean un JSON local del servidor: el certificado viaja por el mismo servicio UDP. Los JSON locales permiten análisis y certificación del laboratorio.

## Integridad y errores

La validación exige todos los registros, inicios, iteraciones, ACK únicos, métricas confirmadas, grupos y generadores finalizados. También comprueba configuración, identidad/instancia, arquitectura multihilo, cierres de endpoints, exit codes y ausencia de errores de protocolo/socket/fallos.

Un resultado recuperado por ARQ puede ser correcto y sus reintentos se informan. Un timeout no demuestra por sí solo pérdida física; puede corresponder a planificación o respuesta tardía. Drops del kernel, duplicados, omisiones visuales y ACK resumidos son conceptos separados.

Si falta un cliente, una métrica o una confirmación permanente, S/G exportan contadores y diagnósticos de IDs pendientes. Los estados running/finalizing/incomplete/cancelled y las ejecuciones abortadas no se presentan como referencias válidas de rendimiento. Los informes se escriben mediante temporal y reemplazo atómico.

## Formato v2 para clientes multiplexados

El manifiesto selecciona el modo para toda la sesión. Los manifiestos históricos y los nuevos con modo `independent` conservan el JSON v1 y su SHA-256 canónico. El modo `multiplexed` añade al manifiesto `client_mode` y `clients_per_socket` y exige `version: 2` en todos los mensajes de la sesión, incluido el control de generadores. `GENERADOR_HOLA` verifica el digest de ese manifiesto. Los ejecutables antiguos solo admiten v1 y cada sesión usa una única versión.

| Fase | Demultiplexación y validación en v2 |
|---|---|
| REGISTRO | `(generador, token)` conserva la identidad idempotente. Varios tokens de un mismo generador pueden compartir un endpoint `IP:puerto` hasta `clients_per_socket`. Otro generador no puede ocupar ese endpoint. Un mismo token no cambia de endpoint. |
| REGISTRO_ACK e INICIO | Conservan token, identidad, grupo e instancia en el formato actual. El receptor selecciona al cliente por token. INICIO requiere que se hayan confirmado todos los registros. |
| POSICION y ACK hacia S | Cada mensaje lógico incluye el token del emisor lógico. El servidor verifica origen, grupo, token y endpoint registrado. El ACK lleva destino e iteración. Los envíos selectivos conservan `pendientes`. |
| POSICION y ACK hacia G | Cada copia incluye `destino` y `token_destino` del receptor. El servidor retira el token del emisor y, en el reenvío de POSICION, la lista completa de pendientes. El socket entrega la copia al cliente indicado, que también valida destino y grupo. |
| INICIO_ACK, METRICAS y GRUPO_FIN_ACK | Requieren el token del emisor. El registro, las métricas y el cierre del servidor siguen siendo por ID lógico. |
| METRICAS_ACK y GRUPO_FIN | Selección por token; el cliente confirma el cierre después de recibir ambas señales. |

La copia de POSICION incluye el token de destino para entregarla al cliente lógico correcto. El cliente mantiene un conjunto de ACK únicos por iteración y vecino. El servidor acepta métricas solo cuando cada cliente declara I iteraciones y `I × (V−1)` ACK únicos. Con I=5 se esperan 120 para V=25, 245 para V=50 y 495 para V=100. Los tokens distinguen clientes dentro de la sesión. Los clientes alojados en un mismo proceso comparten el dominio de confianza de ese generador.

V2 conserva una copia de POSICION por vecino y ACK individual. El servidor codifica cada copia v2 al incluir su destinatario. En v1 conserva el reenvío de los bytes originales.


## Batching opcional en v2

El modo `multiplexed-batched` conserva la identidad y los mensajes v2 de `multiplexed`. Añade `batch` al manifiesto y sus tres parámetros al SHA-256 negociado. Todos los participantes de la sesión necesitan un ejecutable que acepte ese modo. Los manifiestos y formatos de `independent` y `multiplexed` siguen siendo válidos.

Un lote contiene exactamente `version`, `sesion` y `lote`. Este ejemplo muestra dos ACK de generador a servidor.

```json
{
  "version": 2,
  "sesion": "run-001",
  "lote": [
    {"version":2,"sesion":"run-001","tipo":"ACK","origen":2,"grupo":1,"datos":{"destino":1,"iteracion":3,"token":"c2"}},
    {"version":2,"sesion":"run-001","tipo":"ACK","origen":5,"grupo":1,"datos":{"destino":6,"iteracion":2,"token":"c5"}}
  ]
}
```

Cada fila es un POSICION o ACK v2 completo de la misma sesión. Un datagrama truncado, una envoltura inválida o una fila malformada rechazan el lote entero antes de su entrega. Tras validar el formato, se procesa cada fila en el orden recibido y se exige su propia autorización de endpoint, ID, grupo, token y destino. Un fallo de autorización afecta a esa fila. El protocolo admite que datagramas de distintos sockets o workers lleguen fuera de orden.

Por defecto se vacía al llegar a 8 mensajes, superar 1.200 bytes de carga UDP al añadir otro mensaje, o vencer un plazo nominal de 500 µs. El event loop ejecuta el vaciado cuando recupera el control; el plazo no es una garantía de tiempo real. Cada empaquetador retiene como máximo 256 destinos y vacía el más antiguo si alcanza el límite. Un único mensaje pendiente sale con su formato habitual. Si un mensaje individual no cabe en la envoltura, sale por la vía individual y se cuenta como `oversize_single_tx`. El límite pretende evitar fragmentación de los lotes en Docker Ethernet con MTU 1.500; en otras redes depende de la MTU del camino.

En el generador se agrupan ACK iniciales por socket de datos y se envían inmediatamente las posiciones, los ACK de posiciones repetidas y el control. Cada worker agrupa por endpoint los reenvíos de POSICION inicial y ACK. Las posiciones selectivas y el control se envían inmediatamente. Una pérdida física de lote puede perder varios mensajes. El destinatario conserva sus ACK únicos y el ARQ retransmite las posiciones pendientes por cliente y vecino. El cierre sigue exigiendo `N × I × (V−1)` ACK únicos de los clientes lógicos.


Si la lista selectiva supera 1.472 bytes de carga UDP en IPv4, el generador v2 usa una POSICION sin lista para su único reintento. El servidor aplica el fan-out al grupo completo. El originador conserva los ACK ya aceptados y descarta duplicados para el recuento.
