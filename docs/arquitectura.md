# Arquitectura de RAC

RAC simula clientes lógicos en UDP. El servidor corre en un proceso CPython 3.14 free-threaded sin GIL. Cada worker conserva su propio hilo, socket Linux con SO_REUSEPORT y event loop asyncio. El worker 0 coordina REGISTRO, INICIO y cierre. La ruta DATA utiliza las rutas publicadas tras el registro.

| Componente | Responsabilidad |
| --- | --- |
| `udp/server_parallel.py` | Servidor y workers UDP. |
| `udp/run_clients.py` y `udp/core/` | Generadores y clientes lógicos con identidad, ARQ y ACK únicos. |
| `udp/monitor/` | Control distribuido, preflight, TUI y transferencia de informes. |
| `udp/lab.py` | Manifiesto, Compose y certificación de las sesiones locales. |
| `rac-studio/` | Preparación, seguimiento, diagnóstico, gráficas y reproducción de sesiones. |
| `run.py` y `server_run.py` | Lanzadores de generadores nativos y servidor Docker. |

## Clases principales

```mermaid
---
config:
  look: classic
  theme: default
---
classDiagram
    direction LR
    class ParallelServer {
        <<servidor único>>
    }
    class Worker {
        <<hilo + asyncio + socket>>
    }
    class RegistrationServer {
        <<coordinador worker 0>>
    }
    class ClientGenerator {
        <<proceso generador>>
    }
    class SimulationClient {
        <<estado de un cliente>>
    }
    ParallelServer "1" *-- "W" Worker : gestiona
    Worker "1" *-- "0..1" RegistrationServer : solo worker 0
    ClientGenerator "1" *-- "N local" SimulationClient : ejecuta
    SimulationClient ..> Worker : datagramas UDP
```

*El servidor gestiona W workers y solo el worker 0 posee el coordinador de registro y cierre. Cada generador ejecuta sus clientes mediante asyncio; no crea un hilo por cliente. El estado común de control se reutiliza por herencia, sin abrir otro receptor.*

## Funcionamiento global

```mermaid
---
config:
  look: classic
  theme: default
  flowchart:
    wrappingWidth: 300
---
flowchart LR
    subgraph A["Preparación"]
        direction TB
        R["REGISTRO<br/>REGISTRO_ACK"] --> W["Worker 0<br/>identidad y rutas"]
        W --> S["Workers listos<br/>INICIO / INICIO_ACK"]
    end
    subgraph B["Simulación y cierre"]
        direction TB
        D["I iteraciones asíncronas<br/>POSICION y ACK vía servidor"] --> M["METRICAS<br/>METRICAS_ACK"]
        M --> F["GRUPO_FIN / GRUPO_FIN_ACK<br/>certificado y FIN de los G"]
    end
    A --> B
```

*Solo el worker 0 recibe durante el registro inicial. Después, el kernel Linux reparte los datagramas mediante SO_REUSEPORT directamente a los sockets de los workers, que reenvían POSICION y ACK sin una cola central DATA. Las iteraciones son independientes entre clientes; GRUPO_FIN nunca sustituye a METRICAS_ACK.*

## Multiplexación y batching UDP

En la configuración de Studio, cinco clientes lógicos comparten un socket de datos. Cada proceso generador tiene además un socket de control. El protocolo v2 entrega cada datagrama al cliente indicado por el token de destino. El tamaño del grupo es independiente de los sockets y los generadores.

```mermaid
flowchart TB
    subgraph G["Generador · un event loop"]
        C["Clientes lógicos y ARQ"] --> M["Multiplexor de sockets UDP"]
        M --> P["Empaquetador de ACK por socket"]
        U["Desempaquetado y entrega por token"] --> C
    end
    P --> K["Kernel Linux · SO_REUSEPORT"]
    subgraph S["Servidor único · seis workers"]
        W["Cada worker tiene su socket y event loop"]
        W --> D["Desempaquetado por worker"]
        D --> R["Validación y reenvío con rutas inmutables"]
        R --> B["Empaquetador local por destino físico"]
    end
    K --> W
    B --> U
```

Cada lote lleva hasta ocho mensajes y 1.200 bytes, con un plazo nominal de 500 µs. Los ACK mantienen su destino e iteración. El manifiesto reparte la ventana DATA global y los límites de solicitudes, registros y reintentos entre los generadores.

## Cierre y observación

REGISTRO continúa hasta confirmar todos los clientes o hasta que se solicite cancelar. DATA comienza después de la barrera de registro. El servidor certifica el cierre de grupos, la entrega de métricas y el resultado global. La certificación estricta exige N × I iteraciones y N × I × (V−1) ACK únicos.

La grabación de posiciones es optativa. El tráfico detallado es una muestra. Para combinar productores de distintos equipos, Studio proyecta sus marcas mediante la correlación de relojes y conserva la incertidumbre.

Consulta el [protocolo UDP](protocolo.md) y el [manual de ejecución](manual-de-ejecucion.pdf).
