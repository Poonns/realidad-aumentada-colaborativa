# Realidad Aumentada Colaborativa

RAC simula el intercambio asíncrono de posiciones entre clientes en una red local. Un servidor UDP paralelo distribuye cada posición a los vecinos del grupo y devuelve sus ACK al emisor. RAC Studio permite configurar una sesión, seguir sus métricas y explorar una muestra grabada del tráfico en 3D.

![RAC Studio reproduciendo una simulación grabada](docs/rac-studio.jpg)

## Ejecutar

Se necesita Python 3, Node.js 20.19+ en la rama 20 o 22.12+, y un navegador con WebGL 2. Para una simulación local, abre Docker con su motor Linux y Compose.

Desde la raíz del proyecto:

```bash
npm --prefix rac-studio ci --ignore-scripts
python3 -B rac-studio/studio.py images
npm --prefix rac-studio run studio
```

Abre [RAC Studio](http://127.0.0.1:5174/) y elige **Local**. Para empezar, usa **100 clientes, grupos de 50 y dos iteraciones**. El tamaño V incluye al propio cliente y N debe ser múltiplo de V.

Para una simulación distribuida, selecciona **Distribuido**, indica la IPv4 LAN del servidor y elige los equipos. Ejecuta en cada ordenador el comando que presenta Studio. Instala `rac-studio/requirements-resources.txt` en los generadores antes de empezar. [Manual de ejecución](docs/manual-de-ejecucion.pdf) · [Guía LAN](docs/ejecucion-distribuida.md)

## Vídeos y gráficas

| Recurso | Contenido |
| --- | --- |
| [Ejecución local](videos/01-ejecucion-local.mp4) | Guía de arranque y certificado del piloto local de 100 clientes. |
| [Ejecución distribuida](videos/02-ejecucion-distribuida.mp4) | Preparación en Studio y grabación histórica del registro, DATA y cierre de 130.000 clientes. |
| [Reproducción en Studio](videos/03-reproduccion-en-studio.mp4) | Grabación de la galaxia, enfoque de grupo y muestra de POSICION y ACK. |
| [Gráficas de la campaña](graficas/) · [ZIP](graficas/graficas.zip) | Latencia y throughput frente a N y V, con sus series CSV. |

El piloto local de esta entrega certificó 100 clientes, 200 iteraciones completas y 9.800 ACK únicos. Las gráficas reproducen las series entregadas en `graficas.zip`.

## Estructura

| Ruta | Contenido |
| --- | --- |
| `run.py` | Arranque de los generadores con Python nativo. |
| `server_run.py` | Arranque del servidor Linux en Docker. |
| `udp/` | Protocolo UDP, servidor, generadores, terminal y pruebas. |
| `rac-studio/` | Aplicación web local, coordinación, análisis y visor de sesiones. |
| `docs/` | [Arquitectura](docs/arquitectura.md), [protocolo](docs/protocolo.md), [laboratorio](docs/laboratorio.md) y manual. |
| `graficas/` y `videos/` | Resultados presentados y demostraciones. |

Las sesiones nuevas se guardan en `rac-runs/` o `rac-server-runs/`. Se pueden revisar desde **Historial** y gestionar en **Almacenamiento**.

## Pruebas

Desde la raíz del repositorio:

```bash
PYTHONPATH=udp python3 -B -m unittest discover -s udp/tests
PYTHONPATH=udp:rac-studio python3 -B -m unittest discover -s rac-studio
npm --prefix rac-studio test
```

Los casos de servidor paralelo requieren Linux y CPython 3.14 free-threaded con el GIL desactivado.
