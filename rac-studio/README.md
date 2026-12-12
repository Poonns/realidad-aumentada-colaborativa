# RAC Studio

RAC Studio permite preparar y supervisar una simulación local o distribuida, consultar métricas e inspeccionar una grabación 3D. Su interfaz se compila con Vite y Three.js. El servicio local administra Compose y sirve la interfaz en loopback.

## Arranque

Desde la raíz, instala las dependencias, construye las imágenes para el modo local y abre Studio.

```bash
npm --prefix rac-studio ci --ignore-scripts
python3 -B rac-studio/studio.py images
npm --prefix rac-studio run studio
```

Abre [RAC Studio](http://127.0.0.1:5174/). En Windows, puedes compilar con `npm --prefix rac-studio run build` y arrancar mediante `py -3 -B rac-studio/studio.py serve`. Para ejecutar el modo Local, Docker debe estar abierto con su motor Linux.

## Captura y resultados

Activa **Grabar para reproducir** si quieres conservar las posiciones y una muestra del tráfico. El visor utiliza las confirmaciones registradas para mover a cada cliente. **Grupo** acerca los clientes del grupo, **Gráficas** muestra los resultados y **Recursos** separa las mediciones de cada equipo. La captura detallada es parcial y una grabación distribuida puede tener eventos cuyo orden relativo sea incierto.

Las nuevas ejecuciones crean datos en `rac-runs/` o `rac-server-runs/`. **Historial** permite consultarlos y **Almacenamiento** permite gestionarlos. El **Banco de saturación** muestra la proporción de iteraciones expiradas sobre iniciadas. Las operaciones sin resolución quedan identificadas por separado.

- [Manual de ejecución](../docs/manual-de-ejecucion.pdf)
- [Ejecución distribuida](../docs/ejecucion-distribuida.md)
- [Banco de pruebas con seis equipos](../docs/laboratorio.md)
