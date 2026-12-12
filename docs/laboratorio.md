# Laboratorio RAC con seis ordenadores

## Equipos y funciones

| Puesto | Equipo | Sistema y función |
| --- | --- | --- |
| PC1 | MacBook Pro M4 Pro, 24 GB | macOS. Studio y generador nativo. |
| PC2 | ASUS X515EA, i7-1165G7, 4 núcleos y 8 hilos, 24 GB | Ubuntu 24.04. Generador nativo. |
| PC3 | GIGABYTE G5 KF, i5-12500H, 16 GB | Windows 11 Pro. Generador nativo. |
| PC4 | Acer Nitro ANV15-52, i5-13420H, 16 GB | Windows 11 Home. Generador nativo. |
| PC5 | Ryzen 7 5825U, 8 núcleos y 16 hilos, 16 GB | Windows 11. Generador nativo. |
| Servidor | i9-9900K, 8 núcleos y 16 hilos, 32 GB | Linux, Docker Engine, enlace Ethernet previsto de 1 Gbps. |

Un puesto es un equipo físico. Puede alojar 1, 2, 4 u 8 procesos.
Cada proceso multiplexa cinco clientes por socket de datos y reserva
otro socket de control. El servidor asigna los IDs globales al
registrar. Los grupos se forman en el espacio global de IDs y pueden
contener vecinos de varios puestos.

## Preparación una vez por ordenador

En los seis ordenadores, ejecuta desde la raíz de la misma revisión de
RAC. Comprueba con `git rev-parse HEAD`. Studio verifica ese SHA,
la huella de los archivos Python de ejecución y la versión de
protocolo. El control y el colector también cotejan el manifiesto y
su SHA-256. Los saltos de línea de Git en Windows se normalizan para
la huella.

Clona la misma rama `main` del repositorio de entrega en cada equipo y compara el SHA con `git rev-parse HEAD`.

En macOS y Ubuntu:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r rac-studio/requirements-resources.txt
```

En Windows 11, PowerShell:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r rac-studio/requirements-resources.txt
```

Si la política local impide ejecutar scripts de PowerShell, conserva
esa política. Sustituye el primer `python` de cada comando generado por
`.\.venv\Scripts\python.exe`. En el servidor Linux basta un Python 3
para el lanzador y el CLI de Docker. El contenedor proporciona el
CPython free-threaded; los generadores son nativos.

En PC1, con Node compatible con `rac-studio/package.json`:

```bash
npm --prefix rac-studio ci
npm --prefix rac-studio run build
.venv/bin/python -B rac-studio/studio.py serve
```

Abre `http://127.0.0.1:5174/`.

## Checklist de preflight

1. Conecta los seis equipos por Ethernet. Identifica la IPv4 actual de
   la tarjeta correcta. Una VPN puede seleccionar otra interfaz para
   el colector. Comprueba la ruta si Studio no encuentra una IPv4 LAN.
   En Linux usa `ip -br -4 addr`; en macOS,
   `networksetup -listallhardwareports` e `ipconfig getifaddr INTERFAZ`;
   en Windows, `Get-NetIPConfiguration`. Comprueba la ruta y la velocidad
   negociada de esa interfaz. Desconecta aplicaciones del laboratorio
   que sigan ejecutando pruebas por otra interfaz.
2. En el servidor comprueba `docker info` y `docker ps`. Ejecuta el
   diagnóstico desde la raíz, introduciendo la IP real y N del nivel:

   ```bash
   read -r -p 'IPv4 Ethernet del servidor: ' RAC_HOST
   python3 -B server_run.py --host "$RAC_HOST" --clients 1000 --workers 6 --preflight
   ```

   El diagnóstico comprueba que los puertos locales TCP 8766 y UDP 8888
   admiten bind, construye la imagen desde el código actual y ejecuta
   una sonda Linux aislada. Lee `cpu.max`, afinidad y memoria de los
   cgroups v2 visibles. Con seis workers se requieren seis CPU lógicas
   efectivas **dentro del contenedor**; repite para ocho antes de E.
   Verifica `free_threaded_build=true`, `gil_enabled=false` y
   `reuseport=true`. La prueba de sockets comprueba SO_REUSEPORT en el
   contenedor. El informe de la ejecución acredita el estado de cada
   worker. `memory_limit_bytes=null` significa que no se vio un límite
   explícito. Sigue aplicándose la reserva LAN de 2 GiB. La estimación
   del servidor usa 128 MiB + 4 KiB por cliente y añade la traza si se
   activa. Es una previsión, especialmente por encima de 100.000.
3. Revisa IPv4, interfaz, dúplex, velocidad y contadores UDP antes y
   después. El comprobador solo lee reglas de firewall cuando tiene
   acceso; que el puerto local esté libre no demuestra que otro
   equipo pueda llegar a él. Deben poder alcanzarse TCP 8766 y UDP
   8888 en el servidor, y el TCP anunciado en el comando `--studio`
   del Mac desde los seis puestos. Ese tercer puerto pertenece al
   colector y puede variar por sesión. Conserva estas conexiones dentro
   de la LAN de confianza.
4. En Studio abre **Banco de saturación → Laboratorio LAN**. Guarda la
   IPv4, los cinco números de procesos y, si procede, las cuotas
   explícitas en el formato `N: PC1,PC2,PC3,PC4,PC5`. Elige un nivel y
   pulsa **Preparar**. Esto crea manifiesto y tickets nuevos. Los tickets
   son privados y solo sirven para su puesto y sesión.
5. Arranca en el servidor el comando que Studio muestra. Ejemplo
   esquemático con los valores que Studio rellena para A1:

   ```text
   python server_run.py --host IP_SERVIDOR --clients 1000 --neighbors 50 --iterations 1 --workers 6 --generators 5 --studio IP_PC1 TCP_COLECTOR SESIÓN TICKET_SERVIDOR
   python run.py --server IP_SERVIDOR --clients CUOTA --processes PROCESOS --resources --studio-slot PCn --studio IP_PC1 TCP_COLECTOR SESIÓN TICKET_PCn
   ```

   Copia el segundo comando correspondiente en PC2–PC5 desde la raíz.
   Studio arranca PC1 con su propio Python cuando se conecta el
   servidor. A2 añade `--record-positions`. Para sondear un puesto
   manualmente, añade `--preflight` a su comando mientras el servidor
   espera. Este sondeo reserva y libera puertos y comprueba acceso TCP,
   sin registrar clientes. El comando normal repite la comprobación
   antes de marcar ese puesto preparado.
6. Comprueba cuotas, IP de origen, número de procesos, RAM y disco
   disponibles, sockets, descriptores y avisos. El preflight prueba
   simultáneamente los sockets del equipo con rangos disjuntos.
   Verifica exclusiones y la reserva existente. Si indica falta de
   puertos, ajusta la cuota o prueba explícitamente un intervalo libre
   con `--ports INICIO FIN` y repite el preflight. Usa la misma
   política de puertos en configuraciones comparables. Los sockets de
   prueba se liberan y el generador los vuelve a reservar al arrancar.
7. Espera al servidor y los cinco **Preparados**. Solo entonces
   pulsa **Iniciar prueba**. Esta autorización habilita el arranque
   UDP, después REGISTRO y por último DATA según el protocolo RAC.
   A1 es la primera comprobación física de los seis equipos. Revisa
   1.000 registros, 1.000 iteraciones completas, 49.000 ACK únicos,
   1.000 métricas y el cierre. A2 verifica la grabación selectiva.
8. Tras finalizar espera a **Importado**. Studio comprueba los hashes
   de transferencia, importa los informes y persiste el resultado.
   Para recuperar una subida interrumpida, usa
   `python run.py --upload-results CARPETA_PC` o
   `python server_run.py --upload-results CARPETA_SERVIDOR`; luego
   pulsa **Reintentar importación**. Guarda las carpetas originales si
   el cierre falla. Para parar una sesión pulsa **Cancelar simulación**.
   Si un equipo perdió el control, usa Ctrl+C en su terminal y comprueba
   que ha terminado. **Descartar sesión incompleta** permite archivar
   una sesión desconectada tras confirmar el cierre manual cuando falte
   un acuse. Los archivos recibidos quedan bajo `rac-runs/studio-lan/`.

## Campañas guardadas

| Campaña | Casos |
| --- | --- |
| A · Aceptación | 1.000/50/1 y 10.000/50/5. Solo A2 graba traza selectiva. |
| B · N | 10k, 25k, 50k, 75k, 100k, 125k, 150k, 200k, 250k, 300k, 350k. V=50, I=5 y seis workers. |
| C · V | N=100k y 200k, cada uno con V=25, 50 y 100, I=5 y seis workers. |
| D · I | N=100k, V=50, I=1, 3, 5 y 10. El protocolo admite I entero positivo. |
| E · Workers | 4, 6 y 8. El N se fija en los ajustes para las tres pruebas. |
| F · Refinamiento | Límites y paso editables. De 150k a 200k con paso 10k salen 160k, 170k, 180k y 190k. |

Las cuotas propuestas PC1–PC5 corresponden al 25/20/20/20/15 % y
redondean por grupos de V. A 200k suman 50k/40k/40k/40k/30k; a 300k,
75k/60k/60k/60k/45k; a 350k, 87.500/70k/70k/70k/52.500. Con dos
procesos, PC1 a 350k requiere 17.502 sockets incluyendo el control,
más el margen de preflight. Las tres propuestas requieren validar
cada host. Se pueden guardar cuotas alternativas por N.

Guarda tres repeticiones si quieres estimar la reproducibilidad. Cada
repetición requiere preparar y autorizar otra sesión. Los resultados
compatibles se reutilizan entre B y C según N/V/I, workers, modo de
captura, cuotas, reparto por proceso, límites, host y huella de código.
Comprueba que se mantienen los mismos equipos, interfaces y
preflights; esos datos se guardan junto a los informes. Cambios del
entorno justifican una serie distinta. La decisión de avanzar es
manual. Un cierre administrativo con menos del 99 % de integridad
puede ser un dato válido del banco, con certificado estricto separado.
Una interrupción, un fallo de preflight o la falta de informes se
muestran como incidencias de infraestructura.

Las ventanas globales DATA y REGISTRO siguen en 64, los presupuestos
en 32.000 solicitudes/s, 2.000 registros/s y 100 reintentos/s.
POSICION conserva 2,5 s de RTO, un reintento y 5 s de plazo por
iteración. REGISTRO no tiene plazo global y el límite de ejecución del
lanzador LAN empieza a contar cuando REGISTRO se completa. El mínimo ideal de registro para
350.000 es 175 s. El tiempo real y el coste de DATA se miden en la
campaña. El banco local y el distribuido tienen entornos y garantías
de ejecución distintos; registra el entorno al comparar.

## Interpretar y exportar

En el panel LAN están las diez comparaciones de throughput, RTT,
expiraciones, CPU, V, I, workers y tráfico. Los puntos representan
mediciones guardadas. Los huecos conservan datos ausentes. Exporta
CSV del laboratorio y SVG de la gráfica elegida. En **Historial**
puedes abrir el resultado y **Recursos** conserva las series por
equipo y proceso. CPU del servidor se expresa como porcentaje de
un núcleo en DATA; CPU por PC expresa porcentaje de capacidad lógica
del equipo durante su muestreo. Las ventanas son distintas. RX/TX
exportan bytes UDP físicos del servidor a lo largo de la sesión.
Las colas son máximos observados por socket Linux y el origen de los
descartes figura en los informes.

Antes de atribuir un límite al servidor, contrasta posiciones
iniciadas/s y ventana ocupada, uso por PC y puertos, CPU efectiva del
contenedor y por worker, colas, descartes, interfaz y RTT. Menor
throughput con un generador agotado describe capacidad de generación.
Expiraciones por sí solas no localizan el cuello. Las pruebas sin
captura sirven de referencia de rendimiento. A2 conserva
`causal-v2`, ofrece grupos/ACK observados, usa la marca real de
confirmación y colorea PC1–PC5 en una sola galaxia. Una correlación
insuficiente entre relojes se refleja en la cobertura del replay.

## Auditoría y alcance de la preparación

Se reutilizan el control TCP y el coordinador de puestos, las cuotas
de manifiesto y su reparto de presupuestos, el servidor UDP Docker,
el registro y cierre certificados, la monitorización, el colector
SHA-256, la importación y el replay selectivo. La autorización del
banco se aplica antes de arrancar UDP. Las reglas de ACK y MÉTRICAS
son las del protocolo existente.

La validación local usa cargas pequeñas y Linux Docker sobre el Mac.
Las pruebas de cinco identidades representan cinco puestos lógicos,
no cinco equipos físicos. Quedan por medir en el laboratorio los
recursos reales del i9-9900K, los puertos de cada generador con sus
cuotas grandes, la conectividad y la transferencia LAN, el rendimiento
de 4/6/8 workers y la reproducibilidad de las campañas grandes.

## Comprobaciones de preparación

- Piloto local Docker N=100, V=50, I=2. Se registraron e iniciaron
  100 clientes, con 200 iteraciones completas, 9.800 ACK únicos y
  100 métricas confirmadas. Obtuvimos ambos certificados y abrimos el
  replay desde el historial. DATA duró 2,96 s. El p95 fue de
  2.691,47 ms, con 33 retransmisiones y 42 descartes UDP del lado de
  generación. Este piloto verifica el flujo funcional.
- Una cancelación local durante REGISTRO dejó un informe parcial y
  liberó los contenedores de la prueba.
- La sonda Docker local obtuvo 12 CPUs lógicas efectivas, CPython
  3.14 free-threaded, GIL desactivado y SO_REUSEPORT funcional.
  Estas mediciones corresponden a Docker en el Mac.
- En macOS, el preflight nativo de PC1 comprobó la conexión TCP y
  reservó simultáneamente 52 sockets para la cuota de 250 clientes,
  con exclusión de 53195. El servidor esperó a los otros cuatro
  puestos. La cancelación cerró ambos lanzadores antes de abrir UDP.
- La integración automatizada validó cinco identidades con cuotas
  distintas y siete procesos, en un único servidor Linux.
