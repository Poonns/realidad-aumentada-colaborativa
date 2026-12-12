# Métricas de RAC en terminal

[Arranque y comandos](ejecucion-distribuida.md)

Cada proceso generador guarda muestras locales. La TUI de su ordenador muestra
cuotas, registro, INICIO, iteraciones completas y expiradas, ACK únicos,
retransmisiones, rendimiento, RTT, CPU y memoria. Durante DATA, el servidor
muestra sus propios contadores de registro, INICIO, grupos y reenvíos UDP junto
con CPU, memoria y descartes. Los reenvíos incluyen trabajo que puede repetirse.

Al cierre, cada equipo envía sus informes finales al servidor. Los reintentos
repiten el mismo informe. El servidor verifica la sesión, la huella, la instancia
y la cuota, y coteja las iteraciones y ACK con su certificado UDP. Si falta algún
informe, el resultado agregado queda pendiente de reconciliación y los JSON
locales siguen disponibles.

El cierre administrativo verifica clientes, métricas y grupos. El certificado
estricto requiere además todas las iteraciones completas y sus ACK únicos.
El criterio de campaña exige un cierre administrativo válido y al menos un
99 % de iteraciones completas. Los percentiles se calculan con los histogramas
agregados de las iteraciones completas.
