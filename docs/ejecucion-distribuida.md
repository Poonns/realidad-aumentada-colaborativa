# Ejecución distribuida

Usa la misma revisión de RAC en todos los equipos. Studio genera los comandos con las cuotas y las credenciales de la sesión. El servidor ejecuta Docker Linux y los generadores usan Python nativo de 64 bits en Windows, Linux o macOS.

1. Instala `rac-studio/requirements-resources.txt` en los generadores.
2. En **Nueva simulación**, selecciona **Distribuido**, indica la IPv4 LAN del servidor y elige N, V, I, workers, equipos y procesos.
3. Pulsa **Preparar despliegue**. Ejecuta el comando mostrado por Studio en cada equipo. Usa `py -3` en Windows si ese es su lanzador. Los comandos de sesión contienen credenciales privadas.
4. Abre TCP 8766 y UDP 8888 hacia el servidor dentro de la LAN de confianza. Los participantes también necesitan acceso al puerto de recopilación que muestra Studio.
5. Studio muestra el preflight y el estado de cada equipo. En perfiles guardados del laboratorio, pulsa **Iniciar** cuando todos estén preparados. Mantén Studio abierto hasta que aparezca el resultado importado.

El [manual de ejecución](manual-de-ejecucion.pdf) describe el flujo estándar. Consulta también el [laboratorio de seis equipos](laboratorio.md) y las [métricas en terminal](terminal.md).
