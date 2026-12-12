"""Progreso de REGISTRO para RAC Studio: lectura del servidor, ritmo y avisos de estancamiento.

REGISTRO no tiene plazo global. Este módulo solo informa: nunca cancela una simulación.
"""
from collections import deque
import time

# Sin cambios en los clientes confirmados durante este tiempo se avisa al usuario.
STALL_SECONDS = 30
# Ventana del ritmo actual de registro (clientes/s).
RATE_WINDOW_SECONDS = 15
# La telemetría del servidor (live.json) se considera detenida pasado este tiempo.
STALE_SECONDS = 20


def reading_from_live(live, expected, global_timeout=None):
    """Lectura de REGISTRO del worker coordinador en live.json (reloj único del servidor)."""
    workers = (live or {}).get('workers') or []
    w0 = next((w for w in workers if isinstance(w, dict) and w.get('confirmed') is not None), None)
    if w0 is None:
        return None
    opened, closed, at = w0.get('registration_opened'), w0.get('registration_closed'), live.get('at')
    elapsed = None
    if opened is not None and (closed is not None or at is not None):
        elapsed = max(0., (closed if closed is not None else at) - opened)
    return dict(expected=w0.get('expected') or expected, confirmed=w0.get('confirmed'),
                assigned=w0.get('registered'), elapsed_s=elapsed, complete=closed is not None,
                global_timeout_seconds=global_timeout, global_timeout_disabled=global_timeout is None)


def _count(value):
    return value if type(value) is int and value >= 0 else None


class RegistrationProgress:
    """Acumula lecturas sucesivas de una sesión. Sin hilos ni esperas: se actualiza al consultar."""

    def __init__(self, clock=time.monotonic, stall_seconds=STALL_SECONDS, window=RATE_WINDOW_SECONDS):
        self.clock, self.stall_seconds, self.window = clock, stall_seconds, window
        self.samples = deque()
        self.last_value = None
        self.last_change = None
        self.first_seen = None

    def update(self, reading, *, stale=False, stale_seconds=None, failed=False):
        now = self.clock()
        reading = reading or {}
        expected = _count(reading.get('expected'))
        confirmed = _count(reading.get('confirmed'))
        assigned = _count(reading.get('assigned'))
        elapsed = reading.get('elapsed_s')
        complete = bool(reading.get('complete')) or (
            expected is not None and confirmed is not None and confirmed >= expected)
        if self.first_seen is None:
            self.first_seen = now
        if confirmed is not None:
            if confirmed != self.last_value:
                self.last_value, self.last_change = confirmed, now
            self.samples.append((now, confirmed))
        while len(self.samples) > 2 and self.samples[1][0] <= now - self.window:
            self.samples.popleft()
        rate = None
        if complete and confirmed and isinstance(elapsed, (int, float)) and elapsed > 0:
            rate = confirmed / elapsed  # ritmo medio de toda la fase
        elif len(self.samples) >= 2:
            (t0, c0), (t1, c1) = self.samples[0], self.samples[-1]
            if t1 - t0 >= 1:
                rate = max(0, c1 - c0) / (t1 - t0)
        pending = expected - confirmed if expected is not None and confirmed is not None else None
        unassigned = expected - assigned if expected is not None and assigned is not None else None
        since = now - (self.last_change if self.last_change is not None else self.first_seen)
        stalled = not complete and not failed and since >= self.stall_seconds
        notice = None
        if not complete and not failed:
            if stale:
                waited = f' desde hace {stale_seconds:.0f} s' if stale_seconds is not None else ''
                notice = (f'La telemetría del servidor no se actualiza{waited}: posible caída del servidor '
                          'o fallo de red. REGISTRO no se cancela automáticamente; puedes seguir esperando '
                          'o cancelar la simulación.')
            elif stalled:
                detail = ''
                if pending is not None:
                    detail = f': {pending} clientes pendientes'
                    if unassigned is not None:
                        detail += (f' ({unassigned} sin asignar, '
                                   f'{max(0, pending - unassigned)} asignados sin confirmar)')
                notice = (f'REGISTRO sin progreso desde hace {since:.0f} s{detail}. Los generadores siguen '
                          'reintentando con su ritmo limitado. La simulación no se cancelará '
                          'automáticamente: puedes seguir esperando o cancelarla.')
            elif confirmed is None:
                notice = 'Esperando la primera lectura de REGISTRO del servidor.'
        return dict(expected=expected, confirmed=confirmed, assigned=assigned, pending=pending,
                    unassigned=unassigned,
                    percent=100 * confirmed / expected if expected and confirmed is not None else None,
                    rate_per_s=rate, rate_scope='media' if complete else 'actual',
                    elapsed_s=elapsed if isinstance(elapsed, (int, float)) else None,
                    complete=complete, stalled=stalled or (stale and not complete and not failed),
                    seconds_without_progress=None if complete else since,
                    global_timeout_seconds=reading.get('global_timeout_seconds'),
                    global_timeout_disabled=reading.get('global_timeout_disabled', True),
                    notice=notice)
