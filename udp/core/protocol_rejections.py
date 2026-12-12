"""Contadores de errores por generador, sin guardar datos de la red."""
from collections import Counter

from core.protocol import MESSAGE_TYPES


class ProtocolRejections:
    MAX_EXAMPLES = 16
    EXAMPLES_PER_CAUSE = 2

    def __init__(self, iterations):
        self.iterations = iterations
        self.closing = False
        self.counts = Counter()
        self.examples = []

    def record(self, layer, message, reason, client=None):
        kind = message['tipo'] if message and message['tipo'] in MESSAGE_TYPES else 'desconocido'
        phase = 'cierre_local' if self.closing else 'ejecucion'
        key = (layer, kind, reason, phase)
        self.counts[key] += 1
        if len(self.examples) >= self.MAX_EXAMPLES or self.counts[key] > self.EXAMPLES_PER_CAUSE:
            return
        example = self._fields(*key)
        iteration = message['datos'].get('iteracion') if message else None
        if type(iteration) is int and 1 <= iteration <= self.iterations:
            example['iteracion'] = iteration
        if client is not None:
            operation = client.operation
            example.update(cliente_registrado=bool(client.client_id), cliente_fallido=client.error is not None,
                iteraciones_completas=client.completed_iterations,
                iteracion_activa=operation.iteration if operation else None,
                operacion_enviada=operation is not None and operation.sent_at is not None)
        self.examples.append(example)

    @staticmethod
    def _fields(layer, kind, reason, phase):
        return dict(capa=layer, tipo=kind, causa=reason, fase=phase)

    def report(self):
        return dict(total=sum(self.counts.values()),
            counts=[dict(self._fields(*key), count=value) for key, value in self.counts.most_common()],
            examples=self.examples)
