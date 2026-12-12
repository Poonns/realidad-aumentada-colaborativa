"""Manifiesto de cantidades/presupuestos; nunca asigna IDs o grupos de clientes."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import math
from pathlib import Path

from core.protocol import MULTIPLEXED_VERSION, VERSION, identifier, integer, validate_configuration
from core.runtime import DEFAULT_REGISTRATION_TIMEOUT, optional_registration_timeout, positive
from core.udp_batch import BatchOptions, add_batch_arguments, batch_arguments

CLIENT_MODES = ('independent', 'multiplexed', 'multiplexed-batched')
DEFAULT_CLIENTS_PER_SOCKET = 25

DEFAULT_LOAD = dict(request_rate=2000, registration_rate=2000, retry_rate=100,
                    position_window=64, registration_window=64)


@dataclass(frozen=True)
class GeneratorSpec:
    id: str
    clients: int
    limits: tuple

    def load(self):
        return dict(self.limits)


@dataclass(frozen=True)
class RunManifest:
    session: str
    n: int
    v: int
    i: int
    generators: tuple
    digest: str
    document: dict

    @property
    def client_mode(self):
        return self.document.get('client_mode', 'independent')

    @property
    def wire_version(self):
        return VERSION if self.client_mode == 'independent' else MULTIPLEXED_VERSION

    @property
    def clients_per_socket(self):
        return self.document.get('clients_per_socket', 1)

    @property
    def registration_timeout(self):
        """None: REGISTRO sin plazo global (valor por defecto)."""
        return self.document.get('registration_timeout', DEFAULT_REGISTRATION_TIMEOUT)

    @property
    def position_expiry(self):
        return self.document.get('position_expiry', False)

    @property
    def batch_options(self):
        config = self.document.get('batch')
        return BatchOptions.parse(config) if config is not None else None

    def socket_count(self, clients):
        return (clients + self.clients_per_socket - 1) // self.clients_per_socket

    def generator(self, name):
        for spec in self.generators:
            if spec.id == name:
                return spec
        raise ValueError('generador ausente del manifiesto: ' + name)

    @classmethod
    def parse(cls, doc):
        n, v, i = (doc[k] for k in ('n', 'v', 'i'))
        validate_configuration(n, v, i)
        session = identifier(doc['session'], 'sesion')
        rows = doc['generators']
        if not isinstance(rows, list) or not rows:
            raise ValueError('se requieren generadores')
        names = [identifier(r['id'], 'generador') for r in rows]
        counts = [integer(r['clients'], 'N local', 1) for r in rows]
        if len(set(names)) != len(names) or sum(counts) != n:
            raise ValueError('IDs de generador únicos y suma N locales == N global obligatorios')
        global_load = dict(DEFAULT_LOAD, **doc.get('load', {}))
        if set(global_load) != set(DEFAULT_LOAD):
            raise ValueError('parámetro de carga desconocido')
        shares = [dict() for _ in rows]
        for key, total in global_load.items():
            positive(total, key)
            if key.endswith('_window'):
                integer(total, key, len(rows))
                # Al menos un permiso por generador; el resto, por peso N local.
                exact = [(total-len(rows))*c/n for c in counts]
                values = [1 + int(x) for x in exact]
                order = sorted(range(len(rows)), key=lambda j: (-(exact[j] % 1), j))
                for j in order[:total-sum(values)]:
                    values[j] += 1
            else:
                values = [total*c/n for c in counts]
            for j, row in enumerate(rows):
                shares[j][key] = row.get('limits', {}).get(key, values[j])
                if key.endswith('_window'):
                    integer(shares[j][key], key, 1)
                else:
                    positive(shares[j][key], key)
            actual = sum(s[key] for s in shares)
            if not math.isclose(actual, total, rel_tol=1e-12, abs_tol=1e-9):
                raise ValueError('presupuestos locales no suman el global: ' + key)
        for row, limits in zip(rows, shares):
            if set(row.get('limits', {})) - set(DEFAULT_LOAD):
                raise ValueError('límite local desconocido')
            if limits['retry_rate'] > limits['request_rate']:
                raise ValueError('retry_rate local supera request_rate')
        normalized = dict(session=session, n=n, v=v, i=i, load=global_load,
            generators=[dict(id=name, clients=count, limits=limits)
                        for name, count, limits in zip(names, counts, shares)])
        mode = doc.get('client_mode', 'independent')
        if mode not in CLIENT_MODES:
            raise ValueError('modo de clientes desconocido')
        if mode != 'independent':
            capacity = integer(doc.get('clients_per_socket', DEFAULT_CLIENTS_PER_SOCKET),
                               'clientes por socket', 1)
            normalized.update(client_mode=mode, clients_per_socket=capacity)
        elif integer(doc.get('clients_per_socket', 1), 'clientes por socket', 1) != 1:
            raise ValueError('clients_per_socket exige sockets compartidos')
        if mode == 'multiplexed-batched':
            normalized['batch'] = asdict(BatchOptions.parse(doc.get('batch',{})))
        elif 'batch' in doc:
            raise ValueError('opciones batch exigen multiplexed-batched')
        expiry = doc.get('position_expiry', False)
        if type(expiry) is not bool or (expiry and mode != 'multiplexed-batched'):
            raise ValueError('position_expiry requiere el modo multiplexed-batched')
        if expiry:
            normalized['position_expiry'] = True
        # Ausente o null: sin plazo global. Así los manifiestos sin la clave conservan su SHA-256.
        registration_timeout = optional_registration_timeout(doc.get('registration_timeout'))
        if registration_timeout is not None:
            normalized['registration_timeout'] = registration_timeout
        # Los perfiles históricos conservan sus manifiestos canónicos.
        digest = hashlib.sha256(json.dumps(normalized, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        return cls(session, n, v, i, tuple(GeneratorSpec(name, count, tuple(limits.items()))
            for name, count, limits in zip(names, counts, shares)), digest, normalized)

    @classmethod
    def read(cls, path):
        try:
            return cls.parse(json.loads(Path(path).read_text()))
        except (KeyError, TypeError) as exc:
            raise ValueError('manifiesto incompleto o mal formado') from exc


def make_manifest(n, generators=5, session='laboratorio-001', *, neighbors=25, iterations=5,
                  client_mode='independent', clients_per_socket=None, batch=None, position_expiry=False,
                  registration_timeout=DEFAULT_REGISTRATION_TIMEOUT, **load):
    integer(generators, 'generadores', 1)
    if n < generators:
        raise ValueError('N debe permitir al menos un cliente por generador')
    counts = [n//generators + (j < n % generators) for j in range(generators)]
    doc = dict(session=session, n=n, v=neighbors, i=iterations, load=load, client_mode=client_mode,
               generators=[dict(id=f'g{j+1}', clients=c) for j,c in enumerate(counts)])
    if clients_per_socket is not None:
        doc['clients_per_socket'] = clients_per_socket
    if batch is not None:
        doc['batch'] = batch
    doc['position_expiry'] = position_expiry
    if registration_timeout is not None:
        doc['registration_timeout'] = registration_timeout
    return RunManifest.parse(doc)


if __name__ == '__main__':
    import argparse
    import uuid
    from core.runtime import write_json
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clients',type=int,required=True)
    parser.add_argument('--generators',type=int,default=5)
    parser.add_argument('-V','--neighbors',type=int,default=25)
    parser.add_argument('-I','--iterations',type=int,default=5)
    parser.add_argument('--session')
    parser.add_argument('--client-mode', choices=CLIENT_MODES, default='independent')
    parser.add_argument('--clients-per-socket', type=int)
    add_batch_arguments(parser)
    parser.add_argument('--out',required=True)
    parser.add_argument('--registration-timeout', type=float, default=None,
                        help='solo pruebas: plazo global de REGISTRO; por defecto, desactivado')
    for key,value in DEFAULT_LOAD.items():
        parser.add_argument('--'+key.replace('_','-'),type=int if key.endswith('_window') else float,default=value)
    args=parser.parse_args()
    manifest=make_manifest(args.clients,args.generators,args.session or uuid.uuid4().hex,
        neighbors=args.neighbors, iterations=args.iterations, client_mode=args.client_mode,
        clients_per_socket=args.clients_per_socket, batch=batch_arguments(args),
        registration_timeout=args.registration_timeout,
        **{key:getattr(args,key) for key in DEFAULT_LOAD})
    if Path(args.out).exists():
        parser.error('el manifiesto ya existe; usar otro nombre/sesión')
    write_json(args.out,manifest.document)
    print(manifest.digest)
