"""Sondeo de solo registro. Las trazas se abren cuando un cliente reintenta."""
import asyncio
from collections import Counter, deque
import hashlib
import json
from pathlib import Path
import time

from core.protocol import MSG_REGISTER, MSG_REGISTER_ACK, ProtocolError, decode_json
from core.runtime import write_json


class Trace:
    def __init__(self, path):
        self.path = Path(path)
        self.rows = deque(maxlen=24000)
        self.counts = Counter()
        self.watch = set()

    def row(self, event, msg, local, peer, data=None, attempt=None, reason=None):
        self.counts[event] += 1
        body = msg['datos']
        self.rows.append((time.monotonic_ns(), event, msg['tipo'], body['token'],
            bool(body.get('confirmacion') or body.get('confirmado')),
            body.get('cliente_id') or (body.get('confirmacion') or {}).get('cliente_id'),
            local, peer, hashlib.blake2s(data,digest_size=10).hexdigest() if data else None,
            attempt, reason))

    def save(self):
        with self.path.open('x', buffering=64*1024) as out:
            out.write(json.dumps(dict(columns=['mono_ns','event','kind','token','confirmation',
                'client_id','local','peer','hash','attempt','reason'], counts=self.counts,
                active_tokens=len(self.watch), captured=len(self.rows),
                evicted=sum(self.counts.values())-len(self.rows)))+'\n')
            for row in self.rows:
                out.write(json.dumps(row,separators=(',',':'))+'\n')


def get_registration(data, kind):
    if ('"tipo":"'+kind+'"').encode() not in data:
        return None
    try:
        msg = decode_json(data)
        if (isinstance(msg, dict) and msg.get('tipo')==kind
                and isinstance(msg.get('datos'), dict) and isinstance(msg['datos'].get('token'),str)):
            return msg
    except ProtocolError:
        pass
    return None


def install_server(runtime, worker_class, owner_class, path, session):
    trace = Trace(path)
    receive = worker_class.receive
    register = owner_class._register
    raw_send = owner_class._send_raw

    def traced_receive(self, data, addr):
        state = self.server
        if state is not None:
            msg = get_registration(data,MSG_REGISTER)
            if msg:
                body = msg['datos']
                cid = state.registration_keys.get((body.get('generador'),body['token']))
                if (cid is not None and (cid not in state.registration_confirmations
                       or 'confirmacion' in body)):
                    # La primera confirmación normal no activa la traza.
                    if 'confirmacion' not in body or cid in state.registration_confirmations:
                        trace.watch.add(body['token'])
                if body['token'] in trace.watch:
                    trace.row('S_rx',msg,self.runtime.address,addr,data)
        return receive(self,data,addr)

    def traced_register(self,msg,addr):
        try:
            return register(self,msg,addr)
        except ProtocolError as exc:
            trace.row('S_reject',msg,self.worker.runtime.address,addr,reason=str(exc))
            raise

    def traced_send(self,data,addr,kind):
        if kind!=MSG_REGISTER_ACK or not trace.watch:
            return raw_send(self,data,addr,kind)
        msg = get_registration(data,MSG_REGISTER_ACK)
        if msg is None or msg['datos']['token'] not in trace.watch:
            return raw_send(self,data,addr,kind)
        local = self.worker.runtime.address
        trace.row('S_ack_generated',msg,local,addr,data)
        before = self.stats.socket_errors
        result = raw_send(self,data,addr,kind)
        trace.row('S_sendto' if self.stats.socket_errors==before else 'S_send_error',msg,local,addr,data)
        return result

    def registry_ready(self):
        status = dict(session=session,confirmed=len(self.registration_confirmations),data=False)
        write_json(Path(path).with_name('solo-registro.json'),status)
        print('RAC_REGISTRY_COMPLETE',flush=True)
        self.worker.loop.call_later(5,runtime.request_stop)

    worker_class.receive = traced_receive
    owner_class._register = traced_register
    owner_class._send_raw = traced_send
    owner_class._registry_ready = registry_ready
    return trace


def install_generator(generator_class, client_class, socket_class, path):
    trace = Trace(path)
    send = client_class._send
    emit = socket_class.emit
    receive = socket_class.datagram_received
    reject = socket_class._reject
    ack = client_class._register_ack
    observe = generator_class._monitor
    ports = set()
    attempt_by_token = {}

    def sending(self, msg, **kwargs):
        if msg['tipo']==MSG_REGISTER:
            proof = 'confirmacion' in msg['datos']
            attempt = self.registration_confirmation_attempts if proof else self.registration_attempts
            awaiting = self.registration_confirmed_at is None if proof else self.registered_at is None
            if attempt>1 and awaiting and self.local_endpoint is not None:
                port = self.local_endpoint[1]
                trace.watch.add(self.token)
                attempt_by_token[self.token] = attempt
                if port not in ports:
                    ports.add(port)
                    with trace.path.with_name('flujos-pendientes.jsonl').open('a') as out:
                        out.write(json.dumps(dict(port=port,endpoint=self.local_endpoint,
                            token=self.token,attempt=attempt,confirmation=proof,
                            ts=time.monotonic_ns()))+'\n')
        return send(self,msg,**kwargs)

    def traced_emit(self,data):
        msg = get_registration(data,MSG_REGISTER) if self.local_endpoint[1] in ports else None
        sent = emit(self,data)
        if msg and msg['datos']['token'] in trace.watch:
            trace.row('G_tx' if sent else 'G_send_error',msg,self.local_endpoint,self.peer,data,
                      attempt=attempt_by_token.get(msg['datos']['token']))
        return sent

    def traced_receive(self,data,addr):
        msg = get_registration(data,MSG_REGISTER_ACK) if self.local_endpoint[1] in ports else None
        if msg and msg['datos']['token'] in trace.watch:
            trace.row('G_rx',msg,self.local_endpoint,addr,data)
        return receive(self,data,addr)

    def traced_reject(self,msg,reason):
        if msg and msg['tipo']==MSG_REGISTER_ACK and msg['datos'].get('token') in trace.watch:
            trace.row('G_demux_reject',msg,self.local_endpoint,self.peer,reason=reason)
        return reject(self,msg,reason)

    def traced_ack(self,msg):
        if self.token not in trace.watch:
            return ack(self,msg)
        prev = self.registration_confirmed_at if msg['datos'].get('confirmado') else self.registered_at
        try:
            result = ack(self,msg)
        except ProtocolError as exc:
            trace.row('G_validation_reject',msg,self.local_endpoint,self.peer,reason=exc.reason)
            raise
        now = self.registration_confirmed_at if msg['datos'].get('confirmado') else self.registered_at
        trace.row('G_duplicate' if prev is not None else 'G_valid' if now is not None else 'G_late',
                  msg,self.local_endpoint,self.peer)
        return result

    async def monitored(self):
        reporter = None

        async def status():
            while True:
                assigned = sum(client.registered_at is not None for client in self.clients)
                confirmed = sum(client.registration_confirmed_at is not None for client in self.clients)
                write_json(trace.path.with_name('registro-vivo.json'),dict(at=time.monotonic(),
                    assigned=assigned,confirmed=confirmed,sockets=len(self.shared_sockets),socket_candidates=len(ports)))
                await asyncio.sleep(1)

        try:
            reporter = asyncio.create_task(status())
            await observe(self)
        finally:
            if reporter is not None:
                reporter.cancel()
                await asyncio.gather(reporter,return_exceptions=True)

    generator_class._monitor = monitored
    client_class._send = sending
    socket_class.emit = traced_emit
    socket_class.datagram_received = traced_receive
    socket_class._reject = traced_reject
    client_class._register_ack = traced_ack
    return trace
