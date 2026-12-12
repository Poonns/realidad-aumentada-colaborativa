"""Un socket UDP conectado entrega mensajes v2 a clientes independientes."""
from __future__ import annotations

import asyncio

from core.protocol import MSG_ACK, MSG_POSITION, MULTIPLEXED_VERSION, ProtocolError, decode_message
from core.runtime import Counters


class ClientSocket(asyncio.DatagramProtocol):
    def __init__(self, clients, session, batch_sender=None, protocol_rejections=None, path_trace=None):
        self.clients = {client.token: client for client in clients}
        if len(self.clients) != len(clients):
            raise ValueError('tokens lógicos duplicados en el socket compartido')
        self.session = session
        self.transport = None
        self.peer = None
        self.local_endpoint = None
        self.closed = asyncio.Event()
        self.stats = Counters()
        self.batch_sender = batch_sender
        self.protocol_rejections = protocol_rejections
        self.path_trace = path_trace

    def connection_made(self, transport):
        self.transport = transport
        self.peer = transport.get_extra_info('peername')
        self.local_endpoint = transport.get_extra_info('sockname')

    def datagram_received(self, data, addr):
        if self.path_trace is not None:
            self.path_trace.wire('rx', data, self.local_endpoint)
        try:
            if self.batch_sender is None:
                messages=(decode_message(data),)
            else:
                messages=self.batch_sender.stats.receive(data,self.session,self.batch_sender.options)
        except ProtocolError as exc:
            self._reject(None, exc.reason)
            return
        capture = self.path_trace if self.path_trace is not None and self.path_trace.detailed else None
        packet = capture.datagram(len(messages), len(data)) if capture is not None else None
        for msg in messages:
            field = 'token_destino' if msg['tipo'] in (MSG_POSITION, MSG_ACK) else 'token'
            client = self.clients.get(msg['datos'].get(field))
            if (addr != self.peer or (msg['sesion'],msg['version']) != (self.session,MULTIPLEXED_VERSION)
                    or client is None):
                if addr != self.peer:
                    reason = 'endpoint_servidor'
                elif (msg['sesion'], msg['version']) != (self.session, MULTIPLEXED_VERSION):
                    reason = 'sesion_version'
                else:
                    reason = 'token_sin_cliente_en_socket'
                self._reject(msg, reason)
                continue
            if capture is not None:
                capture.logical('decode', msg, datagram=packet)
            client.handle_datagram(msg,addr,decoded=True)

    def _reject(self, msg, reason):
        self.stats.datagrams_received += 1
        self.stats.protocol_errors += 1
        if self.protocol_rejections is not None:
            self.protocol_rejections.record('multiplexor', msg, reason)

    def get_extra_info(self,name,default=None):
        return self.transport.get_extra_info(name,default)

    def emit(self,data):
        try:
            self.transport.sendto(data, self.peer)
            if self.path_trace is not None:
                self.path_trace.wire('tx', data, self.local_endpoint)
            return True
        except OSError as exc:
            self.error_received(exc)
            return False

    def sendto(self, data, *, kind=None, deadline=None):
        return self.batch_sender.direct(self, data, kind=kind, deadline=deadline)

    def send_batchable(self, data):
        self.batch_sender.offer(self, data, kind=MSG_ACK)

    def error_received(self, exc):
        self.stats.socket_errors += 1
        for client in self.clients.values():
            client.fail(f'socket UDP compartido: {exc}')

    def connection_lost(self, exc):
        if exc is not None:
            self.error_received(exc)
        self.closed.set()

    async def close(self):
        if self.transport is not None:
            self.transport.close()
            await self.closed.wait()
