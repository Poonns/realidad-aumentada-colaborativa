"""Direcciones y valores comunes para los lanzadores de RAC."""
import ipaddress
from pathlib import Path
import socket

ROOT = Path(__file__).resolve().parents[2]
UDP_PORT = 8888
CONTROL_PORT = 8766
# Límite administrativo de DATA y cierre; empieza cuando REGISTRO se completa.
DEADLINE = 2400
# REGISTRO no tiene plazo global: dura hasta que todos los clientes confirman.
REGISTRATION_TIMEOUT = None


def lan_ip(value):
    ip = ipaddress.IPv4Address(value)
    if ip.is_unspecified or ip.is_multicast or ip.is_link_local or not ip.is_private:
        raise ValueError('indica una IPv4 privada de la LAN o 127.0.0.1')
    return str(ip)


def route_ip(server, port):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((server, port))
        return lan_ip(sock.getsockname()[0])
