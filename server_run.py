"""Arranca un servidor RAC Linux en Docker y espera a los equipos generadores."""
import argparse
from pathlib import Path
import sys
import subprocess

sys.path.insert(0, str(Path(__file__).resolve().parent/'udp'))

from monitor.studio_link import arguments, report_failure, resume
from monitor.campaign import WORKER_COUNTS, diagnose_server, run_server
from monitor.config import CONTROL_PORT, REGISTRATION_TIMEOUT, UDP_PORT


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1', help='IPv4 de escucha (por defecto, 127.0.0.1)')
    parser.add_argument('--clients', type=int, default=100, help='clientes globales (100)')
    parser.add_argument('--neighbors', type=int, default=50, help='clientes por grupo V (50)')
    parser.add_argument('--iterations', type=int, default=5, help='iteraciones por cliente (5)')
    parser.add_argument('--workers', type=int, choices=WORKER_COUNTS, default=4, help='workers UDP (4)')
    parser.add_argument('--generators', type=int, default=1, help='ordenadores generadores esperados (1)')
    parser.add_argument('--udp-port', type=int, default=UDP_PORT, help='puerto UDP de RAC (8888)')
    parser.add_argument('--control-port', type=int, default=CONTROL_PORT, help='puerto TCP de control (8766)')
    parser.add_argument('--registration-timeout', type=float, default=REGISTRATION_TIMEOUT,
                        help='solo pruebas: plazo global de REGISTRO en segundos; por defecto, sin plazo')
    parser.add_argument("--preflight", action="store_true", help="comprobar recursos sin iniciar DATA")
    arguments(parser, server=True)
    return parser.parse_args(argv)


if __name__ == '__main__':
    args = None
    try:
        args = parse_args()
        if args.preflight:
            raise SystemExit(diagnose_server(args))
        raise SystemExit(resume(args.upload_results) if args.upload_results else run_server(args))
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError) as error:
        report_failure(args, "server", error)
        print(f'RAC servidor: {error}', file=sys.stderr)
        raise SystemExit(1)
    except KeyboardInterrupt:
        raise SystemExit(130)
