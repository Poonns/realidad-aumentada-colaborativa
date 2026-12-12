"""Conecta este ordenador a RAC y ejecuta sus generadores con Python nativo."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent/'udp'))

from monitor.studio_link import arguments, report_failure, resume
from monitor.campaign import run_generator
from monitor.config import CONTROL_PORT


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', help='IPv4 LAN del servidor (se pregunta si falta)')
    parser.add_argument('--local-host', help='IPv4 de origen (se detecta si falta)')
    parser.add_argument('--clients', type=int, help='clientes locales (reparto automático si falta)')
    parser.add_argument('--record-positions', action='store_true', help='guardar la grabación de cada proceso')
    parser.add_argument('--resources', action='store_true', help='guardar CPU y RAM locales para RAC Studio')
    parser.add_argument('--processes', type=int, default=1, help='procesos de este equipo (1)')
    parser.add_argument('--control-port', type=int, default=CONTROL_PORT, help='puerto TCP de control (8766)')
    parser.add_argument('--ports', type=int, nargs=2, metavar=('DESDE', 'HASTA'),
                        help='rango UDP local opcional; en macOS el preflight amplía el rango automático si hace falta')
    parser.add_argument("--preflight", action="store_true", help="comprobar recursos sin iniciar DATA")
    arguments(parser, server=False)
    args = parser.parse_args(argv)
    if args.server is None and args.upload_results is None:
        if not sys.stdin.isatty():
            parser.error('indica --server con la IPv4 del servidor')
        args.server = input('IPv4 del servidor [127.0.0.1]: ').strip() or '127.0.0.1'
    return args


if __name__ == '__main__':
    args = None
    try:
        args = parse_args()
        raise SystemExit(resume(args.upload_results) if args.upload_results else run_generator(args))
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, EOFError) as error:
        report_failure(args, getattr(args, "studio_slot", None), error)
        print(f'RAC generador: {error}', file=sys.stderr)
        raise SystemExit(1)
    except KeyboardInterrupt:
        raise SystemExit(130)
