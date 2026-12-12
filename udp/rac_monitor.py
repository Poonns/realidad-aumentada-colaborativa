"""Vista de prueba y consulta offline de informes RAC."""
import argparse
from pathlib import Path
import sys

from monitor.http import read_object
from monitor.metrics import COUNT_FIELDS, aggregate
from monitor.plan import make_plan, topology
from monitor.report import exports
from monitor.terminal import output, server_lines, show


def preview():
    m = make_plan(160000, 50, 5, 'vista-sintetica', {f'PC{j}': (40000, 2) for j in range(1, 5)})
    rows = []
    for j,spec in enumerate(topology(m)['PC1']):
        complete = [91756,94235][j]
        rows.append(dict(id=spec.id,pid=2416+j*6,assigned=spec.clients,registered=spec.clients,
            started=spec.clients,data_clients=spec.clients-complete//5,finished_clients=complete//5,
            complete_clients=complete//5,active_sockets=4001,complete=complete,expired=0,
            ack=complete*49,metrics=complete//5,retries=18+j*5,timeouts=18+j*5,
            cpu_percent=37.4+j*5.2,rss_peak_kib=385100+j*1072,rate=152+j*18,
            histogram={'402':int(complete*.42),'510':int(complete*.52),'722':int(complete*.05),
                       '983':complete-sum(int(complete*p) for p in (.42,.52,.05))},
            rtt_sum=complete*(47.11+j*.65),state='DATA',udp_connected=True,final=False,
            tx=complete*19,rx=complete*31,elapsed_s=763.0,error=None,client_errors=0,inflight=8,
            start_mono=165,data_s=598.0,registration_s=162.8))
    local = aggregate(rows,40000,50,5,combine_local_clock=True)
    local.pop('histogram')
    global_data = aggregate([],m.n,m.v,m.i)
    for name in COUNT_FIELDS:
        global_data[name] = local[name]*4
    global_data.update(ack_pending=global_data['ack_expected']-global_data['ack'],
                       percent=100*global_data['complete']/global_data['expected'],
                       rtt=local['rtt'],rate=local['rate']*4,elapsed_s=local['elapsed_s'],inflight=64)
    server = dict(state='DATA',ready=True,registered=160000,started=160000,groups=2843,
                   worker_count=16, cpu_percent=897.5,rss_kib=446706,drops=0,
                   forwarded_rate=116312.7,workers=[
                       dict(id=j,cpu_percent=52.7+(j*13%21),drops=0) for j in range(16)])
    return dict(pc='PC1',session=m.session,n=m.n,v=50,i=5,local=local,processes=rows,
                synthetic=True,telemetry_connected=True,upstream=dict(
                    server=server,global_data=global_data,reporting_processes=8,expected_processes=8))



def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest='command', required=True)
    view = cmds.add_parser('view', help='reabrir informes existentes')
    view.add_argument('--folder', type=Path, required=True)
    view.add_argument('--format', choices=('text', 'json', 'csv', 'html'), default='text')
    cmds.add_parser('preview', help='mostrar la TUI con datos de ejemplo, sin abrir sockets')
    args = parser.parse_args(argv)
    if args.command == 'preview':
        show(preview())
        return 0
    snapshot = read_object(args.folder/'snapshot.json')
    if not snapshot:
        parser.error('no existe snapshot.json en esa carpeta')
    if args.format != 'text':
        if 'control' in snapshot:
            snapshot = dict(snapshot, pc='Servidor', upstream=snapshot)
        print(exports(snapshot, args.format), end='')
    elif 'control' in snapshot:
        output(server_lines(snapshot, snapshot['control'], final=True), sys.stdout)
    else:
        show(snapshot, final=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
