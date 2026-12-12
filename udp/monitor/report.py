"""Exportaciones de los snapshots persistidos por RAC Monitor."""
import csv
from html import escape
import io
import json


def exports(snapshot, kind):
    local = snapshot.get('local') or {}
    upstream = snapshot.get('upstream') or {}
    if kind == 'json':
        return json.dumps(snapshot, ensure_ascii=False, indent=2)
    rows = [('Sesión', snapshot.get('session')), ('Equipo', snapshot.get('pc'))]
    for source, data in [('Local',local), ('Global',upstream.get('global_data',{})),
                         ('Servidor',upstream.get('server',{})),
                         *upstream.get('pcs',{}).items(),
                         *((row['id'], row) for row in snapshot.get('processes', [])),
                         *((f"Servidor · W{row['id']}",row) for row in upstream.get('server',{}).get('workers',[]))]:
        rows.extend((f'{source} · {key}', value) for key,value in data.items()
                    if value is None or isinstance(value,(str,int,float,bool)))
        rows.extend((f'{source} · RTT {key}', value) for key,value in data.get('rtt',{}).items())
    if kind == 'csv':
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(('campo','valor'))
        writer.writerows((a, "'"+b if isinstance(b,str) and b.startswith(('=', '+', '-', '@','\t','\r')) else b)
                         for a,b in rows)
        return out.getvalue()
    items = ''.join(f'<tr><th>{escape(k)}</th><td>{escape(str(v)) if v is not None else "—"}</td></tr>'
                    for k,v in rows)
    return ('<!doctype html><html lang="es"><meta charset="utf-8"><title>Informe RAC</title>'
            '<style>body{font:16px system-ui;margin:3rem}th{text-align:left}td,th{padding:.3rem 1rem;'
            'border-bottom:1px solid #ccc}</style><h1>Informe RAC Monitor</h1>'
            + ('<p>Datos sintéticos de demostración</p>' if snapshot.get('synthetic') else '')
            + f'<table>{items}</table></html>')
