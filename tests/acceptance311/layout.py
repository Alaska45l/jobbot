"""Maquetación sin acciones. Ejecutar sólo sobre la matriz sintética aislada."""
import html
import logging
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from generate_matrix import configure

logging.getLogger("httpx").disabled = True

root = Path(sys.argv[1]).resolve()
assert root.is_relative_to('/tmp') and (root / 'matrix.json').is_file()
assert os.environ.get('PYTHON_DOTENV_DISABLED') == '1'
configure(root / 'vacantes-020')
from fastapi.testclient import TestClient
from jobbot.cit.store import Store
from jobbot.cit.web import create_app

sizes = {360: 800, 390: 844, 1366: 768, 1920: 1080}
pages = {}
for count in (0, 2, 20, 100):
    paths = configure(root / f'vacantes-{count:03}')
    store = Store(Path(paths['cit_db']))
    app = create_app(store, frozenset(), port=8766,
                     start_workers=False, tracking_db=Path(paths['catalog_db']))
    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        routes = ['inicio', 'buscar', 'buscar?section=companies', 'guardadas',
                  'seguimiento', 'curriculums', 'fuentes', 'configuracion', '',
                  'telefono', 'presenciales', 'historial', 'descartados']
        if count:
            routes += ['avisos/1', 'preparar?role=Caja&profile=CV_Caja_Reposicion']
        draft = store.preview(1)
        if draft:
            routes.append('avisos/1/previa/' + draft['token'])
        detail = re.search(r'href="(/seguimiento/detalle\?target_id=[^"]+)"', client.get('/seguimiento').text)
        if detail:
            routes.append(detail[1][1:])
        for route in routes:
            response = client.get('/' + route)
            assert response.status_code == 200, route
            doc = re.sub(r'<script\b.*?</script>', '', response.text, flags=re.S | re.I)
            doc = re.sub(r'<input\b[^>]*type="hidden"[^>]*>', '', doc, flags=re.I)
            doc = re.sub(r' (?:href|src|action|formaction|nonce|on\w+)="[^"]*"', '', doc)
            doc = re.sub(r'<(/?)form\b', r'<\1div', doc)
            assert not re.search(r'<script|name="(?:csrf|operation_id|token)"|<form\b', doc)
            key = str(count) + '-' + (route.split('?')[0].replace('/', '-') or 'cit')
            if '/previa/' in route:
                key = str(count) + '-previa'
                assert draft['token'] not in doc
            if 'companies' in route:
                key = str(count) + '-empresas'
            pages[key] = doc
            if count and route == 'inicio':
                pages[str(count) + '-ficha'] = doc.replace(
                    '<details class="opp-card row">', '<details class="opp-card row" open>', 1)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        key = self.path[1:]
        if key not in pages:
            return self.send_error(404)
        frames = ''.join(
            f'<iframe sandbox="allow-same-origin" width="{w}" height="{h}" '
            f'srcdoc="{html.escape(pages[key])}"></iframe>' for w, h in sizes.items())
        body = ('<!doctype html><style>body{margin:0}iframe{display:block;border:0}</style>'
                + frames).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Security-Policy', "default-src 'none'; frame-src 'self' about:; style-src 'unsafe-inline'; form-action 'none'")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


print('Listas', len(pages), flush=True)
HTTPServer(('127.0.0.1', 18768), Handler).serve_forever()
