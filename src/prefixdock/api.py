from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
import json

from .pagebook.contracts import TensorLayout
from .restore.contracts import Request

ROUTES = ('GET /healthz', 'GET /routes', 'POST /exports', 'GET /exports',
          'POST /handoff', 'POST /release', 'GET /pool')


def route(registry, restorer, method, path, payload):
    try:
        uri = urlsplit(path)
        fields = parse_qs(uri.query, max_num_fields=8)
        if any(len(value) != 1 for value in fields.values()):
            raise ValueError('duplicate query field')
        options = {key: value[0] for key, value in fields.items()}
        name = options.get('export')
        match method, uri.path:
            case 'GET', '/healthz':
                return 200, {'status': 'ok'}
            case 'GET', '/routes':
                return 200, {'routes': ROUTES}
            case 'POST', '/exports':
                return 201, registry.ingest(name, [payload])
            case 'GET', '/exports':
                return 200, registry.load(name) if name else registry.listing()
            case 'POST', '/handoff':
                args = json.loads(payload)
                args['layout'] = TensorLayout(**args['layout'])
                return 201, restorer.handoff(Request(**args))
            case 'POST', '/release':
                return 200, restorer.pool.release(options.get('job'))
            case 'GET', '/pool':
                return 200, restorer.pool.audit()
            case _:
                return 404, {'error': 'unknown endpoint'}
    except KeyError as exc:
        return 404, {'error': f'unknown key: {exc}'}
    except (ValueError, TypeError) as exc:
        return 422, {'error': str(exc)}


def listen(registry, restorer, bind, port):
    class Server(BaseHTTPRequestHandler):
        def respond(self):
            try:
                size = int(self.headers.get('Content-Length', 0))
                if not 0 <= size <= 2**21:
                    self.close_connection = True
                    status, result = 413, {'error': 'request outside body limit'}
                else:
                    status, result = route(registry, restorer, self.command, self.path, self.rfile.read(size))
            except ValueError:
                status, result = 400, {'error': 'invalid content length'}
            body = json.dumps(result).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = respond

    with ThreadingHTTPServer((bind, port), Server) as server:
        server.serve_forever()
