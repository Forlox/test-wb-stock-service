"""Local HTTPS WB simulator used exclusively by the Compose workflow."""

import json
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

trace = Path(sys.argv[3])


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def response(self, status, body=None):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        if self.path == '/content/v2/get/cards/list':
            self.response(200, {'cards': [{'sizes': [{'chrtID': 1, 'skus': ['123']}]}], 'cursor': {'total': 1}})
        elif self.path == '/api/v3/stocks/176488':
            self.response(200, {'stocks': [{'chrtId': 1, 'amount': 0}]})
        else:
            self.response(404)

    def do_PUT(self):
        data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.path != '/api/v3/stocks/176488':
            self.response(404)
            return
        with trace.open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(data) + '\n')
        self.response(204)


server = ThreadingHTTPServer(('0.0.0.0', 18443), Handler)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(sys.argv[1], sys.argv[2])
server.socket = context.wrap_socket(server.socket, server_side=True)
server.serve_forever()
