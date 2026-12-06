#!/usr/bin/env python3
"""Small SOAP 1.1 conformance server with fixed synthetic orders."""
import base64
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from xml.etree import ElementTree as ET
from xml.sax.saxutils import escape

SOAP_NS = 'http://schemas.xmlsoap.org/soap/envelope/'
ORDERS_NS = 'urn:heimdall:orders'
AUTH = 'Basic ' + base64.b64encode(b'heimdall:soap-test-secret').decode()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        if self.path == '/health':
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'ok')
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != '/soap' or self.headers.get('Authorization') != AUTH or self.headers.get('SOAPAction') != '"urn:heimdall:orders:List"':
            self.send_error(403)
            return
        size = int(self.headers.get('Content-Length', '0'))
        if size < 1 or size > 65536:
            self.send_error(413)
            return
        try:
            root = ET.fromstring(self.rfile.read(size))
            operation = root.find(f'{{{SOAP_NS}}}Body/{{{ORDERS_NS}}}ListOrders')
            customer = int(operation.findtext(f'{{{ORDERS_NS}}}customer_id'))
            limit = int(operation.findtext(f'{{{ORDERS_NS}}}limit'))
            if not 1 <= limit <= 1000:
                raise ValueError('invalid limit')
        except (ET.ParseError, AttributeError, TypeError, ValueError):
            self.send_error(400)
            return
        if customer == 88:
            body = '<s:Fault><faultcode>s:Server</faultcode><faultstring>synthetic</faultstring></s:Fault>'
            status = 500
        else:
            if customer == 77:
                time.sleep(1)
            data = [('paid', 'true'), ('pending', 'false')] if customer == 7 else []
            if customer == 9:
                data = [('x' * 70000, 'false')]
            items = ''.join(f'<m:item><m:status>{escape(status)}</m:status><m:paid>{paid}</m:paid></m:item>' for status, paid in data[:limit])
            body = f'<m:ListOrdersResponse xmlns:m="{ORDERS_NS}">{items}</m:ListOrdersResponse>'
            status = 200
        payload = f'<s:Envelope xmlns:s="{SOAP_NS}"><s:Body>{body}</s:Body></s:Envelope>'.encode()
        self.send_response(status)
        self.send_header('Content-Type', 'text/xml; charset=utf-8')
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except BrokenPipeError:
            pass


ThreadingHTTPServer(('127.0.0.1', int(os.environ.get('HEIMDALL_TEST_SOAP_PORT', '18085'))), Handler).serve_forever()
