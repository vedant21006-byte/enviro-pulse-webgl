"""
Lightweight Port 5173 Dev Proxy for EnviroPulse 3D
Forwards requests from http://localhost:5173 directly to http://localhost:8000
"""

import http.server
import socketserver
import urllib.request

PORT = 5173
TARGET_PORT = 8000

class ProxyHandler(http.server.SimpleHTTPRequestHandler):
    def _forward(self, method="GET"):
        url = f"http://127.0.0.1:{TARGET_PORT}{self.path}"
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length) if length > 0 else None
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")}
            req = urllib.request.Request(url, data=body, headers=headers, method=method)
            with urllib.request.urlopen(req, timeout=15) as response:
                self.send_response(response.status)
                for header, value in response.getheaders():
                    if header.lower() not in ["transfer-encoding", "content-length"]:
                        self.send_header(header, value)
                content = response.read()
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
        except Exception as e:
            self.send_response(502)
            self.end_headers()
            self.wfile.write(f"Proxy Error: {e}".encode("utf-8"))

    def do_GET(self):
        self._forward("GET")

    def do_POST(self):
        self._forward("POST")

if __name__ == "__main__":
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("0.0.0.0", PORT), ProxyHandler) as httpd:
        print(f"Proxy forwarding http://localhost:{PORT} -> http://localhost:{TARGET_PORT}")
        httpd.serve_forever()
