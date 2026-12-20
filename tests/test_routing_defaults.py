"""Owner routing by Node identity, code-based "exists", default page size."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import whitewater
from whitewater._transport import Transport
from whitewater.errors import Refused


def _health_server(node_id):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            body = json.dumps({"status": "ok", "storage_node_id": node_id}).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def test_owners_map_to_the_endpoint_reporting_that_identity_never_by_name():
    a, a_url = _health_server("control-7")
    b, b_url = _health_server("control-9")
    try:
        transport = Transport([a_url, b_url], "k")
        assert transport.endpoint_for_node("control-9") == b_url
        assert transport.endpoint_for_node("whitewater-node2") == ""
        transport.close()
    finally:
        a.shutdown()
        b.shutdown()


def test_already_exists_is_decided_by_code_not_loose_text():
    assert Refused(400, "resource.exists", "anything").is_already_exists
    assert not Refused(400, "refused", "resource already exists: x").is_already_exists
    assert Refused(400, None, "resource already exists: Feed a.b").is_already_exists
    assert not Refused(400, None, "acknowledgement exists but mismatched").is_already_exists
    assert whitewater.DEFAULT_MAX_PAGE_SIZE == 1000
