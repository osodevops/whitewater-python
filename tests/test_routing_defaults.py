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


TEST_CA_PEM = """-----BEGIN CERTIFICATE-----
MIIBkDCCATWgAwIBAgIUJZKgQ+Eh6WiVGBOR+Tr2gz0naRkwCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMB4XDTI2MTIyNTExMTc0MloX
DTM2MTIyMjExMTc0MlowHTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6M7Fzw2aLYTaauFFT046I0tCq0vIAdJn
B+DzBdiTkm8WxG99tQLaCibXcJxV1DFxXBb3PiSnyGSUrxzSYs5mG6NTMFEwHQYD
VR0OBBYEFG43C/P0PmG0asuM31tsnHIPgpOoMB8GA1UdIwQYMBaAFG43C/P0PmG0
asuM31tsnHIPgpOoMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIh
AKB7V56pB12N1RvFK1UaOKL5M3aSZ5RfwoVqrko64DT/AiEAivRlGH6SIAhzWqSt
OMmYbGyu8DY6Mpv57HW/NuaNx88=
-----END CERTIFICATE-----"""


def test_binary_append_default_and_route_epoch_refresh():
    from whitewater.testing import FakeRiverbed

    with FakeRiverbed() as fake:
        client = fake.client()
        feed = client.domain("orders").feed("events")
        fw = feed.writer("ingest")
        try:
            raw = fw._session
            assert raw.refresh_routes() == 1
            fake.set_route_epoch(2)
            res = raw.append_batch([{"key": b"k1", "payload": b"v1"}])
            assert len(res.results) == 1
            assert fake.binary_append_batches == 1
            assert raw.route_epoch == 2
            raw.use_json(True).append_batch([{"key": b"k2", "payload": b"v2"}])
            assert fake.binary_append_batches == 1
        finally:
            fw.close()


def test_custom_tls_ca_pem_and_path():
    import pytest

    c = whitewater.WhitewaterClient("k", ["https://localhost:7371"], tls_ca_pem=TEST_CA_PEM)
    c.close()
    with pytest.raises(ValueError):
        whitewater.WhitewaterClient("k", ["https://localhost:7371"], tls_ca_pem="")
    with pytest.raises(ValueError):
        whitewater.WhitewaterClient("k", ["https://localhost:7371"], tls_ca_pem="not-a-pem")
    with pytest.raises(ValueError):
        whitewater.WhitewaterClient(
            "k", ["https://localhost:7371"], tls_ca_cert_path="/nonexistent/ca.pem"
        )
