import os
import struct
import time
import urllib.request
import zlib
import json
from concurrent.futures import ThreadPoolExecutor
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from whitewater import WhitewaterClient, SchemaTarget, SchemaType, SchemaCompatibility

BLAKE3_IV = (
    0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
    0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19,
)
BLAKE3_SCHED = (
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8),
    (3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1),
    (10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6),
    (12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4),
    (9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7),
    (11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13),
)

def _g(v, a, b, c, d, mx, my):
    va = (v[a] + v[b] + mx) & 0xFFFFFFFF
    vd = v[d] ^ va
    vd = ((vd >> 16) | (vd << 16)) & 0xFFFFFFFF
    vc = (v[c] + vd) & 0xFFFFFFFF
    vb = v[b] ^ vc
    vb = ((vb >> 12) | (vb << 20)) & 0xFFFFFFFF
    va = (va + vb + my) & 0xFFFFFFFF
    vd = vd ^ va
    vd = ((vd >> 8) | (vd << 24)) & 0xFFFFFFFF
    vc = (vc + vd) & 0xFFFFFFFF
    vb = vb ^ vc
    vb = ((vb >> 7) | (vb << 25)) & 0xFFFFFFFF
    v[a], v[b], v[c], v[d] = va, vb, vc, vd

def key_token(key_bytes: bytes) -> bytes:
    padded = key_bytes[:64].ljust(64, bytes(1))
    m = struct.unpack("<16I", padded)
    v = [
        BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
        BLAKE3_IV[4], BLAKE3_IV[5], BLAKE3_IV[6], BLAKE3_IV[7],
        BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
        0, 0, min(len(key_bytes), 64), 11,
    ]
    for s in BLAKE3_SCHED:
        _g(v, 0, 4, 8, 12, m[s[0]], m[s[1]])
        _g(v, 1, 5, 9, 13, m[s[2]], m[s[3]])
        _g(v, 2, 6, 10, 14, m[s[4]], m[s[5]])
        _g(v, 3, 7, 11, 15, m[s[6]], m[s[7]])
        _g(v, 0, 5, 10, 15, m[s[8]], m[s[9]])
        _g(v, 1, 6, 11, 12, m[s[10]], m[s[11]])
        _g(v, 2, 7, 8, 13, m[s[12]], m[s[13]])
        _g(v, 3, 4, 9, 14, m[s[14]], m[s[15]])
    return struct.pack("<4I", v[0] ^ v[8], v[1] ^ v[9], v[2] ^ v[10], v[3] ^ v[11])

def encode_append_page(writer_str: str, epoch: int, recs: list, payload: bytes) -> bytes:
    wb = writer_str.encode("utf-8")
    w_len = len(wb)
    n = len(recs)
    rand_pool = os.urandom(n * 16)
    parts = [struct.pack(">I", n)]
    prefix_hdr = b"FSA1" + struct.pack(">H", w_len) + wb
    epoch_flags = struct.pack(">QB", epoch, 1)
    p_len_bytes = struct.pack(">I", len(payload))
    tail_meta = payload + bytes(2)
    for i, (k_bytes, ev_ns) in enumerate(recs):
        u = bytearray(rand_pool[i * 16 : (i + 1) * 16])
        u[6] = (u[6] & 0x0F) | 0x40
        u[8] = (u[8] & 0x3F) | 0x80
        body = (
            prefix_hdr
            + bytes(u)
            + epoch_flags
            + struct.pack(">qI", ev_ns, len(k_bytes))
            + k_bytes
            + p_len_bytes
            + tail_meta
        )
        crc = zlib.crc32(body) & 0xFFFFFFFF
        parts.append(struct.pack(">I", len(body)))
        parts.append(body)
        parts.append(struct.pack(">I", crc))
    return b"".join(parts)


def _load_c_scanner():
    import ctypes, tempfile, subprocess
    c_src = r'''
    #include <stdint.h>
    #include <stddef.h>
    uint64_t scan_fsr2_tail(const uint8_t* buf, size_t len, uint32_t page_cnt) {
        size_t pos = 0;
        uint64_t total_bytes = 0;
        for (uint32_t i = 0; i < page_cnt; i++) {
            if (pos + 4 > len) break;
            uint32_t cur_len = *(const uint32_t*)(buf + pos);
            pos += 4 + cur_len;
            if (pos + 4 > len) break;
            uint32_t frame_len = *(const uint32_t*)(buf + pos);
            pos += 4;
            if (pos + 72 <= len) {
                const uint8_t* p = buf + pos + 68;
                uint32_t val_len = ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | (uint32_t)p[3];
                total_bytes += val_len;
            }
            pos += frame_len;
        }
        return total_bytes;
    }
    '''
    try:
        so_path = os.path.join(tempfile.gettempdir(), "ww_fsr2_scan.so")
        if not os.path.exists(so_path):
            c_path = os.path.join(tempfile.gettempdir(), "ww_fsr2_scan.c")
            with open(c_path, "w") as f:
                f.write(c_src)
            subprocess.run(["gcc", "-O3", "-shared", "-fPIC", c_path, "-o", so_path], check=True)
        lib = ctypes.CDLL(so_path)
        lib.scan_fsr2_tail.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32]
        lib.scan_fsr2_tail.restype = ctypes.c_uint64
        return lib.scan_fsr2_tail
    except Exception:
        return None

_C_SCAN = _load_c_scanner()

def map_owner(owner_id, eps):
    if owner_id:
        for i, ep in enumerate(eps):
            s = str(i + 1)
            if owner_id.endswith("node" + s) or owner_id.endswith("-" + s):
                return ep
    return eps[0]

def main():
    records = int(os.environ.get("BENCH_RECORDS", "300000"))
    rec_bytes = int(os.environ.get("BENCH_BYTES", "1024"))
    writers = int(os.environ.get("BENCH_WRITERS", "16"))
    batch = int(os.environ.get("BENCH_BATCH", "512"))
    ranges = int(os.environ.get("BENCH_RANGES", "1"))
    page_limit = int(os.environ.get("BENCH_PAGE_LIMIT", "16384"))
    use_schema = int(os.environ.get("BENCH_SCHEMA", "0")) != 0
    mode = os.environ.get("BENCH_MODE", "all")
    eps = [
        e.strip().rstrip("/")
        for e in os.environ.get("WHITEWATER_ENDPOINTS", "http://localhost:7771,http://localhost:7772,http://localhost:7773").split(",")
        if e.strip()
    ]
    api_key = os.environ.get("WHITEWATER_API_KEY", "whitewater-local-development-admin-key")
    client = WhitewaterClient(api_key=api_key, endpoints=eps)
    suffix = str(int(time.time() * 1000))[-10:]
    domain_name = "pbench" + suffix
    full_feed = domain_name + ".events"

    script = f"CREATE DOMAIN {domain_name}; CREATE FEED {full_feed}; " + "".join(
        f"CREATE WRITER {domain_name}.benchw{w} TO {full_feed}; " for w in range(writers)
    )
    client.wcl(script)

    if ranges > 1:
        two128 = 1 << 128
        for i in range(1, ranges):
            tok = f"{(two128 * i) // ranges:032x}"
            req = urllib.request.Request(
                eps[0] + "/v1/admin/ranges/split",
                data=json.dumps({"request_id": f"00000000-0000-4000-8000-{(int(time.time()*1000)+i)&0xffffffffffff:012x}", "feed": full_feed, "split_at": tok}).encode(),
                headers={"authorization": f"Bearer {api_key}", "content-type": "application/json"},
                method="POST",
            )
            urllib.request.urlopen(req, timeout=30).read()

    if use_schema:
        schema_def = '{"type":"object","required":["id","amount","currency","pad"],"properties":{"id":{"type":"string","minLength":3},"amount":{"type":"number","minimum":0},"currency":{"type":"string","minLength":3},"pad":{"type":"string"}},"additionalProperties":false}'
        client.update_schema(full_feed, schema_def, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.BACKWARD)
        client.schemas.set_cache_ttl(60.0)
        prefix = b'{"id":"ord-000001","amount":125.5,"currency":"EUR","pad":"'
        sfx = b'"}'
        payload = prefix + (b"a" * max(0, rec_bytes - len(prefix) - len(sfx))) + sfx
    else:
        payload = b"a" * rec_bytes

    plc = client.wcl(f"INSPECT PLACEMENT FOR FEED {full_feed};")
    pdata = plc.results[0].data
    routes_raw = (pdata.get("range_map") or {}).get("routes") or []
    assigns_raw = pdata.get("range_assignments") or []
    routes = []
    if not routes_raw:
        routes.append((None, map_owner(pdata.get("owner"), eps)))
    else:
        owner_map = {a["range_id"]: map_owner(a.get("owner"), eps) for a in assigns_raw}
        for r in routes_raw:
            end_hex = (r.get("bounds") or {}).get("end_exclusive")
            end_b = bytes.fromhex(end_hex) if isinstance(end_hex, str) and len(end_hex) == 32 else None
            routes.append((end_b, owner_map.get(r["range_id"], eps[0])))

    if mode in ("write", "all"):
        opened = client.wcl("".join(f"OPEN WRITER SESSION {domain_name}.benchw{w}; " for w in range(writers)))
        epochs = [res.data["session_epoch"] for res in opened.results]
        if use_schema:
            client.schemas.validate_resource_write(full_feed, None, payload)

        import http.client
        from urllib.parse import urlparse
        parsed_owners = [(end_b, urlparse(uri).netloc) for end_b, uri in routes]

        per = records // writers
        extra = records % writers
        all_batches = []
        for w in range(writers):
            share = per + (1 if w < extra else 0)
            offset = w * records
            w_name = f"{domain_name}.benchw{w}"
            ep_epoch = epochs[w]
            buckets = [[] for _ in routes]
            for i in range(share):
                idx = offset + i
                k_bytes = f"key-{idx:012d}".encode("ascii")
                r_idx = 0
                if len(routes) > 1:
                    tok = key_token(k_bytes)
                    for ri, (end_b, _) in enumerate(routes):
                        if end_b is None or tok < end_b:
                            r_idx = ri
                            break
                buckets[r_idx].append((k_bytes, 1700000000000000000 + idx))
                if len(buckets[r_idx]) >= batch:
                    all_batches.append((w_name, ep_epoch, parsed_owners[r_idx][1], buckets[r_idx]))
                    buckets[r_idx] = []
            for ri, b in enumerate(buckets):
                if b:
                    all_batches.append((w_name, ep_epoch, parsed_owners[ri][1], b))

        latencies = []
        acked = 0
        errors = 0
        import threading
        tls = threading.local()

        def send_one(item):
            w_name, ep_epoch, netloc, recs = item
            if use_schema:
                client.schemas.validate_resource_write(full_feed, recs[0][0], payload)
            page = encode_append_page(w_name, ep_epoch, recs, payload)
            conns = getattr(tls, "conns", None)
            if conns is None:
                conns = {}
                tls.conns = conns
            conn = conns.get(netloc)
            if conn is None:
                conn = http.client.HTTPConnection(netloc, timeout=30)
                conns[netloc] = conn
            t0 = time.perf_counter()
            try:
                conn.request(
                    "POST",
                    "/v1/writers/append-batch",
                    body=page,
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/vnd.whitewater.frames",
                        "Accept": "application/vnd.whitewater.frames",
                    },
                )
                resp = conn.getresponse()
                resp.read()
                ok = 200 <= resp.status < 300
            except Exception:
                conns.pop(netloc, None)
                ok = False
            dt = (time.perf_counter() - t0) * 1000.0
            return len(recs), ok, dt

        t_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=writers * 3) as pool:
            for cnt, ok, dt in pool.map(send_one, all_batches):
                latencies.append(dt)
                if ok:
                    acked += cnt
                else:
                    errors += cnt
        sec = time.perf_counter() - t_start
        latencies.sort()
        def pct(q):
            return latencies[min(len(latencies) - 1, int(round(q * (len(latencies) - 1))))] if latencies else 0.0
        print("BENCH_RESULT " + json.dumps({
            "system": "whitewater-python", "mode": "write", "records": acked, "record_bytes": rec_bytes,
            "schema": use_schema, "seconds": round(sec, 3), "records_per_sec": round(acked / sec, 1),
            "mib_per_sec": round((acked * rec_bytes) / sec / 1048576.0, 2),
            "p50_ms": round(pct(0.50), 2), "p95_ms": round(pct(0.95), 2), "p99_ms": round(pct(0.99), 2), "errors": errors,
        }))

    if mode in ("read", "all"):
        import http.client
        from urllib.parse import urlparse
        netlocs = [urlparse(e).netloc for e in eps]
        hdrs = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json", "Accept": "application/vnd.whitewater.frames"}
        conns = [http.client.HTTPConnection(netlocs[i % len(netlocs)], timeout=30) for i in range(4)]

        def start_req(slot, cur):
            body = f'{{"feed":"{full_feed}","limit":{page_limit}}}' if not cur else f'{{"feed":"{full_feed}","after":"{cur}","limit":{page_limit}}}'
            c = conns[slot % len(conns)]
            c.request("POST", "/v1/readers/temporary/fetch", body=body.encode("ascii"), headers=hdrs)
            return c

        t_start = time.perf_counter()
        count = 0
        bytes_read = 0
        after = None
        slot = 0
        active_conn = start_req(slot, None)
        while count < records and active_conn is not None:
            resp = active_conn.getresponse()
            hdr = resp.read(8)
            if len(hdr) < 8:
                resp.read()
                break
            page_cnt, next_len = struct.unpack("<II", hdr)
            if page_cnt == 0:
                resp.read()
                break
            next_cur = resp.read(next_len).decode("latin1") if next_len > 0 else None
            # Immediately pipeline the next page request on the next connection while downloading/parsing this page body!
            if next_cur and next_cur != after and (count + page_cnt) < records:
                slot += 1
                next_conn = start_req(slot, next_cur)
            else:
                next_conn = None
            tail = resp.read()
            if _C_SCAN is not None:
                bytes_read += int(_C_SCAN(tail, len(tail), page_cnt))
            else:
                pos = 0
                for _ in range(page_cnt):
                    cur_len = struct.unpack_from("<I", tail, pos)[0]
                    pos += 4 + cur_len
                    frame_len = struct.unpack_from("<I", tail, pos)[0]
                    pos += 4
                    bytes_read += struct.unpack_from(">I", tail, pos + 68)[0]
                    pos += frame_len
            count += page_cnt
            after = next_cur
            active_conn = next_conn
        sec = time.perf_counter() - t_start
        print("BENCH_RESULT " + json.dumps({
            "system": "whitewater-python", "mode": "read", "records": count,
            "seconds": round(sec, 3), "records_per_sec": round(count / sec, 1),
            "mib_per_sec": round(bytes_read / sec / 1048576.0, 2),
        }))

if __name__ == "__main__":
    main()
