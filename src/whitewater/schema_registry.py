from __future__ import annotations

import base64
from dataclasses import dataclass, field
from enum import Enum
import json
import re
import time
from typing import Any, Callable, Dict, List, Optional
import uuid

from .errors import Refused, SchemaValidation, Unavailable, WhitewaterError

SCHEMA_STORE_DOMAIN = "whitewater"
SCHEMA_STORE_NAME = "whitewater.schema.registry"
_DOTTED_RE = re.compile(r"^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$")
_JSON_TYPES = {"object", "array", "string", "number", "integer", "boolean", "null"}
_AVRO_PRIMS = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}


class SchemaTarget(str, Enum):
    KEY = "key"
    MESSAGE = "message"
    Key = "key"
    Message = "message"


class SchemaType(str, Enum):
    JSON = "JSON"
    AVRO = "AVRO"
    PROTOBUF = "PROTOBUF"
    Json = "JSON"
    Avro = "AVRO"
    Protobuf = "PROTOBUF"


class SchemaCompatibility(str, Enum):
    NONE = "NONE"
    BACKWARD = "BACKWARD"
    BACKWARD_TRANSITIVE = "BACKWARD_TRANSITIVE"
    FORWARD = "FORWARD"
    FORWARD_TRANSITIVE = "FORWARD_TRANSITIVE"
    FULL = "FULL"
    FULL_TRANSITIVE = "FULL_TRANSITIVE"


@dataclass(frozen=True)
class SchemaVersion:
    version: int
    type: SchemaType
    definition: str
    created_at_ns: int = 0


@dataclass(frozen=True)
class SchemaEntry:
    key: str
    resource: str
    target: SchemaTarget
    type: SchemaType
    compatibility: SchemaCompatibility
    version: int
    definition: str
    updated_at_ns: int = 0
    versions: List[SchemaVersion] = field(default_factory=list)
    read_only: bool = False
    source_key: Optional[str] = None
    source_cluster: Optional[str] = None
    linked_targets: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class SchemaCompatibilityResult:
    compatible: bool
    messages: List[str] = field(default_factory=list)


def is_reserved_schema_store_name(name: Optional[str]) -> bool:
    if not name:
        return False
    norm = name.strip().lower()
    return norm in {
        SCHEMA_STORE_NAME,
        "schema.registry",
        "schema-registry",
        "whitewater.schema-registry",
    }


def normalize_target(raw: Any) -> SchemaTarget:
    val = (raw.value if isinstance(raw, Enum) else str(raw or "")).strip().lower()
    if val in {"key", "k"}:
        return SchemaTarget.KEY
    if val in {"message", "value", "val", "msg", "m", "v"}:
        return SchemaTarget.MESSAGE
    raise ValueError(f"unknown schema target: {raw}")


def normalize_type(raw: Any) -> SchemaType:
    val = (raw.value if isinstance(raw, Enum) else str(raw or "")).strip().upper()
    if val in {"JSON", "JSONSCHEMA", "JSON_SCHEMA"}:
        return SchemaType.JSON
    if val == "AVRO":
        return SchemaType.AVRO
    if val in {"PROTOBUF", "PROTO", "PROTO2", "PROTO3"}:
        return SchemaType.PROTOBUF
    raise ValueError(f"unknown schema type: {raw}")


def compose_registry_key(resource: str, target: Any) -> str:
    res = (resource or "").strip().split("|")[0].strip()
    if not _DOTTED_RE.match(res):
        raise ValueError(f"invalid dotted name: {resource}")
    return f"{res}|{normalize_target(target).value}"


def _to_camel(snake: str) -> str:
    parts = snake.split("_")
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def validate_schema_definition(stype: SchemaType, definition: str) -> List[str]:
    raw = (definition or "").strip()
    if not raw:
        return [f"{stype.value} schema definition must not be empty"]
    if stype == SchemaType.PROTOBUF:
        issues: List[str] = []
        if not re.search(r"syntax\s*=\s*['\"]proto[23]['\"]\s*;", raw):
            issues.append('missing syntax declaration, e.g. syntax = "proto3";')
        if not re.search(r"\b(message|enum)\s+[A-Za-z_]\w*", raw):
            issues.append("schema defines no 'message' or 'enum'")
        if raw.count("{") != raw.count("}"):
            issues.append("unbalanced braces in protobuf schema")
        return issues
    try:
        parsed = json.loads(raw)
    except Exception as exc:
        return [f"Invalid JSON in schema definition: {exc}"]
    if stype == SchemaType.AVRO:
        if isinstance(parsed, str):
            return [] if parsed in _AVRO_PRIMS else [f"Unknown Avro primitive '{parsed}'"]
        if not isinstance(parsed, dict) or not isinstance(parsed.get("type"), str):
            return ['Avro schema must be a JSON object with a "type" string']
        if parsed["type"] == "record" and (not parsed.get("name") or not isinstance(parsed.get("fields"), list)):
            return ['Avro record requires "name" and "fields" list']
        return []
    if not isinstance(parsed, dict):
        return ["JSON Schema must be a JSON object"]
    if "type" in parsed:
        types = parsed["type"] if isinstance(parsed["type"], list) else [parsed["type"]]
        if not all(isinstance(t, str) and t in _JSON_TYPES for t in types):
            return [f"Invalid JSON Schema type: {parsed['type']}"]
    return []


def compile_validator(stype: SchemaType, definition: str) -> Callable[[bytes], List[str]]:
    errs = validate_schema_definition(stype, definition)
    if errs:
        raise SchemaValidation(f"Invalid {stype.value} schema: {'; '.join(errs)}", errs)
    if stype == SchemaType.PROTOBUF:
        fields: Dict[str, str] = {}
        for line in definition.splitlines():
            m = re.match(
                r"^(?:optional|required|repeated)?\s*([A-Za-z_][\w.]*)\s+([A-Za-z_]\w*)\s*=\s*\d+",
                line.strip(),
            )
            if m:
                fields[m.group(2)] = m.group(1)
                fields[_to_camel(m.group(2))] = m.group(1)

        def _val_proto(payload: bytes) -> List[str]:
            if not payload:
                return ["Protobuf payload is empty"]
            text = payload.decode("utf-8", errors="replace").strip()
            if not text.startswith("{"):
                return []
            try:
                obj = json.loads(text)
            except Exception as exc:
                return [f"Invalid JSON for Protobuf payload: {exc}"]
            if not isinstance(obj, dict):
                return ["Expected JSON object for Protobuf message"]
            issues: List[str] = []
            for k, v in obj.items():
                ft = fields.get(k)
                if ft is None:
                    issues.append(f"unknown field '{k}'")
                    continue
                if v is None:
                    continue
                if "int" in ft and (isinstance(v, bool) or not isinstance(v, int)):
                    issues.append(f"$.{k}: expected integer for {ft}")
                elif ft in {"float", "double"} and (isinstance(v, bool) or not isinstance(v, (int, float))):
                    issues.append(f"$.{k}: expected number for {ft}")
                elif ft == "bool" and not isinstance(v, bool):
                    issues.append(f"$.{k}: expected boolean")
                elif ft == "string" and not isinstance(v, str):
                    issues.append(f"$.{k}: expected string")
            return issues

        return _val_proto

    schema_obj = json.loads(definition)
    if stype == SchemaType.AVRO:
        def _val_avro(payload: bytes) -> List[str]:
            if not payload:
                return ["Avro payload is empty"]
            text = payload.decode("utf-8", errors="replace")
            try:
                val = json.loads(text)
            except Exception:
                if schema_obj == "string" or (isinstance(schema_obj, dict) and schema_obj.get("type") == "string"):
                    val = text
                else:
                    return ["Payload is not valid JSON for Avro schema"]
            if isinstance(schema_obj, dict) and schema_obj.get("type") == "record":
                if not isinstance(val, dict):
                    return ["Expected JSON object for Avro record"]
                issues: List[str] = []
                declared = set()
                for f in schema_obj.get("fields", []):
                    fname = f.get("name")
                    ftype = f.get("type")
                    declared.add(fname)
                    allows_null = isinstance(ftype, list) and "null" in ftype
                    if fname not in val:
                        if "default" not in f and not allows_null:
                            issues.append(f"missing required Avro field '{fname}'")
                    elif isinstance(ftype, str):
                        v = val[fname]
                        if ftype in {"int", "long"} and (isinstance(v, bool) or not isinstance(v, int)):
                            issues.append(f"$.{fname}: expected integer for {ftype}")
                        elif ftype == "string" and not isinstance(v, str):
                            issues.append(f"$.{fname}: expected string")
                for k in val:
                    if k not in declared:
                        issues.append(f"undeclared Avro field '{k}'")
                return issues
            return []

        return _val_avro

    def _val_json(payload: bytes) -> List[str]:
        if not payload:
            return ["JSON payload is empty"]
        text = payload.decode("utf-8", errors="replace")
        try:
            val = json.loads(text)
        except Exception:
            st = schema_obj.get("type") if isinstance(schema_obj, dict) else None
            types = st if isinstance(st, list) else [st]
            if "string" in types:
                val = text
            else:
                return ["Payload is not valid JSON"]
        issues: List[str] = []
        _validate_json_node(schema_obj, val, "$", issues)
        return issues

    return _val_json


def _validate_json_node(schema: Any, val: Any, path: str, issues: List[str]) -> None:
    if not isinstance(schema, dict):
        return
    if "type" in schema:
        types = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_matches_json_type(t, val) for t in types):
            issues.append(f"{path}: expected type {schema['type']}")
            return
    if isinstance(val, str):
        if isinstance(schema.get("minLength"), int) and len(val) < schema["minLength"]:
            issues.append(f"{path}: string length < minLength {schema['minLength']}")
        if isinstance(schema.get("pattern"), str) and not re.search(schema["pattern"], val):
            issues.append(f"{path}: string does not match pattern '{schema['pattern']}'")
    elif isinstance(val, (int, float)) and not isinstance(val, bool):
        if isinstance(schema.get("minimum"), (int, float)) and val < schema["minimum"]:
            issues.append(f"{path}: value {val} < minimum {schema['minimum']}")
    elif isinstance(val, dict):
        for req in schema.get("required", []):
            if req not in val:
                issues.append(f"{path}: missing required field '{req}'")
        props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
        for k, ps in props.items():
            if k in val:
                _validate_json_node(ps, val[k], f"{path}.{k}", issues)
        if schema.get("additionalProperties") is False:
            for k in val:
                if k not in props:
                    issues.append(f"{path}: unexpected additional property '{k}'")


def _matches_json_type(t: str, val: Any) -> bool:
    if t == "object":
        return isinstance(val, dict)
    if t == "array":
        return isinstance(val, list)
    if t == "string":
        return isinstance(val, str)
    if t == "integer":
        return isinstance(val, int) and not isinstance(val, bool)
    if t == "number":
        return isinstance(val, (int, float)) and not isinstance(val, bool)
    if t == "boolean":
        return isinstance(val, bool)
    if t == "null":
        return val is None
    return False


def _check_backward_pair(stype: SchemaType, reader_def: str, writer_def: str) -> List[str]:
    if stype == SchemaType.PROTOBUF:
        def _parse_nums(src: str) -> Dict[int, tuple]:
            out: Dict[int, tuple] = {}
            for line in src.splitlines():
                m = re.match(
                    r"^(optional|required|repeated)?\s*([A-Za-z_][\w.]*)\s+([A-Za-z_]\w*)\s*=\s*(\d+)",
                    line.strip(),
                )
                if m:
                    out[int(m.group(4))] = (m.group(2), m.group(3), m.group(1) == "required")
            return out

        rmap = _parse_nums(reader_def)
        wmap = _parse_nums(writer_def)
        issues: List[str] = []
        for num, (rtype, rname, rreq) in rmap.items():
            if num not in wmap:
                if rreq:
                    issues.append(f"reader adds required field '{rname}' (#{num})")
            elif wmap[num][0] != rtype:
                issues.append(f"field #{num} changed type from '{wmap[num][0]}' to '{rtype}'")
        return issues

    r = json.loads(reader_def)
    w = json.loads(writer_def)
    issues = []
    if stype == SchemaType.AVRO:
        rfields = r.get("fields", []) if isinstance(r, dict) else []
        wfields = w.get("fields", []) if isinstance(w, dict) else []
        wmap = {f.get("name"): f for f in wfields if isinstance(f, dict)}
        for rf in rfields:
            fname = rf.get("name")
            wf = wmap.get(fname)
            if wf is None:
                allows_null = isinstance(rf.get("type"), list) and "null" in rf.get("type")
                if "default" not in rf and not allows_null:
                    issues.append(f"reader adds field '{fname}' without default")
            elif rf.get("type") != wf.get("type"):
                issues.append(f"field '{fname}' changed type from {wf.get('type')} to {rf.get('type')}")
        return issues

    rreq = set(r.get("required", [])) if isinstance(r, dict) else set()
    wreq = set(w.get("required", [])) if isinstance(w, dict) else set()
    rprops = r.get("properties", {}) if isinstance(r, dict) else {}
    wprops = w.get("properties", {}) if isinstance(w, dict) else {}
    for req in rreq:
        if req not in wreq and not (isinstance(rprops.get(req), dict) and "default" in rprops[req]):
            issues.append(f"reader requires field '{req}' which is not required by writer and has no default")
    for k, rp in rprops.items():
        wp = wprops.get(k)
        if isinstance(rp, dict) and isinstance(wp, dict):
            rt, wt = rp.get("type"), wp.get("type")
            if rt and wt and rt != wt and not (wt == "integer" and rt == "number"):
                issues.append(f"property '{k}' changed type from '{wt}' to '{rt}'")
    return issues


def evaluate_compatibility(
    candidate_type: SchemaType,
    candidate_def: str,
    target_versions: List[SchemaVersion],
    mode: SchemaCompatibility,
) -> SchemaCompatibilityResult:
    def_errs = validate_schema_definition(candidate_type, candidate_def)
    if def_errs:
        return SchemaCompatibilityResult(False, def_errs)
    if mode == SchemaCompatibility.NONE or not target_versions:
        return SchemaCompatibilityResult(True, [])
    to_check = target_versions if mode.value.endswith("_TRANSITIVE") else [target_versions[-1]]
    checks_back = mode.value.startswith("BACKWARD") or mode.value.startswith("FULL")
    checks_fwd = mode.value.startswith("FORWARD") or mode.value.startswith("FULL")
    msgs: List[str] = []
    for prev in to_check:
        if prev.type != candidate_type:
            msgs.append(f"schema type changed from {prev.type.value} (v{prev.version}) to {candidate_type.value}")
            continue
        if checks_back:
            for m in _check_backward_pair(candidate_type, candidate_def, prev.definition):
                msgs.append(f"BACKWARD vs v{prev.version}: {m}")
        if checks_fwd:
            for m in _check_backward_pair(candidate_type, prev.definition, candidate_def):
                msgs.append(f"FORWARD vs v{prev.version}: {m}")
    return SchemaCompatibilityResult(len(msgs) == 0, msgs)


def _parse_entry_wire(fallback_key: str, obj: Dict[str, Any]) -> SchemaEntry:
    key = str(obj.get("key") or fallback_key)
    raw_res, raw_target = key.split("|", 1) if "|" in key else (key, "message")
    resource = str(obj.get("resource") or raw_res)
    target = normalize_target(obj.get("target") or raw_target)
    stype = normalize_type(obj.get("type") or "JSON")
    compat = SchemaCompatibility(str(obj.get("compatibility") or "BACKWARD").upper())
    version = max(1, int(obj.get("version") or 1))
    definition = str(obj.get("definition") or "")
    updated_at_ns = int(obj.get("updated_at_ns") or 0)
    raw_versions = obj.get("versions")
    if isinstance(raw_versions, list) and raw_versions:
        versions = [
            SchemaVersion(
                version=int(v.get("version") or 1),
                type=normalize_type(v.get("type") or stype),
                definition=str(v.get("definition") or ""),
                created_at_ns=int(v.get("created_at_ns") or 0),
            )
            for v in raw_versions
        ]
    else:
        versions = [SchemaVersion(version=version, type=stype, definition=definition, created_at_ns=updated_at_ns)]
    return SchemaEntry(
        key=compose_registry_key(resource, target),
        resource=resource,
        target=target,
        type=stype,
        compatibility=compat,
        version=version,
        definition=definition,
        updated_at_ns=updated_at_ns,
        versions=versions,
        read_only=bool(obj.get("read_only")),
        source_key=str(obj["source_key"]) if obj.get("source_key") else None,
        source_cluster=str(obj["source_cluster"]) if obj.get("source_cluster") else None,
        linked_targets=[str(x) for x in (obj.get("linked_targets") or [])],
    )


def _serialize_entry_wire(entry: SchemaEntry) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "key": entry.key,
        "resource": entry.resource,
        "target": entry.target.value,
        "type": entry.type.value,
        "compatibility": entry.compatibility.value,
        "version": entry.version,
        "definition": entry.definition,
        "updated_at_ns": str(entry.updated_at_ns),
        "read_only": entry.read_only,
        "linked_targets": list(entry.linked_targets),
        "versions": [
            {
                "version": v.version,
                "type": v.type.value,
                "definition": v.definition,
                "created_at_ns": str(v.created_at_ns),
            }
            for v in entry.versions
        ],
    }
    if entry.source_key:
        out["source_key"] = entry.source_key
    if entry.source_cluster:
        out["source_cluster"] = entry.source_cluster
    return out


class SchemaRegistry:
    STORE_DOMAIN = SCHEMA_STORE_DOMAIN
    STORE_NAME = SCHEMA_STORE_NAME
    DEFAULT_CACHE_TTL = 300.0

    def __init__(self, transport: Any):
        self._transport = transport
        self._slot_cache: Dict[str, tuple[Optional[SchemaEntry], Optional[Callable[[bytes], List[str]]], float]] = {}
        self._writer_feeds: Dict[str, str] = {}
        self._cache_ttl = self.DEFAULT_CACHE_TTL
        self._lookup_count = 0
        self._store_ensured = False

    def set_cache_ttl(self, seconds: float) -> "SchemaRegistry":
        self._cache_ttl = max(0.0, float(seconds))
        cap_exp = time.monotonic() + self._cache_ttl
        for k, (entry, val, exp) in list(self._slot_cache.items()):
            if entry is not None and exp > cap_exp:
                self._slot_cache[k] = (entry, val, cap_exp)
        return self

    @property
    def lookup_count(self) -> int:
        return self._lookup_count

    def register_writer_feed(self, writer: str, feed: str) -> None:
        if writer and feed:
            self._writer_feeds[writer] = feed

    def feed_for_writer(self, writer: str) -> Optional[str]:
        return self._writer_feeds.get(writer)

    def refresh_cache(self) -> None:
        self._slot_cache.clear()

    def validate_resource_write(
        self,
        resource: str,
        key_bytes: Optional[bytes],
        message_bytes: Optional[bytes],
    ) -> None:
        if not resource or not resource.strip() or is_reserved_schema_store_name(resource):
            return
        norm = resource.strip().split("|")[0].strip()
        violations: List[str] = []
        key_slot = self._resolve_slot(norm, SchemaTarget.KEY)
        if key_slot is not None and key_bytes:
            entry, validator = key_slot
            for err in validator(key_bytes):
                violations.append(f"{norm}|key ({entry.type.value}): {err}")
        msg_slot = self._resolve_slot(norm, SchemaTarget.MESSAGE)
        if msg_slot is not None:
            entry, validator = msg_slot
            for err in validator(message_bytes or b""):
                violations.append(f"{norm}|message ({entry.type.value}): {err}")
        if violations:
            raise SchemaValidation(
                f"Schema validation failed for {norm}: {'; '.join(violations)}",
                violations,
            )

    def _resolve_slot(
        self, resource: str, target: SchemaTarget
    ) -> Optional[tuple[SchemaEntry, Callable[[bytes], List[str]]]]:
        reg_key = compose_registry_key(resource, target)
        now = time.monotonic()
        if reg_key in self._slot_cache:
            cached_entry, cached_val, expires_at = self._slot_cache[reg_key]
            if cached_entry is None:
                return None
            if now < expires_at and cached_val is not None:
                return (cached_entry, cached_val)
        entry = self._lookup_direct(resource, target)
        if entry is None:
            self._slot_cache[reg_key] = (None, None, float("inf"))
            return None
        validator = compile_validator(entry.type, entry.definition)
        self._slot_cache[reg_key] = (entry, validator, now + self._cache_ttl)
        return (entry, validator)

    def get_schema(self, resource: str, target: Any) -> Optional[SchemaEntry]:
        return self._lookup_direct(resource, normalize_target(target))

    def _lookup_direct(self, resource: str, target: SchemaTarget) -> Optional[SchemaEntry]:
        reg_key = compose_registry_key(resource, target)
        self._lookup_count += 1
        try:
            resp = self._transport.post(
                "/v1/state-stores/lookup",
                {
                    "store": SCHEMA_STORE_NAME,
                    "key_base64": base64.b64encode(reg_key.encode("utf-8")).decode("ascii"),
                    "strict": False,
                },
            )
            if not isinstance(resp, dict) or not resp.get("found") or not resp.get("payload_base64"):
                return None
            raw = base64.b64decode(resp["payload_base64"]).decode("utf-8")
            parsed = json.loads(raw)
            if not isinstance(parsed, dict) or not isinstance(parsed.get("definition"), str) or not parsed["definition"].strip():
                return None
            return _parse_entry_wire(reg_key, parsed)
        except Exception:
            return None

    def check_compatibility(
        self, resource: str, definition: str, target: Any, stype: Any
    ) -> SchemaCompatibilityResult:
        norm_target = normalize_target(target)
        norm_type = normalize_type(stype)
        existing = self._lookup_direct(resource, norm_target)
        if existing is None:
            errs = validate_schema_definition(norm_type, definition)
            return SchemaCompatibilityResult(len(errs) == 0, errs)
        return evaluate_compatibility(norm_type, definition, existing.versions, existing.compatibility)

    def update_schema(
        self,
        resource: str,
        definition: str,
        target: Any,
        stype: Any,
        compatibility: Optional[Any] = None,
    ) -> SchemaEntry:
        if is_reserved_schema_store_name(resource):
            raise ValueError(f"{SCHEMA_STORE_NAME} is an internal system store")
        norm_target = normalize_target(target)
        norm_type = normalize_type(stype)
        reg_key = compose_registry_key(resource, norm_target)
        norm_res = reg_key.split("|", 1)[0]
        def_errs = validate_schema_definition(norm_type, definition)
        if def_errs:
            raise SchemaValidation(
                f"Invalid {norm_type.value} schema definition: {'; '.join(def_errs)}",
                def_errs,
            )
        self._ensure_store_exists()
        existing = self._lookup_direct(norm_res, norm_target)
        now_ns = time.time_ns()
        if existing is None:
            mode = (
                SchemaCompatibility(compatibility.value if isinstance(compatibility, Enum) else str(compatibility).upper())
                if compatibility is not None
                else SchemaCompatibility.BACKWARD
            )
            v1 = SchemaVersion(version=1, type=norm_type, definition=definition, created_at_ns=now_ns)
            next_entry = SchemaEntry(
                key=reg_key,
                resource=norm_res,
                target=norm_target,
                type=norm_type,
                compatibility=mode,
                version=1,
                definition=definition,
                updated_at_ns=now_ns,
                versions=[v1],
            )
        else:
            if existing.read_only:
                raise SchemaValidation(
                    f"{reg_key} is a read-only linked schema (source: {existing.source_key or existing.key}) — update the source schema instead"
                )
            mode = (
                SchemaCompatibility(compatibility.value if isinstance(compatibility, Enum) else str(compatibility).upper())
                if compatibility is not None
                else existing.compatibility
            )
            if existing.type == norm_type and existing.definition.strip() == definition.strip():
                if mode == existing.compatibility:
                    self._slot_cache[reg_key] = (existing, compile_validator(existing.type, existing.definition), time.monotonic() + self._cache_ttl)
                    return existing
                next_entry = SchemaEntry(
                    key=reg_key,
                    resource=norm_res,
                    target=norm_target,
                    type=existing.type,
                    compatibility=mode,
                    version=existing.version,
                    definition=existing.definition,
                    updated_at_ns=now_ns,
                    versions=existing.versions,
                )
            else:
                compat = evaluate_compatibility(norm_type, definition, existing.versions, mode)
                if not compat.compatible:
                    raise SchemaValidation(
                        f"Incompatible schema evolution for {reg_key} ({mode.value}): {'; '.join(compat.messages)}",
                        compat.messages,
                    )
                next_v = existing.version + 1
                v_next = SchemaVersion(version=next_v, type=norm_type, definition=definition, created_at_ns=now_ns)
                next_entry = SchemaEntry(
                    key=reg_key,
                    resource=norm_res,
                    target=norm_target,
                    type=norm_type,
                    compatibility=mode,
                    version=next_v,
                    definition=definition,
                    updated_at_ns=now_ns,
                    versions=[*existing.versions, v_next],
                    linked_targets=list(existing.linked_targets),
                )
        self._put_entry(reg_key, next_entry)
        validator = compile_validator(next_entry.type, next_entry.definition)
        self._slot_cache[reg_key] = (next_entry, validator, time.monotonic() + self._cache_ttl)
        for lk in next_entry.linked_targets:
            l_res, l_targ = lk.split("|", 1)
            copy_entry = SchemaEntry(
                key=lk,
                resource=l_res,
                target=normalize_target(l_targ),
                type=next_entry.type,
                compatibility=next_entry.compatibility,
                version=next_entry.version,
                definition=next_entry.definition,
                updated_at_ns=now_ns,
                versions=next_entry.versions,
                read_only=True,
                source_key=next_entry.key,
                source_cluster=None,
                linked_targets=[],
            )
            self._put_entry(lk, copy_entry)
            self._slot_cache[lk] = (copy_entry, validator, time.monotonic() + self._cache_ttl)
        return next_entry

    def link_schema(
        self, source_resource: str, source_target: Any, linked_resource: str, linked_target: Any
    ) -> SchemaEntry:
        if is_reserved_schema_store_name(linked_resource):
            raise ValueError(f"{SCHEMA_STORE_NAME} is an internal system store")
        s_target = normalize_target(source_target)
        l_target = normalize_target(linked_target)
        source_key = compose_registry_key(source_resource, s_target)
        linked_key = compose_registry_key(linked_resource, l_target)
        owner = self._lookup_direct(source_resource, s_target)
        if owner is None:
            raise Refused(404, "schema.not_found", f"Source schema not found: {source_key}")
        if owner.read_only:
            raise SchemaValidation(f"{source_key} is itself a read-only linked schema")
        self._ensure_store_exists()
        next_targets = list(dict.fromkeys([*owner.linked_targets, linked_key]))
        now_ns = time.time_ns()
        updated_owner = SchemaEntry(
            key=owner.key,
            resource=owner.resource,
            target=owner.target,
            type=owner.type,
            compatibility=owner.compatibility,
            version=owner.version,
            definition=owner.definition,
            updated_at_ns=now_ns,
            versions=owner.versions,
            read_only=False,
            source_key=None,
            source_cluster=None,
            linked_targets=next_targets,
        )
        self._put_entry(source_key, updated_owner)
        validator = compile_validator(updated_owner.type, updated_owner.definition)
        self._slot_cache[source_key] = (updated_owner, validator, time.monotonic() + self._cache_ttl)
        copy_entry = SchemaEntry(
            key=linked_key,
            resource=linked_key.split("|", 1)[0],
            target=l_target,
            type=updated_owner.type,
            compatibility=updated_owner.compatibility,
            version=updated_owner.version,
            definition=updated_owner.definition,
            updated_at_ns=now_ns,
            versions=updated_owner.versions,
            read_only=True,
            source_key=source_key,
            source_cluster=None,
            linked_targets=[],
        )
        self._put_entry(linked_key, copy_entry)
        self._slot_cache[linked_key] = (copy_entry, validator, time.monotonic() + self._cache_ttl)
        return copy_entry

    def unlink_schema(
        self, source_resource: str, source_target: Any, linked_resource: str, linked_target: Any
    ) -> SchemaEntry:
        s_target = normalize_target(source_target)
        l_target = normalize_target(linked_target)
        source_key = compose_registry_key(source_resource, s_target)
        linked_key = compose_registry_key(linked_resource, l_target)
        owner = self._lookup_direct(source_resource, s_target)
        if owner is None:
            raise Refused(404, "schema.not_found", f"Source schema not found: {source_key}")
        self._ensure_store_exists()
        next_targets = [k for k in owner.linked_targets if k != linked_key]
        updated_owner = SchemaEntry(
            key=owner.key,
            resource=owner.resource,
            target=owner.target,
            type=owner.type,
            compatibility=owner.compatibility,
            version=owner.version,
            definition=owner.definition,
            updated_at_ns=time.time_ns(),
            versions=owner.versions,
            read_only=False,
            source_key=None,
            source_cluster=None,
            linked_targets=next_targets,
        )
        self._put_entry(source_key, updated_owner)
        self.remove_schema(linked_resource, l_target)
        return updated_owner

    def replicate_entry(self, source_entry: SchemaEntry, source_cluster: str) -> SchemaEntry:
        self._ensure_store_exists()
        replica = SchemaEntry(
            key=source_entry.key,
            resource=source_entry.resource,
            target=source_entry.target,
            type=source_entry.type,
            compatibility=source_entry.compatibility,
            version=source_entry.version,
            definition=source_entry.definition,
            updated_at_ns=time.time_ns(),
            versions=source_entry.versions,
            read_only=True,
            source_key=source_entry.source_key or source_entry.key,
            source_cluster=source_cluster,
            linked_targets=[],
        )
        self._put_entry(replica.key, replica)
        validator = compile_validator(replica.type, replica.definition)
        self._slot_cache[replica.key] = (replica, validator, time.monotonic() + self._cache_ttl)
        return replica

    def update_compatibility(self, resource: str, target: Any, compatibility: Any) -> SchemaEntry:
        norm_target = normalize_target(target)
        reg_key = compose_registry_key(resource, norm_target)
        existing = self._lookup_direct(resource, norm_target)
        if existing is None:
            raise Refused(404, "schema.not_found", f"Schema not found for {reg_key}")
        mode = SchemaCompatibility(compatibility.value if isinstance(compatibility, Enum) else str(compatibility).upper())
        updated = SchemaEntry(
            key=existing.key,
            resource=existing.resource,
            target=existing.target,
            type=existing.type,
            compatibility=mode,
            version=existing.version,
            definition=existing.definition,
            updated_at_ns=time.time_ns(),
            versions=existing.versions,
        )
        self._put_entry(reg_key, updated)
        self._slot_cache[reg_key] = (updated, compile_validator(updated.type, updated.definition), time.monotonic() + self._cache_ttl)
        return updated

    def remove_schema(self, resource: str, target: Any) -> bool:
        norm_target = normalize_target(target)
        reg_key = compose_registry_key(resource, norm_target)
        existing = self._lookup_direct(resource, norm_target)
        if existing is None:
            self._slot_cache.pop(reg_key, None)
            return False
        self._ensure_store_exists()
        self._transport.post(
            "/v1/state-stores/mutate",
            {
                "store": SCHEMA_STORE_NAME,
                "mutation_id": str(uuid.uuid4()),
                "op": {
                    "kind": "delete_row",
                    "key_base64": base64.b64encode(reg_key.encode("utf-8")).decode("ascii"),
                },
            },
        )
        self._slot_cache.pop(reg_key, None)
        return True

    def list_schemas(self) -> List[SchemaEntry]:
        out: List[SchemaEntry] = []
        after_key_b64: Optional[str] = None
        while True:
            body: Dict[str, Any] = {"store": SCHEMA_STORE_NAME, "limit": 256}
            if after_key_b64:
                body["after_key_base64"] = after_key_b64
            try:
                resp = self._transport.post("/v1/state-stores/iterate", body)
            except (Refused, Unavailable) as exc:
                msg = str(exc).lower()
                if "does not exist" in msg or "not found" in msg or "no mutation-journal" in msg:
                    return []
                raise
            rows = resp.get("rows") if isinstance(resp, dict) else []
            if not isinstance(rows, list) or not rows:
                break
            for row in rows:
                try:
                    k = base64.b64decode(row["key_base64"]).decode("utf-8")
                    p = base64.b64decode(row["payload_base64"]).decode("utf-8")
                    out.append(_parse_entry_wire(k, json.loads(p)))
                except Exception:
                    pass
            next_k = resp.get("next_after_key_base64")
            if not next_k:
                break
            after_key_b64 = str(next_k)
        return sorted(out, key=lambda e: e.key)

    def _put_entry(self, reg_key: str, entry: SchemaEntry) -> None:
        payload = json.dumps(_serialize_entry_wire(entry)).encode("utf-8")
        self._transport.post(
            "/v1/state-stores/mutate",
            {
                "store": SCHEMA_STORE_NAME,
                "mutation_id": str(uuid.uuid4()),
                "op": {
                    "kind": "put_row",
                    "key_base64": base64.b64encode(reg_key.encode("utf-8")).decode("ascii"),
                    "payload_base64": base64.b64encode(payload).decode("ascii"),
                },
            },
        )

    def _ensure_store_exists(self) -> None:
        if self._store_ensured:
            return
        try:
            self._transport.post(
                "/v1/admin/commands",
                {
                    "request_id": str(uuid.uuid4()),
                    "commands": [{"command": "create_domain", "name": SCHEMA_STORE_DOMAIN}],
                },
            )
        except WhitewaterError as exc:
            if "exist" not in str(exc).lower():
                raise
        try:
            self._transport.post(
                "/v1/admin/commands",
                {
                    "request_id": str(uuid.uuid4()),
                    "commands": [
                        {
                            "command": "define_state_store",
                            "name": SCHEMA_STORE_NAME,
                            "source": {"kind": "manual"},
                            "named_keys": [],
                        }
                    ],
                },
            )
        except WhitewaterError as exc:
            if "exist" not in str(exc).lower():
                raise
        self._store_ensured = True
