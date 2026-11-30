#!/usr/bin/env python3
"""Ingesta de ofertas, noticias y resoluciones de candidaturas en ficheros JSONL mensuales.

Uso:
  python ingest.py ofertas      inbox/ofertas.json       # ofertas extraídas del mail diario
  python ingest.py noticias     inbox/noticias.json      # noticias extraídas del mail diario
  python ingest.py resoluciones inbox/resoluciones.json  # bloque JSON del mail semanal de resoluciones
  python ingest.py estado linkedin:4484715007 aplicada --nota "CV v3"

El script hace la parte determinista: limpia URLs, calcula ids, valida contra
schemas/, descarta duplicados (contra todo el histórico y dentro del lote) y
añade al fichero <tipo>/<YYYY-MM>.jsonl según fecha_email.
Las resoluciones se vinculan a su oferta original (campo oferta_id): por job_id
de LinkedIn si lo traen y, si no, por empresa + puesto contra ofertas/.
Solo usa la librería estándar.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import unicodedata
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
TZ = ZoneInfo("Europe/Madrid")
ESTADOS = {"vista", "interesante", "aplicada", "entrevista", "oferta", "rechazada", "descartada"}
TRACKING_PARAMS = re.compile(r"^(utm_|ref|refId|trackingId|trk|fbclid|gclid|source$|ust$|sa$|usg$)", re.I)

JSON_TYPES = {"string": str, "boolean": bool, "integer": int, "array": list, "object": dict, "null": type(None)}


# ---------- utilidades ----------

def clean_url(url: str) -> str:
    """Quita la redirección de Gmail (google.com/url?q=...) y parámetros de tracking."""
    url = url.strip().strip("<>()[]")
    parts = urlsplit(url)
    if parts.netloc.endswith("google.com") and parts.path == "/url":
        q = dict(parse_qsl(parts.query)).get("q")
        if q:
            url = unquote(q)
            parts = urlsplit(url)
    scheme = "https" if parts.scheme in ("http", "https", "") else parts.scheme
    netloc = parts.netloc.lower().removeprefix("www.") if "linkedin" in parts.netloc else parts.netloc.lower()
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query) if not TRACKING_PARAMS.match(k)])
    path = parts.path
    if "linkedin.com" in netloc:
        netloc = "www.linkedin.com"
        m = re.search(r"/jobs/view/(?:[^/]*?-)?(\d+)", path)
        if m:
            path, query = f"/jobs/view/{m.group(1)}/", ""
    return urlunsplit((scheme, netloc, path, query, ""))


def short_hash(text: str) -> str:
    return hashlib.sha1(text.encode()).hexdigest()[:16]


def domain(url: str) -> str:
    return urlsplit(url).netloc.lower().removeprefix("www.")


def now_iso() -> str:
    return datetime.now(TZ).isoformat(timespec="seconds")


def validate(record: dict, schema: dict, path: str = "") -> list[str]:
    """Validador mínimo: required, tipos y additionalProperties=false."""
    errors = []
    for key in schema.get("required", []):
        if record.get(key) in (None, ""):
            errors.append(f"{path}{key}: obligatorio")
    props = schema.get("properties", {})
    if schema.get("additionalProperties") is False:
        errors += [f"{path}{k}: campo no permitido" for k in record if k not in props]
    for key, value in record.items():
        spec = props.get(key)
        if not spec:
            continue
        types = spec["type"] if isinstance(spec["type"], list) else [spec["type"]]
        ok = any(isinstance(value, JSON_TYPES[t]) and not (t == "integer" and isinstance(value, bool)) for t in types)
        if not ok:
            errors.append(f"{path}{key}: se esperaba {types}, llegó {type(value).__name__}")
        elif isinstance(value, dict) and "properties" in spec:
            errors += validate(value, spec, f"{path}{key}.")
    if errors == [] and "fecha_email" in record and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", record["fecha_email"]):
        errors.append(f"{path}fecha_email: formato YYYY-MM-DD")
    return errors


def existing_ids(folder: Path) -> set[str]:
    ids = set()
    for f in folder.glob("*.jsonl"):
        for line in f.read_text(encoding="utf-8").splitlines():
            if line.strip():
                ids.add(json.loads(line)["id"])
    return ids


# ---------- normalización por tipo ----------

def normalize_oferta(raw: dict, ts: str) -> dict:
    rec = {k: (v.strip() if isinstance(v, str) else v) for k, v in raw.items()}
    rec["url"] = clean_url(rec["url"])
    m = re.search(r"linkedin\.com/jobs/view/(\d+)", rec["url"])
    if m:
        rec.setdefault("fuente", "linkedin")
        rec["job_id"] = m.group(1)
        rec["id"] = f"linkedin:{m.group(1)}"
    else:
        rec.setdefault("fuente", domain(rec["url"]).split(".")[-2] if "." in domain(rec["url"]) else "desconocida")
        rec.setdefault("job_id", None)
        rec["id"] = f"url:{short_hash(rec['url'])}"
    rec.setdefault("solicitud_sencilla", False)
    rec.setdefault("email_id", None)
    rec["fecha_ingesta"] = ts
    return rec


def normalize_noticia(raw: dict, ts: str) -> dict:
    rec = {k: (v.strip() if isinstance(v, str) else v) for k, v in raw.items()}
    rec["url"] = clean_url(rec["url"])
    rec["id"] = short_hash(rec["url"])
    rec["dominio"] = domain(rec["url"])
    fuentes = []
    for u in rec.get("fuentes") or []:
        cu = clean_url(u)
        if cu not in fuentes:
            fuentes.append(cu)
    rec["fuentes"] = fuentes
    post = rec.get("post")
    if post:
        post["hashtags"] = [h.lstrip("#").strip() for h in post.get("hashtags", []) if h.strip("# ")]
    rec.setdefault("post", None)
    rec.setdefault("email_id", None)
    rec["fecha_ingesta"] = ts
    return rec


# ---------- resoluciones y vinculación con ofertas ----------

RESULTADOS = {"descartado", "avanza", "entrevista", "prueba_tecnica", "oferta", "proceso_cerrado", "feedback", "otro"}
CAMPOS_RESOLUCION = ("fecha_email", "empresa", "puesto", "resultado", "fuente", "canal", "job_id", "remitente",
                     "asunto", "resumen", "requiere_accion", "email_id", "thread_id", "gmail_url")
SUFIJOS_LEGALES = {"sl", "slu", "sa", "sau", "sll", "s", "l", "a", "u", "gmbh", "inc", "ltd", "llc", "sas", "bv", "plc"}
_OFERTAS: list[dict] | None = None


def _ascii_tokens(text: str | None) -> list[str]:
    text = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode().lower()
    text = re.sub(r"\(\s*(?:[a-z]{1,2}\s*/\s*)+[a-z]{1,2}\s*\)", " ", text)  # solo marcas de género: (m/f/d), (H/M/X)
    return re.sub(r"[^a-z0-9]+", " ", text).split()


def norm_empresa(text: str | None) -> str:
    toks = _ascii_tokens((text or "").split(" | ")[0])  # 'Claire Joster | People first'
    while len(toks) > 1 and toks[-1] in SUFIJOS_LEGALES:
        toks.pop()
    return " ".join(toks)


def norm_puesto(text: str | None) -> str:
    return " ".join(_ascii_tokens(text))


def misma_empresa(a: str, b: str) -> bool:
    """'safeguard global' ~ 'safeguard global staff leasing spain', 'accenture' ~ 'accenture espana'."""
    return bool(a and b) and (a == b or a.startswith(b + " ") or b.startswith(a + " "))


def puesto_contenido(a: str, b: str) -> bool:
    """Un título dentro del otro (p. ej. con un código de referencia delante), pero sin que un
    'Data Engineer' genérico case con 'Data Engineer - Data Modeling (Snowflake, dbt)'."""
    corto, largo = sorted((a.split(), b.split()), key=len)
    return len(corto) >= 2 and len(corto) >= 0.6 * len(largo) and f" {' '.join(corto)} " in f" {' '.join(largo)} "


def ofertas_index() -> list[dict]:
    global _OFERTAS
    if _OFERTAS is None:
        _OFERTAS = []
        for f in sorted((ROOT / "ofertas").glob("*.jsonl")):
            for line in f.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    o = json.loads(line)
                    _OFERTAS.append({"id": o["id"], "fecha_email": o["fecha_email"],
                                     "empresa": norm_empresa(o["empresa"]), "puesto": norm_puesto(o["puesto"])})
    return _OFERTAS


def _mas_reciente(ofertas: list[dict], fecha: str) -> dict:
    """La oferta más reciente recibida antes (o el mismo día) de la resolución; si no hay, la más reciente."""
    previas = [o for o in ofertas if o["fecha_email"] <= fecha] or ofertas
    return max(previas, key=lambda o: o["fecha_email"])


def vincular(rec: dict) -> tuple[str | None, str | None, list[str]]:
    """Devuelve (oferta_id, match, candidatos). match: job_id | empresa_puesto | empresa | None."""
    ofertas = ofertas_index()
    if rec.get("job_id"):
        oid = f"linkedin:{rec['job_id']}"
        if any(o["id"] == oid for o in ofertas):
            return oid, "job_id", [oid]
    empresa = norm_empresa(rec.get("empresa"))
    de_empresa = [o for o in ofertas if misma_empresa(o["empresa"], empresa)]
    if not de_empresa:
        return None, None, []
    puesto = norm_puesto(rec.get("puesto"))
    if puesto:
        for criterio in (lambda o: o["puesto"] == puesto, lambda o: puesto_contenido(o["puesto"], puesto)):
            hits = [o for o in de_empresa if criterio(o)]
            if hits and len({o["puesto"] for o in hits}) == 1:  # un único puesto (puede estar republicado)
                return _mas_reciente(hits, rec["fecha_email"])["id"], "empresa_puesto", [o["id"] for o in hits]
            if hits:  # varios puestos distintos encajan: no se elige
                return None, None, [o["id"] for o in hits][:10]
    if not puesto and len(de_empresa) == 1:  # solo si el correo no dice el puesto
        return de_empresa[0]["id"], "empresa", [de_empresa[0]["id"]]
    return None, None, [o["id"] for o in de_empresa][:10]


def normalize_resolucion(raw: dict, ts: str) -> dict:
    raw = dict(raw)
    if "fecha_email" not in raw and "fecha" in raw:
        raw["fecha_email"] = raw["fecha"]
    rec = {k: (raw[k].strip() if isinstance(raw.get(k), str) else raw.get(k)) for k in CAMPOS_RESOLUCION}
    rec["email_id"] = rec["email_id"] or raw["email_id"]  # KeyError → inválida
    if rec["resultado"] not in RESULTADOS:
        raise ValueError(f"resultado '{rec['resultado']}' no es uno de {sorted(RESULTADOS)}")
    rec["job_id"] = str(rec["job_id"]).strip() if rec.get("job_id") not in (None, "") else None
    rec["fuente"] = (rec.get("fuente") or ("linkedin" if rec["job_id"] else (rec.get("canal") or "desconocida"))).lower()
    rec["puesto"] = rec.get("puesto") or None
    rec["requiere_accion"] = bool(rec.get("requiere_accion"))
    if rec.get("gmail_url"):  # el texto plano de Gmail envuelve los enlaces en google.com/url?q=...
        parts = urlsplit(rec["gmail_url"])
        if parts.netloc.endswith("google.com") and parts.path == "/url":
            rec["gmail_url"] = dict(parse_qsl(parts.query)).get("q", rec["gmail_url"])
    rec["id"] = f"gmail:{rec['email_id']}"
    rec["oferta_id"], rec["match"], rec["candidatos"] = vincular(rec)
    rec["fecha_ingesta"] = ts
    return rec


NORMALIZERS = {"ofertas": normalize_oferta, "noticias": normalize_noticia, "resoluciones": normalize_resolucion}
SCHEMAS = {"ofertas": "oferta.schema.json", "noticias": "noticia.schema.json", "resoluciones": "resolucion.schema.json"}


# ---------- comandos ----------

def cmd_ingest(tipo: str, input_path: Path) -> int:
    schema = json.loads((ROOT / "schemas" / SCHEMAS[tipo]).read_text(encoding="utf-8"))
    folder = ROOT / tipo
    folder.mkdir(exist_ok=True)
    raws = json.loads(input_path.read_text(encoding="utf-8"))
    if not isinstance(raws, list):
        print("El fichero de entrada debe ser una lista JSON", file=sys.stderr)
        return 2

    seen = existing_ids(folder)
    ts = now_iso()
    nuevos, duplicados, invalidos = {}, 0, []
    for i, raw in enumerate(raws):
        try:
            rec = NORMALIZERS[tipo](raw, ts)
        except (KeyError, AttributeError) as e:
            invalidos.append(f"#{i}: falta {e}")
            continue
        except ValueError as e:
            invalidos.append(f"#{i}: {e}")
            continue
        errs = validate(rec, schema)
        if errs:
            invalidos.append(f"#{i} ({rec.get('url') or rec.get('id', '?')}): " + "; ".join(errs))
            continue
        if rec["id"] in seen:
            duplicados += 1
            continue
        seen.add(rec["id"])
        nuevos.setdefault(rec["fecha_email"][:7], []).append(rec)

    for month, recs in sorted(nuevos.items()):
        with (folder / f"{month}.jsonl").open("a", encoding="utf-8") as f:
            for rec in recs:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    total = sum(len(v) for v in nuevos.values())
    print(f"{tipo}: {total} nuevas, {duplicados} duplicadas, {len(invalidos)} inválidas")
    if tipo == "resoluciones" and total:
        recs = [r for v in nuevos.values() for r in v]
        por_match = {m: sum(1 for r in recs if r["match"] == m) for m in ("job_id", "empresa_puesto", "empresa")}
        sin = [r for r in recs if not r["oferta_id"]]
        print("  vinculadas: " + ", ".join(f"{n} por {m}" for m, n in por_match.items() if n)
              + f"; sin vincular: {len(sin)}")
        for r in sin:
            extra = f" (candidatas: {', '.join(r['candidatos'])})" if r["candidatos"] else ""
            print(f"  SIN VINCULAR {r['empresa']} — {r['puesto'] or 'puesto no indicado'}{extra}")
    for msg in invalidos:
        print(f"  INVÁLIDA {msg}", file=sys.stderr)
    return 1 if invalidos else 0


def cmd_estado(oferta_id: str, estado: str, nota: str | None) -> int:
    if estado not in ESTADOS:
        print(f"Estado no válido. Usa uno de: {', '.join(sorted(ESTADOS))}", file=sys.stderr)
        return 2
    if oferta_id not in existing_ids(ROOT / "ofertas"):
        print(f"No existe ninguna oferta con id {oferta_id}", file=sys.stderr)
        return 2
    folder = ROOT / "seguimiento"
    folder.mkdir(exist_ok=True)
    evento = {"id": oferta_id, "estado": estado, "fecha": now_iso(), "nota": nota}
    with (folder / "candidaturas.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(evento, ensure_ascii=False) + "\n")
    print(f"{oferta_id} → {estado}")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for tipo in NORMALIZERS:
        s = sub.add_parser(tipo)
        s.add_argument("input", type=Path)
    s = sub.add_parser("estado")
    s.add_argument("id")
    s.add_argument("estado")
    s.add_argument("--nota")
    a = p.parse_args()
    if a.cmd == "estado":
        return cmd_estado(a.id, a.estado, a.nota)
    return cmd_ingest(a.cmd, a.input)


if __name__ == "__main__":
    sys.exit(main())
