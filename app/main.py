"""Financial Conversion API v0.2

Upload -> extract -> normalise to facts -> map to taxonomy concepts -> build XBRL instance
-> flag everything a human must confirm.

Safety rule: a fact is only written to the instance when its concept maps to an element
that exists in the taxonomy files you have loaded. Everything else goes to `unmapped`.
"""
import asyncio
import csv
import hashlib
import hmac
import io
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager, closing
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Optional
from xml.etree import ElementTree as ET

from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, UploadFile
from fastapi.responses import JSONResponse, Response

MAX_UPLOAD = int(os.getenv("MAX_UPLOAD_BYTES", "25000000"))
CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "2")))
TIMEOUT = max(1, int(os.getenv("JOB_TIMEOUT_SECONDS", "120")))
API_KEY = os.getenv("API_KEY", "")
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data")).resolve()
CONFIG_PATH = Path(os.getenv("CONFIG_PATH", "./concept_map.json"))
TAXONOMY_ROOT = Path(os.getenv("TAXONOMY_DIR", "./taxonomies"))
DB_PATH = DATA_DIR / "jobs.db"
LOCK = threading.Lock()
queue: "asyncio.Queue[str]" = asyncio.Queue()

NS_XBRLI = "http://www.xbrl.org/2003/instance"
NS_LINK = "http://www.xbrl.org/2003/linkbase"
NS_XLINK = "http://www.w3.org/1999/xlink"
NS_ISO = "http://www.xbrl.org/2003/iso4217"


# ---------- persistence ----------
def _db():
    return closing(sqlite3.connect(DB_PATH, timeout=10))


def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "uploads").mkdir(exist_ok=True)
    with LOCK, _db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        c.commit()


def save(job: dict):
    with LOCK, _db() as c:
        c.execute("INSERT OR REPLACE INTO jobs VALUES(?,?)", (job["id"], json.dumps(job, default=str)))
        c.commit()


def load(jid: str) -> Optional[dict]:
    with LOCK, _db() as c:
        row = c.execute("SELECT body FROM jobs WHERE id=?", (jid,)).fetchone()
    return json.loads(row[0]) if row else None


def pending_ids():
    with LOCK, _db() as c:
        rows = c.execute("SELECT id, body FROM jobs").fetchall()
    return [r[0] for r in rows if json.loads(r[1]).get("status") in ("queued", "processing")]


# ---------- config / taxonomy ----------
@lru_cache(maxsize=1)
def config() -> dict:
    return json.loads(CONFIG_PATH.read_text("utf-8")) if CONFIG_PATH.exists() else {"taxonomies": {}}


def tax_cfg(name: str) -> dict:
    cfg = config().get("taxonomies", {}).get(name)
    if not cfg:
        raise HTTPException(400, f"unknown taxonomy '{name}'. Known: {list(config().get('taxonomies', {}))}")
    return cfg


@lru_cache(maxsize=8)
def load_elements(name: str) -> frozenset:
    """Element local names found in the .xsd files under TAXONOMY_DIR/<name>."""
    root = TAXONOMY_ROOT / tax_cfg(name).get("path", name)
    found = set()
    if root.exists():
        pat = re.compile(r"<(?:\w+:)?element\b[^>]*?\bname=\"([^\"]+)\"")
        for xsd in root.rglob("*.xsd"):
            found.update(pat.findall(xsd.read_text("utf-8", errors="ignore")))
    return frozenset(found)


def norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(s).lower()).strip()


# ---------- extraction ----------
PERIOD = re.compile(r"^FY\s?(\d{4})[-/](\d{2,4})$", re.I)
LABEL_KEYS = ("metric", "line_item", "particulars", "item", "label")


def parse_number(v) -> Optional[Decimal]:
    s = str(v).strip().replace(",", "")
    if not s or s in {"-", "--", "NA", "N/A", "nil"}:
        return None
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()")
    try:
        d = Decimal(s)
    except InvalidOperation:
        return None
    return -d if neg else d


def rows_to_facts(rows: list, default_label: str):
    facts, warnings = [], []
    for row in rows:
        row = {str(k).strip(): v for k, v in row.items() if k is not None}
        label = next((str(row[k]) for k in LABEL_KEYS if row.get(k)), default_label or "UNSPECIFIED")
        ids = {k: v for k, v in row.items() if not PERIOD.match(k) and k not in LABEL_KEYS}
        for col, raw in row.items():
            m = PERIOD.match(col)
            if not m:
                continue
            val = parse_number(raw)
            if val is None:
                continue
            end_year = int(m[1]) + 1
            facts.append({"label": label, "value": str(val), "start": f"{end_year - 1}-04-01",
                          "end": f"{end_year}-03-31", "period_col": col, "ids": ids})
    if not facts:
        warnings.append("no period columns like 'FY2024-25' found; table kept raw for review")
    return facts, warnings


def extract(name: str, data: bytes, default_label: str) -> dict:
    n = name.lower()
    out = {"facts": [], "tables": [], "warnings": []}
    if n.endswith(".json"):
        obj = json.loads(data.decode("utf-8", "replace"))
        rows = obj if isinstance(obj, list) else obj.get("rows", [obj])
        out["facts"], out["warnings"] = rows_to_facts(rows, default_label)
    elif n.endswith(".csv"):
        rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig", "replace"))))
        out["facts"], out["warnings"] = rows_to_facts(rows, default_label)
    elif n.endswith((".xlsx", ".xlsm")):
        import openpyxl  # lazy imports keep the base image light
        wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
        ws = wb.worksheets[0]
        it = ws.iter_rows(values_only=True)
        head = [str(h) if h is not None else "" for h in next(it, [])]
        rows = [dict(zip(head, r)) for r in it]
        out["facts"], out["warnings"] = rows_to_facts(rows, default_label)
    elif n.endswith(".pdf"):
        import pdfplumber
        with pdfplumber.open(io.BytesIO(data)) as pdf:
            for i, page in enumerate(pdf.pages[:60]):
                for t in page.extract_tables():
                    out["tables"].append({"page": i + 1, "rows": t})
        if not out["tables"]:
            out["warnings"].append("no tables found; likely a scanned PDF. OCR is not implemented yet")
        else:
            out["warnings"].append("PDF tables extracted raw; line-item mapping needs review")
    else:
        out["warnings"].append(f"unsupported file type: {name}")
    return out


# ---------- mapping + XBRL ----------
def build(job: dict, extracted: dict) -> dict:
    cfg = tax_cfg(job["taxonomy"])
    ns_map = cfg.get("namespaces", {})
    elements = load_elements(job["taxonomy"])
    issues = list(extracted["warnings"])
    if not elements:
        issues.append(f"taxonomy files not found in {TAXONOMY_ROOT / job['taxonomy']}; concept names unverified")
    if job.get("scale") is None:
        issues.append("scale not supplied (e.g. 10000000 for rupees crore); values are NOT converted")
    if not job.get("entity_id"):
        issues.append("entity_id (CIN or scrip code) not supplied")
    if not cfg.get("schema_ref"):
        issues.append("schema_ref missing in concept_map.json")

    aliases = {norm(k): v for k, v in {**cfg.get("aliases", {}), **job.get("overrides", {})}.items()}
    mapped, unmapped = [], {}
    for f in extracted["facts"]:
        q = aliases.get(norm(f["label"]))
        prefix, _, local = (q or "").partition(":")
        if not q or not local:
            unmapped[f["label"]] = "no mapping"
        elif prefix not in ns_map:
            unmapped[f["label"]] = f"namespace for prefix '{prefix}' not configured"
        elif elements and local not in elements:
            unmapped[f["label"]] = f"'{q}' not found in loaded taxonomy"
        else:
            mapped.append((f, prefix, local))
    for lbl, why in unmapped.items():
        issues.append(f"unmapped: '{lbl}' ({why})")
    bases = {f["ids"].get("basis") for f in extracted["facts"] if f["ids"].get("basis")}
    if len(bases) > 1:
        issues.append(f"multiple bases in one file {sorted(bases)}; standalone and consolidated need separate instances")

    xml = None
    if mapped:
        for p, uri in ns_map.items():
            ET.register_namespace(p, uri)
        ET.register_namespace("xbrli", NS_XBRLI)
        ET.register_namespace("link", NS_LINK)
        ET.register_namespace("xlink", NS_XLINK)
        ET.register_namespace("iso4217", NS_ISO)
        root = ET.Element(f"{{{NS_XBRLI}}}xbrl")
        ET.SubElement(root, f"{{{NS_LINK}}}schemaRef",
                      {f"{{{NS_XLINK}}}type": "simple", f"{{{NS_XLINK}}}href": cfg.get("schema_ref", "")})
        ctx_ids = {}
        for f, _, _ in mapped:
            key = (f["start"], f["end"])
            if key in ctx_ids:
                continue
            cid = f"D{f['start']}_{f['end']}".replace("-", "")
            ctx_ids[key] = cid
            c = ET.SubElement(root, f"{{{NS_XBRLI}}}context", {"id": cid})
            ent = ET.SubElement(c, f"{{{NS_XBRLI}}}entity")
            ident = ET.SubElement(ent, f"{{{NS_XBRLI}}}identifier", {"scheme": cfg.get("entity_scheme", "urn:entity")})
            ident.text = str(job.get("entity_id") or "UNKNOWN")
            per = ET.SubElement(c, f"{{{NS_XBRLI}}}period")
            ET.SubElement(per, f"{{{NS_XBRLI}}}startDate").text = f["start"]
            ET.SubElement(per, f"{{{NS_XBRLI}}}endDate").text = f["end"]
        unit = ET.SubElement(root, f"{{{NS_XBRLI}}}unit", {"id": "INR"})
        ET.SubElement(unit, f"{{{NS_XBRLI}}}measure").text = "iso4217:INR"
        scale = Decimal(str(job["scale"])) if job.get("scale") is not None else Decimal(1)
        for f, prefix, local in mapped:
            el = ET.SubElement(root, f"{{{ns_map[prefix]}}}{local}",
                               {"contextRef": ctx_ids[(f["start"], f["end"])], "unitRef": "INR", "decimals": "0"})
            el.text = str(int(Decimal(f["value"]) * scale))
        xml = '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="unicode")

    status = "ready_for_validation" if (xml and not issues) else "review_required"
    return {
        "job_id": job["id"], "taxonomy": job["taxonomy"], "status": status, "xbrl": xml,
        "mapped_facts": len(mapped), "unmapped": unmapped, "issues": issues,
        "extracted": extracted["facts"], "tables": extracted["tables"],
        "note": "ready_for_validation means mapped and complete, NOT valid. "
                "Run the Arelle / MCA validation tool before filing.",
    }


def process(job: dict, data: Optional[bytes]) -> dict:
    if data is not None:
        extracted = extract(job["filename"], data, job.get("metric") or "")
        job["extracted"] = {k: extracted[k] for k in ("facts", "tables", "warnings")}
    return build(job, job["extracted"])


# ---------- API ----------
def auth(x_api_key: Optional[str] = Header(None)):
    if API_KEY and not hmac.compare_digest(x_api_key or "", API_KEY):
        raise HTTPException(401, "invalid api key")


@asynccontextmanager
async def lifespan(_):
    init_db()
    workers = [asyncio.create_task(worker()) for _ in range(CONCURRENCY)]
    for jid in pending_ids():
        await queue.put(jid)
    yield
    for w in workers:
        w.cancel()


app = FastAPI(title="Financial Conversion API", version="0.2.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "service": "financial-conversion"}


@app.post("/v1/jobs", status_code=202, dependencies=[Depends(auth)])
async def create_job(
    file: UploadFile = File(...),
    taxonomy: str = Form("mca_ind_as"),
    scale: Optional[int] = Form(None),
    entity_id: Optional[str] = Form(None),
    metric: Optional[str] = Form(None),
):
    if not file.filename:
        raise HTTPException(400, "filename required")
    tax_cfg(taxonomy)
    data = await file.read(MAX_UPLOAD + 1)
    if len(data) > MAX_UPLOAD:
        raise HTTPException(413, "file exceeds upload limit")
    jid = str(uuid.uuid4())
    digest = hashlib.sha256(data).hexdigest()
    (DATA_DIR / "uploads" / jid).write_bytes(data)
    save({"id": jid, "status": "queued", "filename": file.filename, "content_type": file.content_type,
          "sha256": digest, "taxonomy": taxonomy, "scale": scale, "entity_id": entity_id,
          "metric": metric, "overrides": {}, "created_at": time.time()})
    await queue.put(jid)
    return {"job_id": jid, "status": "queued", "sha256": digest}


@app.get("/v1/jobs/{jid}", dependencies=[Depends(auth)])
async def job_status(jid: str):
    job = load(jid)
    if not job:
        raise HTTPException(404, "job not found")
    return {k: v for k, v in job.items() if k not in ("result", "extracted")}


@app.get("/v1/jobs/{jid}/result", dependencies=[Depends(auth)])
async def job_result(jid: str):
    job = load(jid)
    if not job:
        raise HTTPException(404, "job not found")
    if job["status"] != "completed":
        return JSONResponse({k: v for k, v in job.items() if k != "extracted"}, status_code=409)
    return job["result"]


@app.post("/v1/jobs/{jid}/review", dependencies=[Depends(auth)])
async def review(jid: str, body: dict):
    """Body: {"mappings": {"Revenue": "in-capmkt:RevenueFromOperations"}, "scale": 10000000, "entity_id": "..."}"""
    job = load(jid)
    if not job or "extracted" not in job:
        raise HTTPException(404, "job not found or not yet extracted")
    job["overrides"].update(body.get("mappings", {}))
    for k in ("scale", "entity_id"):
        if body.get(k) is not None:
            job[k] = body[k]
    job["result"] = process(job, None)
    job["status"] = "completed"
    save(job)
    return job["result"]


@app.get("/v1/jobs/{jid}/xbrl", dependencies=[Depends(auth)])
async def job_xbrl(jid: str):
    job = load(jid)
    xml = (job or {}).get("result", {}).get("xbrl")
    if not xml:
        raise HTTPException(409, "no XBRL instance yet; see /result for issues")
    return Response(xml, media_type="application/xml")


@app.get("/v1/taxonomies/{name}/elements", dependencies=[Depends(auth)])
async def search_elements(name: str, q: str = ""):
    """Helps you fill concept_map.json: search element names in the loaded taxonomy."""
    tax_cfg(name)
    els = sorted(e for e in load_elements(name) if norm(q).replace(" ", "") in e.lower())
    return {"taxonomy": name, "loaded": len(load_elements(name)), "matches": els[:100]}


async def worker():
    while True:
        jid = await queue.get()
        job = load(jid)
        try:
            if not job:
                continue
            job["status"] = "processing"
            save(job)
            data = (DATA_DIR / "uploads" / jid).read_bytes()
            job["result"] = await asyncio.wait_for(asyncio.to_thread(process, job, data), TIMEOUT)
            job.update(status="completed", completed_at=time.time())
        except asyncio.TimeoutError:
            job.update(status="failed", error="job timeout")
        except Exception as exc:  # noqa: BLE001
            if job:
                job.update(status="failed", error=str(exc)[:500])
        finally:
            if job:
                save(job)
            queue.task_done()
