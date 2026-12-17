import asyncio
import csv
import hashlib
import io
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Header, HTTPException, UploadFile
from fastapi.responses import JSONResponse, Response

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
UPLOAD_DIR = DATA_DIR / "uploads"
RESULT_DIR = DATA_DIR / "results"
CONFIG_PATH = Path(os.getenv("CONFIG_PATH", "/app/concept_map.json"))
TAXONOMY_DIR = Path(os.getenv("TAXONOMY_DIR", "/app/taxonomies"))
MAX_UPLOAD = int(os.getenv("MAX_UPLOAD_BYTES", "25000000"))
TIMEOUT = int(os.getenv("JOB_TIMEOUT_SECONDS", "120"))
MAX_CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "2")))
API_KEY = os.getenv("API_KEY", "")

for directory in (DATA_DIR, UPLOAD_DIR, RESULT_DIR):
    directory.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="Financial Conversion API", version="0.4.2")
jobs: dict[str, dict[str, Any]] = {}
queue: asyncio.Queue = asyncio.Queue()


def load_config():
    if not CONFIG_PATH.is_file():
        return {"taxonomies": {}}
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def taxonomy_config(requested: str):
    config = load_config().get("taxonomies", {})
    if requested in config:
        return requested, config[requested]
    wanted = requested.lower().replace("_", "-")
    for key, value in config.items():
        candidates = {key.lower().replace("_", "-"), str(value.get("path", "")).lower().replace("_", "-")}
        aliases = value.get("aliases", {})
        candidates.update(str(x).lower().replace("_", "-") for x in aliases if str(x).lower().startswith("taxonomy:"))
        if wanted in candidates or wanted in str(value.get("namespace", "")).lower():
            return key, value
        if "in-bse-fin" in wanted and key == "mca_ind_as":
            return key, value
    known = sorted(config)
    raise HTTPException(400, f"unknown taxonomy '{requested}'. Known: {known}")


def qname_for(label: str, mapping: dict[str, Any]):
    aliases = mapping.get("aliases", {})
    if label in aliases:
        return aliases[label]
    normalized = re.sub(r"[^A-Za-z0-9]+", "", label).lower()
    for key, value in aliases.items():
        if re.sub(r"[^A-Za-z0-9]+", "", str(key)).lower() == normalized:
            return value
    return None


def xbrl_xml(job: dict[str, Any], mapped: list[dict[str, Any]]):
    taxonomy = job["taxonomy_config"]
    namespaces = taxonomy.get("namespaces", {})
    ns_attrs = " ".join(f'xmlns:{p}="{u}"' for p, u in namespaces.items())
    if "xbrli" not in namespaces:
        ns_attrs += ' xmlns:xbrli="http://www.xbrl.org/2003/instance"'
    if "link" not in namespaces:
        ns_attrs += ' xmlns:link="http://www.xbrl.org/2003/linkbase"'
    if "xlink" not in namespaces:
        ns_attrs += ' xmlns:xlink="http://www.w3.org/1999/xlink"'
    schema = taxonomy.get("schema_ref", "")
    entity = job.get("entity_id") or "UNKNOWN_ENTITY"
    contexts = {}
    facts = []
    for fact in mapped:
        context_id = "D" + fact["start"].replace("-", "") + "_" + fact["end"].replace("-", "")
        contexts[context_id] = (fact["start"], fact["end"])
        qname = fact["qname"]
        facts.append(f'<{qname} contextRef="{context_id}" unitRef="{fact["unit"]}" decimals="0">{fact["value"]}</{qname}>')
    context_xml = "".join(f'<xbrli:context id="{cid}"><xbrli:entity><xbrli:identifier scheme="{job.get("entity_scheme", "urn:in:cin")}">{entity}</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{start}</xbrli:startDate><xbrli:endDate>{end}</xbrli:endDate></xbrli:period></xbrli:context>' for cid, (start, end) in contexts.items())
    return f'<?xml version="1.0" encoding="UTF-8"?><xbrli:xbrl {ns_attrs}><link:schemaRef xlink:type="simple" xlink:href="{schema}"/><xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>{context_xml}{"".join(facts)}</xbrli:xbrl>'


@app.on_event("startup")
async def startup():
    for _ in range(MAX_CONCURRENCY):
        asyncio.create_task(worker())


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "service": "financial-conversion", "version": "0.4.2"}


@app.post("/v1/jobs", status_code=202)
async def create_job(file: UploadFile = File(...), taxonomy: str = "mca_ind_as", scale: str = "1", entity_id: str = "", x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    if API_KEY and not x_api_key or API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")
    key, tax = taxonomy_config(taxonomy)
    data = await file.read(MAX_UPLOAD + 1)
    if len(data) > MAX_UPLOAD:
        raise HTTPException(413, "file exceeds upload limit")
    job_id = str(uuid.uuid4())
    digest = hashlib.sha256(data).hexdigest()
    job = {"job_id": job_id, "taxonomy": key, "taxonomy_config": tax, "status": "queued", "filename": file.filename, "sha256": digest, "scale": scale, "entity_id": entity_id, "created_at": time.time()}
    jobs[job_id] = job
    (UPLOAD_DIR / f"{job_id}-{Path(file.filename or 'upload').name}").write_bytes(data)
    await queue.put((job_id, data))
    return {"job_id": job_id, "taxonomy": key, "status": "queued"}


@app.get("/v1/jobs/{job_id}")
async def job_status(job_id: str, x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")
    if job_id not in jobs:
        raise HTTPException(404, "job not found")
    return public_result(jobs[job_id])


@app.get("/v1/jobs/{job_id}/result")
async def job_result(job_id: str, x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    if job["status"] != "completed":
        return JSONResponse(public_result(job), status_code=409)
    return public_result(job)


@app.get("/v1/jobs/{job_id}/result.json")
async def result_json(job_id: str, x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    result = await job_result(job_id, x_api_key)
    if isinstance(result, JSONResponse):
        return result
    return JSONResponse(result)


@app.get("/v1/jobs/{job_id}/result.xbrl")
async def result_xbrl(job_id: str, x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    if job["status"] != "completed" or not job.get("xbrl"):
        raise HTTPException(409, "XBRL output is not available")
    return Response(content=job["xbrl"], media_type="application/xml", headers={"Content-Disposition": f'attachment; filename="{job_id}.xbrl"'})


def public_result(job):
    return {k: v for k, v in job.items() if k not in {"taxonomy_config", "data"}}


async def worker():
    while True:
        job_id, data = await queue.get()
        job = jobs[job_id]
        job["status"] = "processing"
        try:
            await asyncio.wait_for(convert(job, data), TIMEOUT)
        except asyncio.TimeoutError:
            job.update(status="failed", error="job timeout")
        except Exception as exc:
            job.update(status="failed", error=str(exc)[:500])
        queue.task_done()


async def convert(job, data):
    text = data.decode("utf-8", errors="replace")
    rows = list(csv.DictReader(io.StringIO(text))) if job["filename"].lower().endswith(".csv") else []
    mapping = job["taxonomy_config"]
    mapped = []
    unmapped = {}
    for row in rows:
        metric = row.get("metric") or row.get("label") or ""
        qname = qname_for(metric, mapping)
        if not qname:
            unmapped[metric] = "no mapping"
            continue
        for col, value in row.items():
            if not col.startswith("FY") or value in (None, ""):
                continue
            match = re.match(r"FY(\d{4})-(\d{2})", col)
            if not match:
                continue
            start = f"{int(match.group(1))-1}-04-01"
            end = f"20{match.group(2)}-03-31"
            mapped.append({"label": metric, "qname": qname, "value": value, "unit": row.get("unit", "INR"), "start": start, "end": end})
    job["unmapped"] = unmapped
    job["mapped_facts"] = len(mapped)
    job["xbrl"] = xbrl_xml(job, mapped) if mapped else None
    job["status"] = "completed" if not unmapped else "review_required"
    job["issues"] = [f"unmapped: '{k}' ({v})" for k, v in unmapped.items()]
    job["completed_at"] = time.time()
    (RESULT_DIR / f"{job['job_id']}.json").write_text(json.dumps(public_result(job), indent=2), encoding="utf-8")
    if job["xbrl"]:
        (RESULT_DIR / f"{job['job_id']}.xbrl").write_text(job["xbrl"], encoding="utf-8")
''