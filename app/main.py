import asyncio, csv, hashlib, io, json, os, re, time, uuid
from pathlib import Path
from typing import Any
from fastapi import FastAPI, File, Header, HTTPException, UploadFile
from fastapi.responses import JSONResponse, Response

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
UPLOAD_DIR = DATA_DIR / "uploads"
RESULT_DIR = DATA_DIR / "results"
CONFIG_PATH = Path(os.getenv("CONFIG_PATH", "/app/concept_map.json"))
MAX_UPLOAD = int(os.getenv("MAX_UPLOAD_BYTES", "25000000"))
TIMEOUT = int(os.getenv("JOB_TIMEOUT_SECONDS", "120"))
CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "2")))
API_KEY = os.getenv("API_KEY", "")
for p in (DATA_DIR, UPLOAD_DIR, RESULT_DIR): p.mkdir(parents=True, exist_ok=True)
app = FastAPI(title="Financial Conversion API", version="0.4.3")
jobs: dict[str, dict[str, Any]] = {}
queue = asyncio.Queue()

def config():
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8")) if CONFIG_PATH.is_file() else {"taxonomies": {}}

def tax_config(requested):
    cfg = config().get("taxonomies", {})
    if requested in cfg: return requested, cfg[requested]
    wanted = requested.lower().replace("_", "-")
    for key, val in cfg.items():
        candidates = {key.lower().replace("_", "-"), str(val.get("path", "")).lower().replace("_", "-")}
        if wanted in candidates or ("in-bse-fin" in wanted and key == "mca_ind_as"): return key, val
    raise HTTPException(400, f"unknown taxonomy '{requested}'. Known: {sorted(cfg)}")

def qname(label, mapping):
    aliases = mapping.get("aliases", {})
    if label in aliases: return aliases[label]
    norm = re.sub(r"[^A-Za-z0-9]", "", label).lower()
    for k, v in aliases.items():
        if re.sub(r"[^A-Za-z0-9]", "", str(k)).lower() == norm: return v
    return None

def public(job): return {k:v for k,v in job.items() if k != "taxonomy_config"}

def xml_for(job, facts):
    tax = job["taxonomy_config"]; nss = tax.get("namespaces", {})
    attrs = " ".join(f'xmlns:{p}="{u}"' for p,u in nss.items())
    defaults = {'xbrli':'http://www.xbrl.org/2003/instance','link':'http://www.xbrl.org/2003/linkbase','xlink':'http://www.w3.org/1999/xlink','iso4217':'http://www.xbrl.org/2003/iso4217'}
    for p,u in defaults.items():
        if p not in nss: attrs += f' xmlns:{p}="{u}"'
    contexts, values = {}, []
    for f in facts:
        cid = "D" + f["start"].replace("-", "") + "_" + f["end"].replace("-", "")
        contexts[cid] = (f["start"], f["end"])
        values.append(f'<{f["qname"]} contextRef="{cid}" unitRef="INR" decimals="0">{f["value"]}</{f["qname"]}>')
    ctx = "".join(f'<xbrli:context id="{c}"><xbrli:entity><xbrli:identifier scheme="urn:in:cin">{job.get("entity_id") or "UNKNOWN_ENTITY"}</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{s}</xbrli:startDate><xbrli:endDate>{e}</xbrli:endDate></xbrli:period></xbrli:context>' for c,(s,e) in contexts.items())
    return f'<?xml version="1.0" encoding="UTF-8"?><xbrli:xbrl {attrs}><link:schemaRef xlink:type="simple" xlink:href="{tax.get("schema_ref", "")}"/><xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>{ctx}{"".join(values)}</xbrli:xbrl>'

@app.on_event("startup")
async def startup():
    for _ in range(CONCURRENCY): asyncio.create_task(worker())

@app.get("/healthz")
async def healthz(): return {"status":"ok","service":"financial-conversion","version":"0.4.3"}

def auth(key):
    if API_KEY and key != API_KEY: raise HTTPException(401, "invalid api key")

@app.post("/v1/jobs", status_code=202)
async def create_job(file: UploadFile=File(...), taxonomy: str="mca_ind_as", scale: str="1", entity_id: str="", x_api_key: str|None=Header(default=None, alias="X-API-Key")):
    auth(x_api_key); key, tax = tax_config(taxonomy); data = await file.read(MAX_UPLOAD+1)
    if len(data) > MAX_UPLOAD: raise HTTPException(413, "file exceeds upload limit")
    jid = str(uuid.uuid4()); job = {"job_id":jid,"taxonomy":key,"taxonomy_config":tax,"status":"queued","filename":file.filename,"sha256":hashlib.sha256(data).hexdigest(),"scale":scale,"entity_id":entity_id,"created_at":time.time()}
    jobs[jid]=job; (UPLOAD_DIR/f"{jid}-{Path(file.filename or 'upload').name}").write_bytes(data); await queue.put((jid,data)); return {"job_id":jid,"taxonomy":key,"status":"queued"}

@app.get("/v1/jobs/{jid}")
async def status(jid: str, x_api_key: str|None=Header(default=None, alias="X-API-Key")):
    auth(x_api_key)
    if jid not in jobs: raise HTTPException(404,"job not found")
    return public(jobs[jid])

@app.get("/v1/jobs/{jid}/result")
async def result(jid: str, x_api_key: str|None=Header(default=None, alias="X-API-Key")):
    auth(x_api_key); job=jobs.get(jid)
    if not job: raise HTTPException(404,"job not found")
    if job["status"] not in ("completed","review_required"): return JSONResponse(public(job), status_code=409)
    return public(job)

@app.get("/v1/jobs/{jid}/result.json")
async def result_json(jid: str, x_api_key: str|None=Header(default=None, alias="X-API-Key")):
    return JSONResponse(await result(jid, x_api_key))

@app.get("/v1/jobs/{jid}/result.xbrl")
async def result_xbrl(jid: str, x_api_key: str|None=Header(default=None, alias="X-API-Key")):
    auth(x_api_key); job=jobs.get(jid)
    if not job: raise HTTPException(404,"job not found")
    if job["status"] not in ("completed","review_required") or not job.get("xbrl"): raise HTTPException(409,"XBRL output is not available")
    return Response(job["xbrl"], media_type="application/xml", headers={"Content-Disposition":f'attachment; filename="{jid}.xbrl"'})

async def worker():
    while True:
        jid,data=await queue.get(); job=jobs[jid]; job["status"]="processing"
        try: await asyncio.wait_for(convert(job,data), TIMEOUT)
        except asyncio.TimeoutError: job.update(status="failed",error="job timeout")
        except Exception as e: job.update(status="failed",error=str(e)[:500])
        queue.task_done()

async def convert(job,data):
    rows=list(csv.DictReader(io.StringIO(data.decode("utf-8",errors="replace")))) if (job["filename"] or "").lower().endswith(".csv") else []
    mapped=[]; unmapped={}; mapping=job["taxonomy_config"]
    for row in rows:
        label=row.get("metric") or row.get("label") or ""; q=qname(label,mapping)
        if not q: unmapped[label]="no mapping"; continue
        for col,val in row.items():
            if not col.startswith("FY") or val in (None,""): continue
            m=re.match(r"FY(\d{4})-(\d{2})",col)
            if not m: continue
            year=int(m.group(1)); mapped.append({"qname":q,"value":val,"unit":row.get("unit","INR"),"start":f"{year}-04-01","end":f"{year+1}-03-31"})
    job["unmapped"]=unmapped; job["mapped_facts"]=len(mapped); job["xbrl"]=xml_for(job,mapped) if mapped else None; job["status"]="completed" if not unmapped else "review_required"; job["issues"]=[f"unmapped: '{k}' ({v})" for k,v in unmapped.items()]; job["completed_at"]=time.time()
    (RESULT_DIR/f"{job['job_id']}.json").write_text(json.dumps(public(job),indent=2),encoding="utf-8")
    if job["xbrl"]: (RESULT_DIR/f"{job['job_id']}.xbrl").write_text(job["xbrl"],encoding="utf-8")
