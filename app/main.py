import asyncio,csv,hashlib,io,json,os,time,uuid
from fastapi import FastAPI,File,HTTPException,UploadFile
from fastapi.responses import JSONResponse
MAX_UPLOAD=int(os.getenv("MAX_UPLOAD_BYTES","25000000")); CONCURRENCY=max(1,int(os.getenv("MAX_CONCURRENCY","2"))); TIMEOUT=max(1,int(os.getenv("JOB_TIMEOUT_SECONDS","120")))
app=FastAPI(title="Financial Conversion API",version="0.1.0"); jobs={}; queue=asyncio.Queue()
@app.on_event("startup")
async def startup():
    for _ in range(CONCURRENCY): asyncio.create_task(worker())
@app.get("/healthz")
async def healthz(): return {"status":"ok","service":"financial-conversion"}
@app.post("/v1/jobs",status_code=202)
async def create_job(file:UploadFile=File(...),taxonomy:str="mca_ind_as"):
    data=await file.read(MAX_UPLOAD+1)
    if not file.filename: raise HTTPException(400,"filename required")
    if len(data)>MAX_UPLOAD: raise HTTPException(413,"file exceeds upload limit")
    jid=str(uuid.uuid4()); digest=hashlib.sha256(data).hexdigest(); jobs[jid]={"id":jid,"status":"queued","filename":file.filename,"content_type":file.content_type,"sha256":digest,"taxonomy":taxonomy,"created_at":time.time()}; await queue.put((jid,data)); return {"job_id":jid,"status":"queued","sha256":digest}
@app.get("/v1/jobs/{jid}")
async def job_status(jid:str):
    if jid not in jobs: raise HTTPException(404,"job not found")
    return jobs[jid]
@app.get("/v1/jobs/{jid}/result")
async def job_result(jid:str):
    item=jobs.get(jid)
    if not item: raise HTTPException(404,"job not found")
    if item["status"]!="completed": return JSONResponse(item,status_code=409)
    return item["result"]
async def worker():
    while True:
        jid,data=await queue.get(); jobs[jid]["status"]="processing"
        try: jobs[jid].update(status="completed",result=await asyncio.wait_for(convert(jid,data,jobs[jid]),TIMEOUT),completed_at=time.time())
        except asyncio.TimeoutError: jobs[jid].update(status="failed",error="job timeout")
        except Exception as exc: jobs[jid].update(status="failed",error=str(exc)[:500])
        queue.task_done()
async def convert(jid,data,meta):
    name=meta["filename"].lower(); text=data.decode("utf-8",errors="replace")
    if name.endswith(".json"): extracted=json.loads(text)
    elif name.endswith(".csv"): extracted=list(csv.DictReader(io.StringIO(text)))
    elif name.endswith(".xml"): extracted={"xml_sha256":hashlib.sha256(data).hexdigest(),"xml_bytes":len(data)}
    else: extracted={"raw_text":text[:200000],"bytes":len(data)}
    xbrl='<?xml version="1.0" encoding="UTF-8"?>\n<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:conv="urn:financial-conversion:'+meta["taxonomy"]+'">\n  <conv:sourceHash>'+meta["sha256"]+'</conv:sourceHash>\n  <conv:status>review_required</conv:status>\n</xbrli:xbrl>'
    return {"job_id":jid,"taxonomy":meta["taxonomy"],"status":"review_required","xbrl":xbrl,"extracted":extracted,"warnings":["Official taxonomy mapping and filing validation adapters are required before production filing output."]}
