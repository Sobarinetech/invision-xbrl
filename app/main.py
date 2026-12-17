import asyncio,csv,hashlib,io,json,os,re,time,uuid
from pathlib import Path
from typing import Any
from fastapi import FastAPI,File,Header,HTTPException,UploadFile
from fastapi.responses import JSONResponse,Response
DATA=Path(os.getenv('DATA_DIR','/app/data')); UP=DATA/'uploads'; OUT=DATA/'results'; CFG=Path(os.getenv('CONFIG_PATH','/app/concept_map.json')); KEY=os.getenv('API_KEY',''); LIMIT=int(os.getenv('MAX_UPLOAD_BYTES','25000000')); TIMEOUT=int(os.getenv('JOB_TIMEOUT_SECONDS','120')); CONC=max(1,int(os.getenv('MAX_CONCURRENCY','2')))
for p in (DATA,UP,OUT): p.mkdir(parents=True,exist_ok=True)
app=FastAPI(title='Financial Conversion API',version='0.5.1'); jobs={}; queue=asyncio.Queue()

def config(): return json.loads(CFG.read_text(encoding='utf-8')) if CFG.is_file() else {'taxonomies':{}}
def norm(s): return re.sub(r'[^a-z0-9]','',str(s).lower())
def tax(name):
 c=config().get('taxonomies',{}); aliases={'in-bse-fin':'mca_ind_as','mca-ind-as':'mca_ind_as'}; name=aliases.get(name.lower(),name)
 if name in c:return name,c[name]
 for k,v in c.items():
  if norm(k)==norm(name) or norm(v.get('path',''))==norm(name):return k,v
 raise HTTPException(400,f"unknown taxonomy '{name}'. Known: {sorted(c)}")
SEMANTIC={'totalexpenses':['totalexpenses','expenses','totalexpenditure','totalexpense'],'profitloss':['profitloss','netprofit','netincome','profitaftertax','profitfortheperiod'],'earningspersharebasic':['earningspersharebasic','basiceps','epsbasic','basicearningspershare'],'totalassets':['totalassets','assets'],'totalliabilities':['totalliabilities','liabilities'],'equity':['equity','totalequity','equityattributabletoowners'],'revenuefromoperations':['revenuefromoperations','revenue','turnover'],'otherincome':['otherincome'],'profitbeforetax':['profitbeforetax','profitbeforetaxation']}
def qname(label,m):
 a=m.get('aliases',{}); direct=a.get(label)
 if direct:return direct
 n=norm(label)
 for k,v in a.items():
  if norm(k)==n:return v
 hits=[]
 for k,v in m.get('concepts',{}).items():
  candidates=[k,v.get('label',''),*(m.get('labels',{}).get(k,[]) if isinstance(m.get('labels',{}).get(k,[]),list) else [])]
  if any(norm(x)==n for x in candidates): hits.append(v.get('qname'))
 if len(set(hits))==1:return hits[0]
 for target,terms in SEMANTIC.items():
  if norm(label) in terms:
   hits=[]
   for k,v in m.get('concepts',{}).items():
    text=norm(' '.join([k,str(v.get('label','')), ' '.join(m.get('labels',{}).get(k,[]) if isinstance(m.get('labels',{}).get(k,[]),list) else [])]))
    if target in text or any(term in text for term in terms):hits.append(v.get('qname'))
   if len(set(x for x in hits if x))==1:return hits[0]
 return None
def auth(k):
 if KEY and k!=KEY:raise HTTPException(401,'invalid api key')
def pub(j):return {k:v for k,v in j.items() if k!='taxonomy_config'}
def xml(j,facts):
 t=j['taxonomy_config']; ns=t.get('namespaces',{}); attrs=' '.join(f'xmlns:{p}="{u}"' for p,u in ns.items()); defaults={'xbrli':'http://www.xbrl.org/2003/instance','link':'http://www.xbrl.org/2003/linkbase','xlink':'http://www.w3.org/1999/xlink','iso4217':'http://www.xbrl.org/2003/iso4217'}
 for p,u in defaults.items():
  if p not in ns:attrs+=f' xmlns:{p}="{u}"'
 ctx={};vals=[]
 for f in facts:
  cid='D'+f['start'].replace('-','')+'_'+f['end'].replace('-','');ctx[cid]=(f['start'],f['end']);vals.append(f'<{f["qname"]} contextRef="{cid}" unitRef="INR" decimals="0">{f["value"]}</{f["qname"]}>')
 cx=''.join(f'<xbrli:context id="{c}"><xbrli:entity><xbrli:identifier scheme="urn:in:cin">{j.get("entity_id") or "UNKNOWN_ENTITY"}</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{s}</xbrli:startDate><xbrli:endDate>{e}</xbrli:endDate></xbrli:period></xbrli:context>' for c,(s,e) in ctx.items())
 return f'<?xml version="1.0" encoding="UTF-8"?><xbrli:xbrl {attrs}><link:schemaRef xlink:type="simple" xlink:href="{t.get("schema_ref","")}"/><xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>{cx}{"".join(vals)}</xbrli:xbrl>'
@app.on_event('startup')
async def startup():
 for _ in range(CONC):asyncio.create_task(worker())
@app.get('/healthz')
async def healthz():return {'status':'ok','service':'financial-conversion','version':'0.5.1'}
@app.post('/v1/jobs',status_code=202)
async def create(file:UploadFile=File(...),taxonomy:str='mca_ind_as',scale:str='1',entity_id:str='',x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key);k,t=tax(taxonomy);data=await file.read(LIMIT+1)
 if len(data)>LIMIT:raise HTTPException(413,'file exceeds upload limit')
 jid=str(uuid.uuid4());j={'job_id':jid,'taxonomy':k,'taxonomy_config':t,'status':'queued','filename':file.filename,'scale':scale,'entity_id':entity_id,'sha256':hashlib.sha256(data).hexdigest(),'created_at':time.time()};jobs[jid]=j;(UP/f'{jid}-{Path(file.filename or "upload").name}').write_bytes(data);await queue.put((jid,data));return {'job_id':jid,'taxonomy':k,'status':'queued'}
@app.get('/v1/jobs/{jid}')
async def status(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key)
 if jid not in jobs:raise HTTPException(404,'job not found')
 return pub(jobs[jid])
@app.get('/v1/jobs/{jid}/result')
async def result(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key);j=jobs.get(jid)
 if not j:raise HTTPException(404,'job not found')
 if j['status'] not in ('completed','review_required'):return JSONResponse(pub(j),status_code=409)
 return pub(j)
@app.get('/v1/jobs/{jid}/result.json')
async def result_json(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):return JSONResponse(await result(jid,x_api_key))
@app.get('/v1/jobs/{jid}/result.xbrl')
async def result_xbrl(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key);j=jobs.get(jid)
 if not j:raise HTTPException(404,'job not found')
 if j['status'] not in ('completed','review_required') or not j.get('xbrl'):raise HTTPException(409,'XBRL output is not available')
 return Response(j['xbrl'],media_type='application/xml',headers={'Content-Disposition':f'attachment; filename="{jid}.xbrl"'})
async def worker():
 while True:
  jid,data=await queue.get();j=jobs[jid];j['status']='processing'
  try:await asyncio.wait_for(convert(j,data),TIMEOUT)
  except asyncio.TimeoutError:j.update(status='failed',error='job timeout')
  except Exception as e:j.update(status='failed',error=str(e)[:500])
  queue.task_done()
async def convert(j,data):
 rows=list(csv.DictReader(io.StringIO(data.decode('utf-8',errors='replace')))) if (j['filename'] or '').lower().endswith('.csv') else [];m=[];u={}
 for row in rows:
  label=row.get('metric') or row.get('label') or '';q=qname(label,j['taxonomy_config'])
  if not q:u[label]='no mapping';continue
  for col,val in row.items():
   if not col.startswith('FY') or val in (None,''):continue
   z=re.match(r'FY(\\d{4})-(\\d{2})',col)
   if z:
    y=int(z.group(1));m.append({'qname':q,'value':val,'start':f'{y}-04-01','end':f'{y+1}-03-31'})
 j['unmapped']=u;j['mapped_facts']=len(m);j['xbrl']=xml(j,m) if m else None;j['status']='completed' if not u else 'review_required';j['issues']=[f"unmapped: '{k}' ({v})" for k,v in u.items()];j['completed_at']=time.time();(OUT/f'{j["job_id"]}.json').write_text(json.dumps(pub(j),indent=2),encoding='utf-8')
 if j['xbrl']:(OUT/f'{j["job_id"]}.xbrl').write_text(j['xbrl'],encoding='utf-8')
