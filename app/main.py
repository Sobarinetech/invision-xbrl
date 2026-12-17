import asyncio,csv,hashlib,io,json,os,re,time,uuid
from pathlib import Path
from typing import Any
from fastapi import FastAPI,File,Header,HTTPException,UploadFile
from fastapi.responses import JSONResponse,Response
DATA_DIR=Path(os.getenv('DATA_DIR','/app/data')); UPLOAD_DIR=DATA_DIR/'uploads'; RESULT_DIR=DATA_DIR/'results'; CONFIG_PATH=Path(os.getenv('CONFIG_PATH','/app/concept_map.json')); MAX_UPLOAD=int(os.getenv('MAX_UPLOAD_BYTES','25000000')); TIMEOUT=int(os.getenv('JOB_TIMEOUT_SECONDS','120')); CONCURRENCY=max(1,int(os.getenv('MAX_CONCURRENCY','2'))); API_KEY=os.getenv('API_KEY','')
for p in (DATA_DIR,UPLOAD_DIR,RESULT_DIR): p.mkdir(parents=True,exist_ok=True)
app=FastAPI(title='Financial Conversion API',version='0.5.0'); jobs={}; queue=asyncio.Queue()
def config(): return json.loads(CONFIG_PATH.read_text(encoding='utf-8')) if CONFIG_PATH.is_file() else {'taxonomies':{}}
def taxonomy_config(requested):
 c=config().get('taxonomies',{}); aliases={'in-bse-fin':'mca_ind_as','mca-ind-as':'mca_ind_as'}; requested=aliases.get(requested.lower(),requested)
 if requested in c: return requested,c[requested]
 wanted=requested.lower().replace('_','-')
 candidates=[]
 for key,val in c.items():
  path=str(val.get('path','')); candidates.append((key,val,path))
  if wanted in {key.lower().replace('_','-'),path.lower().replace('_','-')}: return key,val
 # Prefer newest version by version/date in schema path, then lexical path.
 same=[x for x in candidates if wanted in x[0].lower().replace('_','-') or wanted in x[2].lower().replace('_','-')]
 if same: return sorted(same,key=lambda x:(version_key(x[1]),x[2]),reverse=True)[0][:2]
 raise HTTPException(400,f"unknown taxonomy '{requested}'. Known: {sorted(c)}")
def version_key(v):
 s=' '.join(str(v.get(k,'')) for k in ('schema_ref','path','version'))
 nums=re.findall(r'(20\\d{2})(?:[-_.](\\d{2}))?(?:[-_.](\\d{2}))?',s)
 return tuple(max((int(a),int(b or 0),int(c or 0)) for a,b,c in nums) if nums else (0,0,0))
def qname(label,mapping):
 aliases=mapping.get('aliases',{}); norm=lambda x:re.sub(r'[^A-Za-z0-9]','',str(x)).lower(); direct=aliases.get(label)
 if direct:return direct
 for k,v in aliases.items():
  if norm(k)==norm(label): return v
 # Safe fallback only when exactly one concept has the normalized name.
 concepts=mapping.get('concepts',{})
 hits=[v.get('qname') for k,v in concepts.items() if norm(k)==norm(label) and v.get('qname')]
 return hits[0] if len(set(hits))==1 else None
def public(j): return {k:v for k,v in j.items() if k!='taxonomy_config'}
def xml_for(j,facts):
 tax=j['taxonomy_config']; ns=tax.get('namespaces',{}); attrs=' '.join(f'xmlns:{p}="{u}"' for p,u in ns.items()); defaults={'xbrli':'http://www.xbrl.org/2003/instance','link':'http://www.xbrl.org/2003/linkbase','xlink':'http://www.w3.org/1999/xlink','iso4217':'http://www.xbrl.org/2003/iso4217'}
 for p,u in defaults.items():
  if p not in ns: attrs+=f' xmlns:{p}="{u}"'
 contexts={}; facts_xml=[]
 for f in facts:
  cid='D'+f['start'].replace('-','')+'_'+f['end'].replace('-',''); contexts[cid]=(f['start'],f['end']); facts_xml.append(f'<{f["qname"]} contextRef="{cid}" unitRef="INR" decimals="0">{f["value"]}</{f["qname"]}>')
 ctx=''.join(f'<xbrli:context id="{c}"><xbrli:entity><xbrli:identifier scheme="urn:in:cin">{j.get("entity_id") or "UNKNOWN_ENTITY"}</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{s}</xbrli:startDate><xbrli:endDate>{e}</xbrli:endDate></xbrli:period></xbrli:context>' for c,(s,e) in contexts.items())
 return f'<?xml version="1.0" encoding="UTF-8"?><xbrli:xbrl {attrs}><link:schemaRef xlink:type="simple" xlink:href="{tax.get("schema_ref","")}"/><xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>{ctx}{"".join(facts_xml)}</xbrli:xbrl>'
def auth(k):
 if API_KEY and k!=API_KEY: raise HTTPException(401,'invalid api key')
@app.on_event('startup')
async def startup():
 for _ in range(CONCURRENCY): asyncio.create_task(worker())
@app.get('/healthz')
async def healthz(): return {'status':'ok','service':'financial-conversion','version':'0.5.0'}
@app.post('/v1/jobs',status_code=202)
async def create_job(file:UploadFile=File(...),taxonomy:str='mca_ind_as',scale:str='1',entity_id:str='',x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key); key,tax=taxonomy_config(taxonomy); data=await file.read(MAX_UPLOAD+1)
 if len(data)>MAX_UPLOAD: raise HTTPException(413,'file exceeds upload limit')
 jid=str(uuid.uuid4()); job={'job_id':jid,'taxonomy':key,'taxonomy_config':tax,'status':'queued','filename':file.filename,'sha256':hashlib.sha256(data).hexdigest(),'scale':scale,'entity_id':entity_id,'created_at':time.time()}; jobs[jid]=job; (UPLOAD_DIR/f'{jid}-{Path(file.filename or "upload").name}').write_bytes(data); await queue.put((jid,data)); return {'job_id':jid,'taxonomy':key,'status':'queued'}
@app.get('/v1/jobs/{jid}')
async def status(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key)
 if jid not in jobs: raise HTTPException(404,'job not found')
 return public(jobs[jid])
@app.get('/v1/jobs/{jid}/result')
async def result(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key); j=jobs.get(jid)
 if not j: raise HTTPException(404,'job not found')
 if j['status'] not in ('completed','review_required'): return JSONResponse(public(j),status_code=409)
 return public(j)
@app.get('/v1/jobs/{jid}/result.json')
async def result_json(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')): return JSONResponse(await result(jid,x_api_key))
@app.get('/v1/jobs/{jid}/result.xbrl')
async def result_xbrl(jid:str,x_api_key:str|None=Header(default=None,alias='X-API-Key')):
 auth(x_api_key); j=jobs.get(jid)
 if not j: raise HTTPException(404,'job not found')
 if j['status'] not in ('completed','review_required') or not j.get('xbrl'): raise HTTPException(409,'XBRL output is not available')
 return Response(j['xbrl'],media_type='application/xml',headers={'Content-Disposition':f'attachment; filename="{jid}.xbrl"'})
async def worker():
 while True:
  jid,data=await queue.get(); j=jobs[jid]; j['status']='processing'
  try: await asyncio.wait_for(convert(j,data),TIMEOUT)
  except asyncio.TimeoutError:j.update(status='failed',error='job timeout')
  except Exception as e:j.update(status='failed',error=str(e)[:500])
  queue.task_done()
async def convert(j,data):
 rows=list(csv.DictReader(io.StringIO(data.decode('utf-8',errors='replace')))) if (j['filename'] or '').lower().endswith('.csv') else []; mapped=[]; unmapped={}
 for row in rows:
  label=row.get('metric') or row.get('label') or ''; q=qname(label,j['taxonomy_config'])
  if not q: unmapped[label]='no mapping'; continue
  for col,val in row.items():
   if not col.startswith('FY') or val in (None,''): continue
   m=re.match(r'FY(\\d{4})-(\\d{2})',col)
   if not m: continue
   y=int(m.group(1)); mapped.append({'qname':q,'value':val,'unit':row.get('unit','INR'),'start':f'{y}-04-01','end':f'{y+1}-03-31'})
 j['unmapped']=unmapped; j['mapped_facts']=len(mapped); j['xbrl']=xml_for(j,mapped) if mapped else None; j['status']='completed' if not unmapped else 'review_required'; j['issues']=[f"unmapped: '{k}' ({v})" for k,v in unmapped.items()]; j['completed_at']=time.time(); (RESULT_DIR/f'{j["job_id"]}.json').write_text(json.dumps(public(j),indent=2),encoding='utf-8');
 if j['xbrl']:(RESULT_DIR/f'{j["job_id"]}.xbrl').write_text(j['xbrl'],encoding='utf-8')
