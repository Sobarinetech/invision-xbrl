import hmac,os,httpx
from fastapi import FastAPI,Request,Response
from fastapi.responses import JSONResponse
app=FastAPI(title="Financial Conversion Gateway",version="0.1.0"); UPSTREAM=os.environ["UPSTREAM"]; API_KEY=os.environ["API_KEY"]
@app.get("/healthz")
async def healthz(): return {"status":"ok","service":"financial-conversion-gateway"}
@app.api_route("/{path:path}",methods=["GET","POST","PUT","PATCH","DELETE","OPTIONS"])
async def proxy(path:str,request:Request):
    if not hmac.compare_digest(request.headers.get("authorization",""),"Bearer "+API_KEY): return JSONResponse({"detail":"unauthorized"},status_code=401)
    body=await request.body()
    if len(body)>int(os.getenv("MAX_BODY_BYTES","25000000")): return JSONResponse({"detail":"request body too large"},status_code=413)
    headers={k:v for k,v in request.headers.items() if k.lower() not in {"host","content-length","authorization"}}
    async with httpx.AsyncClient(timeout=180) as client: r=await client.request(request.method,f"{UPSTREAM}/{path}",content=body,headers=headers,params=request.query_params)
    return Response(content=r.content,status_code=r.status_code,headers={"content-type":r.headers.get("content-type","application/json")})
