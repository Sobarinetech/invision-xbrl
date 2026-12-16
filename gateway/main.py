import hmac, os
import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

UPSTREAM = os.environ["UPSTREAM"]
API_KEY = os.environ["API_KEY"]
MAX_BODY = int(os.getenv("MAX_BODY_BYTES", "25000000"))
app = FastAPI(title="Financial Conversion Gateway", version="0.4.1")

@app.get("/healthz")
async def healthz():
    return {"status": "ok", "service": "financial-conversion-gateway"}

@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
async def proxy(path: str, request: Request):
    presented = request.headers.get("authorization", "")
    if not hmac.compare_digest(presented, "Bearer " + API_KEY):
        return JSONResponse({"detail": "unauthorized"}, status_code=401)
    body = await request.body()
    if len(body) > MAX_BODY:
        return JSONResponse({"detail": "request body too large"}, status_code=413)
    headers = {
        k: v for k, v in request.headers.items()
        if k.lower() not in {"host", "content-length", "authorization", "x-api-key"}
    }
    headers["x-api-key"] = API_KEY
    headers["x-gateway-authenticated"] = "true"
    async with httpx.AsyncClient(timeout=180) as client:
        upstream = await client.request(
            request.method,
            f"{UPSTREAM}/{path}",
            content=body,
            headers=headers,
            params=request.query_params,
        )
    response_headers = {}
    if upstream.headers.get("content-type"):
        response_headers["content-type"] = upstream.headers["content-type"]
    if upstream.headers.get("content-disposition"):
        response_headers["content-disposition"] = upstream.headers["content-disposition"]
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        headers=response_headers,
    )
