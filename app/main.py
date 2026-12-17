import asyncio, csv, hashlib, hmac, io, json, os, re, time, uuid
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

from fastapi import FastAPI, File, Form, Header, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse, Response

VERSION = '0.6.0'
DATA = Path(os.getenv('DATA_DIR', '/app/data'))
UP, OUT = DATA / 'uploads', DATA / 'results'
CFG = Path(os.getenv('CONFIG_PATH', '/app/concept_map.json'))
KEY = os.getenv('API_KEY', '')
LIMIT = int(os.getenv('MAX_UPLOAD_BYTES', '25000000'))
TIMEOUT = int(os.getenv('JOB_TIMEOUT_SECONDS', '120'))
CONC = max(1, int(os.getenv('MAX_CONCURRENCY', '2')))
jobs: dict = {}
queue: asyncio.Queue = asyncio.Queue()

# Column names accepted (compared after norm()).
LABEL_COLS = ('metric', 'label', 'lineitem', 'particulars', 'concept')
PERIOD_COLS = ('period', 'fy', 'year', 'financialyear', 'fiscalyear', 'periodend')
VALUE_COLS = ('value', 'amount')
COMPANY_COLS = ('company', 'companyname', 'entity', 'ticker', 'symbol')
UNIT_COLS = ('unit', 'units', 'scale')

SEMANTIC = {
    'totalincome': ['totalincome', 'income'],
    'totalexpenses': ['totalexpenses', 'expenses', 'totalexpenditure', 'totalexpense'],
    'profitloss': ['profitloss', 'netprofit', 'netincome', 'profitaftertax', 'profitfortheperiod'],
    'earningspersharebasic': ['earningspersharebasic', 'basiceps', 'epsbasic', 'basicearningspershare'],
    'totalassets': ['totalassets', 'assets'],
    'totalliabilities': ['totalliabilities', 'liabilities'],
    'equity': ['equity', 'totalequity', 'equityattributabletoowners'],
    'revenuefromoperations': ['revenuefromoperations', 'revenue', 'turnover'],
    'otherincome': ['otherincome'],
    'profitbeforetax': ['profitbeforetax', 'profitbeforetaxation'],
}
# Generic header: revenue for ordinary companies, total income for banks / insurers.
MIXED_REVENUE = 'revenuetotalincomeforbanksinsurers'
LABEL_OVERRIDES = {MIXED_REVENUE: 'revenuefromoperations'}
INSTANT = {'totalassets', 'totalliabilities', 'equity'}
SCALES = {'thousand': 10**3, 'lakh': 10**5, 'lac': 10**5, 'million': 10**6,
          'mn': 10**6, 'crore': 10**7, 'cr': 10**7, 'billion': 10**9}


def norm(s):
    return re.sub(r'[^a-z0-9]', '', str(s).lower())


def config():
    return json.loads(CFG.read_text(encoding='utf-8')) if CFG.is_file() else {'taxonomies': {}}


def tax(name):
    known = config().get('taxonomies', {})
    aliases = {'in-bse-fin': 'mca_ind_as', 'mca-ind-as': 'mca_ind_as'}
    name = aliases.get(name.lower(), name)
    for k, v in known.items():
        if k == name or norm(k) == norm(name) or norm(v.get('path', '')) == norm(name):
            return k, v
    raise HTTPException(400, f"unknown taxonomy '{name}'. Known: {sorted(known)}")


def semantic_key(label):
    n = norm(label)
    if n in LABEL_OVERRIDES:
        return LABEL_OVERRIDES[n]
    return next((k for k, terms in SEMANTIC.items() if n in terms), None)


def names_of(key, concept, taxonomy):
    extra = taxonomy.get('labels', {}).get(key, [])
    extra = extra if isinstance(extra, list) else [extra]
    return {norm(x) for x in [key, concept.get('label', ''), *extra] if x}


def find_concept(label, taxonomy):
    """Return (qname, concept entry), or (None, {}) if absent or ambiguous."""
    concepts = taxonomy.get('concepts', {})

    def entry(q):
        return next((v for v in concepts.values() if v.get('qname') == q), {})

    for k, q in taxonomy.get('aliases', {}).items():
        if norm(k) == norm(label):
            return q, entry(q)
    target = semantic_key(label)
    wanted = [{norm(label)}]
    if target:
        wanted.append({target, *SEMANTIC[target]})
    for terms in wanted:  # exact label first, then synonyms; never substrings
        hits = {v.get('qname') for k, v in concepts.items() if names_of(k, v, taxonomy) & terms}
        hits.discard(None)
        if len(hits) == 1:
            q = hits.pop()
            return q, entry(q)
    return None, {}


def parse_period(text):
    """Indian fiscal year (Apr-Mar). Accepts FY2023-24, 2023-24, FY2024, FY24, 2024-03-31."""
    s = str(text).strip().upper().replace('–', '-')
    m = re.fullmatch(r'(?:FY)?\s*(\d{4})\s*-\s*(\d{2}|\d{4})', s)
    if m and int(m[2]) % 100 == (int(m[1]) + 1) % 100:
        end_year = int(m[1]) + 1
    elif m := re.fullmatch(r'FY\s*(\d{4}|\d{2})', s):
        end_year = int(m[1]) + (2000 if len(m[1]) == 2 else 0)
    else:
        for fmt in ('%Y-%m-%d', '%d-%m-%Y', '%d/%m/%Y'):
            try:
                d = datetime.strptime(s, fmt).date()
            except ValueError:
                continue
            if (d.month, d.day) == (3, 31):
                return f'{d.year - 1}-04-01', d.isoformat()
        return None
    return date(end_year - 1, 4, 1).isoformat(), date(end_year, 3, 31).isoformat()


def parse_number(text):
    s = re.sub(r'[,\s₹]', '', str(text))
    if s.startswith('(') and s.endswith(')'):
        s = '-' + s[1:-1]
    try:
        n = Decimal(s)
    except InvalidOperation:
        return None
    return n if n.is_finite() else None


def parse_scale(text):
    s = str(text).strip().lower()
    n = parse_number(s)
    if n is not None:
        return n if n > 0 else None
    for word, factor in SCALES.items():
        if re.search(rf'\b{word}s?\b', s):
            return Decimal(factor)
    return Decimal(1) if s in ('', 'inr', 'rs', 'rs.', 'rupees') else None


def pick(row, names):
    return next((row[n] for n in names if row.get(n)), '')


def read_rows(data):
    try:
        text = data.decode('utf-8-sig')
    except UnicodeDecodeError:
        text = data.decode('cp1252')
    delimiter = '\t' if '\t' in text.split('\n', 1)[0] else ','
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    headers = reader.fieldnames or []
    rows = [{norm(k): (v or '').strip() for k, v in r.items() if k is not None} for r in reader]
    return headers, rows


def cells(headers, rows):
    """Yield (row, label, period, raw value) for long or wide layouts."""
    cols = {norm(h): h for h in headers}
    if not any(c in cols for c in LABEL_COLS):
        raise ValueError(f'no metric/label column; headers found: {headers}')
    is_long = any(c in cols for c in PERIOD_COLS) and any(c in cols for c in VALUE_COLS)
    wide = [n for n, h in cols.items() if parse_period(h)]
    if not is_long and not wide:
        raise ValueError(f'need period+value columns or FY columns; headers found: {headers}')
    for row in rows:
        label = pick(row, LABEL_COLS)
        if is_long:
            yield row, label, pick(row, PERIOD_COLS), pick(row, VALUE_COLS)
        else:
            for col in wide:
                yield row, label, cols[col], row.get(col, '')


def build_facts(j, data):
    headers, rows = read_rows(data)
    companies = sorted({pick(r, COMPANY_COLS) for r in rows} - {''})
    if j['company']:
        rows = [r for r in rows if norm(pick(r, COMPANY_COLS)) == norm(j['company'])]
        if not rows:
            raise ValueError(f"company '{j['company']}' not found. Available: {companies}")
    elif len(companies) > 1:
        raise ValueError(f'file holds several companies; resubmit with company=. Available: {companies}')

    bases = sorted({r.get('basis', '') for r in rows} - {''})
    if j['basis']:
        rows = [r for r in rows if norm(r.get('basis', '')) == norm(j['basis'])]
        if not rows:
            raise ValueError(f"basis '{j['basis']}' not found. Available: {bases}")
    elif len(bases) > 1:
        raise ValueError(f'file holds several bases; resubmit with basis=. Available: {bases}')

    default_scale = parse_scale(j['scale'])
    if default_scale is None:
        raise ValueError(f"invalid scale '{j['scale']}'")
    facts, unmapped, issues, conflicts = {}, {}, [], set()
    for row, label, period, raw in cells(headers, rows):
        if raw in ('', '-', 'NA', 'N/A'):
            continue
        lookup = label
        if norm(label) == MIXED_REVENUE and norm(j['sector']) in ('bank', 'insurer'):
            lookup = 'Total income'
        if row.get('flagged', '') not in ('', '0'):
            issues.append(f"source row flagged: '{label}' {period}")
        qname, concept = find_concept(lookup, j['taxonomy_config'])
        if not qname:
            unmapped[label] = 'no mapping'
            continue
        dates, value = parse_period(period), parse_number(raw)
        key = semantic_key(lookup)
        per_share = key == 'earningspersharebasic' or 'pershare' in norm(qname)
        unit_text = pick(row, UNIT_COLS)
        scale = Decimal(1) if per_share else (parse_scale(unit_text) if unit_text else default_scale)
        if not dates or value is None or scale is None:
            issues.append(f"skipped '{label}': period='{period}', value='{raw}', unit='{unit_text}'")
            continue
        kind = concept.get('period_type') or ('instant' if key in INSTANT else 'duration')
        start, end = (None, dates[1]) if kind == 'instant' else dates
        fact = {'qname': qname, 'start': start, 'end': end,
                'unit': 'INRPerShare' if per_share else 'INR', 'value': format(value * scale, 'f')}
        fid = (qname, start, end)
        if fid in facts and Decimal(facts[fid]['value']) != value * scale:
            conflicts.add(fid)
        facts[fid] = fact
    for fid in conflicts:
        del facts[fid]
        issues.append(f'conflicting values dropped: {fid[0]} {fid[2]}')
    return list(facts.values()), unmapped, issues


def xml(j, facts):
    t = j['taxonomy_config']
    ns = {'xbrli': 'http://www.xbrl.org/2003/instance', 'link': 'http://www.xbrl.org/2003/linkbase',
          'xlink': 'http://www.w3.org/1999/xlink', 'iso4217': 'http://www.xbrl.org/2003/iso4217',
          **t.get('namespaces', {})}
    attrs = ' '.join(f'xmlns:{p}={quoteattr(u)}' for p, u in ns.items())
    entity = escape(j['entity_id'] or 'UNKNOWN_ENTITY')
    contexts, values = {}, []
    for f in facts:
        cid = ('D' + f['start'].replace('-', '') + '_' if f['start'] else 'I') + f['end'].replace('-', '')
        period = (f"<xbrli:startDate>{f['start']}</xbrli:startDate><xbrli:endDate>{f['end']}</xbrli:endDate>"
                  if f['start'] else f"<xbrli:instant>{f['end']}</xbrli:instant>")
        contexts[cid] = (f'<xbrli:context id="{cid}"><xbrli:entity><xbrli:identifier scheme="urn:in:cin">'
                         f'{entity}</xbrli:identifier></xbrli:entity><xbrli:period>{period}</xbrli:period></xbrli:context>')
        values.append(f'<{f["qname"]} contextRef="{cid}" unitRef="{f["unit"]}" decimals="INF">{f["value"]}</{f["qname"]}>')
    units = ('<xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>'
             if any(f['unit'] == 'INR' for f in facts) else '')
    if any(f['unit'] == 'INRPerShare' for f in facts):
        units += ('<xbrli:unit id="INRPerShare"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:INR'
                  '</xbrli:measure></xbrli:unitNumerator><xbrli:unitDenominator><xbrli:measure>xbrli:shares'
                  '</xbrli:measure></xbrli:unitDenominator></xbrli:divide></xbrli:unit>')
    return (f'<?xml version="1.0" encoding="UTF-8"?><xbrli:xbrl {attrs}>'
            f'<link:schemaRef xlink:type="simple" xlink:href={quoteattr(t.get("schema_ref", ""))}/>'
            f'{"".join(contexts.values())}{units}{"".join(values)}</xbrli:xbrl>')


def pub(j):
    return {k: v for k, v in j.items() if k != 'taxonomy_config'}


def convert(j, data):
    if not (j['filename'] or '').lower().endswith('.csv'):
        raise ValueError('only .csv files are supported')
    facts, unmapped, issues = build_facts(j, data)
    issues += [f"unmapped: '{k}' ({v})" for k, v in unmapped.items()]
    if not j['entity_id']:
        issues.append('entity_id missing; placeholder UNKNOWN_ENTITY used')
    if not j['taxonomy_config'].get('schema_ref'):
        issues.append('taxonomy has no schema_ref')
    result = {'unmapped': unmapped, 'issues': issues, 'mapped_facts': len(facts),
              'xbrl': xml(j, facts) if facts else None,
              'status': 'failed' if not facts else 'review_required' if issues else 'completed'}
    if not facts:
        result['error'] = 'no facts produced; see issues'
    return result


async def worker():
    while True:
        jid, data = await queue.get()
        j = jobs[jid]
        j['status'] = 'processing'
        try:
            # A thread lets the timeout fire; it cannot kill the thread itself.
            j.update(await asyncio.wait_for(asyncio.to_thread(convert, j, data), TIMEOUT))
            if j['xbrl']:
                (OUT / f'{jid}.xbrl').write_text(j['xbrl'], encoding='utf-8')
        except asyncio.TimeoutError:
            j.update(status='failed', error='job timeout')
        except Exception as e:
            j.update(status='failed', error=str(e)[:500])
        finally:
            j['completed_at'] = time.time()
            try:
                (OUT / f'{jid}.json').write_text(json.dumps(pub(j), indent=2), encoding='utf-8')
            except OSError as e:
                j.update(status='failed', error=str(e)[:500])
            queue.task_done()


@asynccontextmanager
async def lifespan(app):
    for p in (DATA, UP, OUT):
        p.mkdir(parents=True, exist_ok=True)
    tasks = [asyncio.create_task(worker()) for _ in range(CONC)]
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title='Financial Conversion API', version=VERSION, lifespan=lifespan)


def auth(k):
    if KEY and not hmac.compare_digest((k or '').encode(), KEY.encode()):
        raise HTTPException(401, 'invalid api key')


def get_job(jid, key):
    auth(key)
    if jid not in jobs:
        raise HTTPException(404, 'job not found')
    return jobs[jid]


ApiKey = Header(default=None, alias='X-API-Key')


@app.get('/healthz')
async def healthz():
    return {'status': 'ok', 'service': 'financial-conversion', 'version': VERSION}


@app.post('/v1/jobs', status_code=202)
async def create(file: UploadFile = File(...),
                 taxonomy: str = Query('mca_ind_as'), scale: str = Query('1'),
                 entity_id: str = Query(''), company: str = Query(''),
                 basis: str = Query(''), sector: str = Query(''),
                 taxonomy_f: str | None = Form(None, alias='taxonomy'),
                 scale_f: str | None = Form(None, alias='scale'),
                 entity_id_f: str | None = Form(None, alias='entity_id'),
                 company_f: str | None = Form(None, alias='company'),
                 basis_f: str | None = Form(None, alias='basis'),
                 sector_f: str | None = Form(None, alias='sector'),
                 x_api_key: str | None = ApiKey):
    auth(x_api_key)
    k, t = tax(taxonomy_f or taxonomy)
    data = await file.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise HTTPException(413, 'file exceeds upload limit')
    jid = str(uuid.uuid4())
    jobs[jid] = {'job_id': jid, 'taxonomy': k, 'taxonomy_config': t, 'status': 'queued',
                 'filename': file.filename, 'scale': scale_f or scale,
                 'entity_id': entity_id_f or entity_id, 'company': company_f or company,
                 'basis': basis_f or basis, 'sector': sector_f or sector,
                 'sha256': hashlib.sha256(data).hexdigest(), 'created_at': time.time()}
    (UP / f'{jid}-{Path(file.filename or "upload").name}').write_bytes(data)
    await queue.put((jid, data))
    return {'job_id': jid, 'taxonomy': k, 'status': 'queued'}


@app.get('/v1/jobs/{jid}')
async def status(jid: str, x_api_key: str | None = ApiKey):
    return pub(get_job(jid, x_api_key))


@app.get('/v1/jobs/{jid}/result')
@app.get('/v1/jobs/{jid}/result.json')
async def result(jid: str, x_api_key: str | None = ApiKey):
    j = get_job(jid, x_api_key)
    code = 200 if j['status'] in ('completed', 'review_required') else 409
    return JSONResponse(pub(j), status_code=code)


@app.get('/v1/jobs/{jid}/result.xbrl')
async def result_xbrl(jid: str, x_api_key: str | None = ApiKey):
    j = get_job(jid, x_api_key)
    if j['status'] not in ('completed', 'review_required') or not j.get('xbrl'):
        raise HTTPException(409, 'XBRL output is not available')
    return Response(j['xbrl'], media_type='application/xml',
                    headers={'Content-Disposition': f'attachment; filename="{jid}.xbrl"'})
