"""
Financial Conversion API v0.6.0

Features:
- Persistent SQLite jobs
- CSV, JSON, XLSX/XLSM and PDF table extraction
- Latest taxonomy selection
- Exact and normalized concept mapping
- Safe semantic fallback mapping
- Taxonomy element validation
- JSON result output
- Raw XBRL output
- Manual review overrides
- Restart recovery for queued/processing jobs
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

from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    UploadFile,
)
from fastapi.responses import JSONResponse, Response


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

MAX_UPLOAD = int(os.getenv("MAX_UPLOAD_BYTES", "25000000"))
CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "2")))
TIMEOUT = max(1, int(os.getenv("JOB_TIMEOUT_SECONDS", "120")))
API_KEY = os.getenv("API_KEY", "")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data")).resolve()
UPLOAD_DIR = DATA_DIR / "uploads"
RESULT_DIR = DATA_DIR / "results"

CONFIG_PATH = Path(
    os.getenv("CONFIG_PATH", "/app/concept_map.json")
).resolve()

TAXONOMY_ROOT = Path(
    os.getenv("TAXONOMY_DIR", "/app/taxonomies")
).resolve()

DB_PATH = DATA_DIR / "jobs.db"

LOCK = threading.Lock()
QUEUE: asyncio.Queue[str] = asyncio.Queue()


NS_XSD = "http://www.w3.org/2001/XMLSchema"
NS_XBRLI = "http://www.xbrl.org/2003/instance"
NS_LINK = "http://www.xbrl.org/2003/linkbase"
NS_XLINK = "http://www.w3.org/1999/xlink"
NS_ISO4217 = "http://www.xbrl.org/2003/iso4217"


# ---------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------

def db_connection():
    return closing(sqlite3.connect(DB_PATH, timeout=30))


def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    RESULT_DIR.mkdir(parents=True, exist_ok=True)

    with LOCK, db_connection() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                body TEXT NOT NULL
            )
            """
        )
        connection.commit()


def save_job(job: dict):
    with LOCK, db_connection() as connection:
        connection.execute(
            """
            INSERT OR REPLACE INTO jobs(id, body)
            VALUES(?, ?)
            """,
            (
                job["id"],
                json.dumps(job, default=str),
            ),
        )
        connection.commit()


def load_job(job_id: str) -> Optional[dict]:
    with LOCK, db_connection() as connection:
        row = connection.execute(
            "SELECT body FROM jobs WHERE id = ?",
            (job_id,),
        ).fetchone()

    if not row:
        return None

    return json.loads(row[0])


def pending_job_ids():
    with LOCK, db_connection() as connection:
        rows = connection.execute(
            "SELECT id, body FROM jobs"
        ).fetchall()

    pending = []

    for job_id, body in rows:
        job = json.loads(body)

        if job.get("status") in {"queued", "processing"}:
            pending.append(job_id)

    return pending


# ---------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------

def normalize(value: str) -> str:
    """
    Makes labels comparable.

    RevenueFromOperations
    Revenue From Operations
    revenue-from-operations

    all normalize to the same value.
    """
    return re.sub(
        r"[^a-z0-9]+",
        "",
        str(value).lower(),
    )


def safe_xml_text(value) -> str:
    return str(value).strip()


def parse_number(value) -> Optional[Decimal]:
    if value is None:
        return None

    text = str(value).strip()
    text = text.replace(",", "")

    if text in {"", "-", "--", "NA", "N/A", "nil", "Nil"}:
        return None

    negative = text.startswith("(") and text.endswith(")")
    text = text.strip("()")

    try:
        number = Decimal(text)
    except InvalidOperation:
        return None

    return -number if negative else number


def version_key(value: dict):
    """
    Extracts the newest year/date from path, schema_ref or version.

    Example:
    2018-03-31 < 2020-03-31 < 2022-09-30
    """
    source = " ".join(
        str(value.get(field, ""))
        for field in ("schema_ref", "path", "version")
    )

    matches = re.findall(
        r"(20\d{2})(?:[-_.](\d{2}))?(?:[-_.](\d{2}))?",
        source,
    )

    if not matches:
        return (0, 0, 0)

    versions = []

    for year, month, day in matches:
        versions.append(
            (
                int(year),
                int(month or 0),
                int(day or 0),
            )
        )

    return max(versions)


def public_job(job: dict) -> dict:
    hidden = {
        "taxonomy_config",
        "extracted_internal",
        "overrides",
    }

    return {
        key: value
        for key, value in job.items()
        if key not in hidden
    }


# ---------------------------------------------------------------------
# Taxonomy configuration
# ---------------------------------------------------------------------

@lru_cache(maxsize=1)
def load_config() -> dict:
    if not CONFIG_PATH.is_file():
        return {"taxonomies": {}}

    return json.loads(
        CONFIG_PATH.read_text(encoding="utf-8")
    )


def taxonomy_config(requested_name: str):
    config = load_config().get("taxonomies", {})

    aliases = {
        "in-bse-fin": "mca_ind_as",
        "in_bse_fin": "mca_ind_as",
        "mca-ind-as": "mca_ind_as",
        "mca_ind_as": "mca_ind_as",
    }

    requested_name = aliases.get(
        requested_name.lower(),
        requested_name,
    )

    if requested_name in config:
        return requested_name, config[requested_name]

    requested_normalized = normalize(requested_name)
    candidates = []

    for key, value in config.items():
        path = str(value.get("path", ""))

        candidates.append((key, value))

        if normalize(key) == requested_normalized:
            return key, value

        if normalize(path) == requested_normalized:
            return key, value

    # Fallback for partial names.
    matching = []

    for key, value in candidates:
        combined = normalize(
            f"{key} {value.get('path', '')}"
        )

        if requested_normalized in combined:
            matching.append((key, value))

    if matching:
        # Latest version wins.
        matching.sort(
            key=lambda item: (
                version_key(item[1]),
                str(item[1].get("schema_ref", "")),
            ),
            reverse=True,
        )

        return matching[0]

    raise HTTPException(
        status_code=400,
        detail=(
            f"unknown taxonomy '{requested_name}'. "
            f"Known: {sorted(config)}"
        ),
    )


@lru_cache(maxsize=32)
def load_taxonomy_elements(taxonomy_name: str) -> frozenset:
    """
    Loads actual global XSD element names from the selected taxonomy.
    """
    _, taxonomy = taxonomy_config(taxonomy_name)

    relative_path = taxonomy.get("path", taxonomy_name)
    root = TAXONOMY_ROOT / relative_path

    elements = set()

    if not root.exists():
        return frozenset()

    for xsd_file in root.rglob("*.xsd"):
        try:
            tree = ET.parse(xsd_file)
        except Exception:
            continue

        xsd_root = tree.getroot()

        for element in xsd_root.findall(
            f"{{{NS_XSD}}}element"
        ):
            name = element.attrib.get("name")

            if name:
                elements.add(name)

    return frozenset(elements)


# ---------------------------------------------------------------------
# Mapping
# ---------------------------------------------------------------------

SEMANTIC_GROUPS = {
    "totalexpenses": {
        "totalexpenses",
        "totalexpense",
        "expenses",
        "totalexpenditure",
    },
    "profitloss": {
        "profitloss",
        "netprofit",
        "netincome",
        "profitaftertax",
        "profitfortheperiod",
    },
    "earningspersharebasic": {
        "earningspersharebasic",
        "basiceps",
        "epsbasic",
        "basicearningspershare",
    },
    "totalassets": {
        "totalassets",
        "assets",
    },
    "totalliabilities": {
        "totalliabilities",
        "liabilities",
    },
    "equity": {
        "equity",
        "totalequity",
        "equityattributabletoowners",
    },
    "revenuefromoperations": {
        "revenuefromoperations",
        "revenue",
        "turnover",
    },
    "otherincome": {
        "otherincome",
    },
    "profitbeforetax": {
        "profitbeforetax",
        "profitbeforetaxation",
    },
}


def concept_qname(label: str, taxonomy: dict) -> Optional[str]:
    aliases = taxonomy.get("aliases", {})
    concepts = taxonomy.get("concepts", {})
    labels = taxonomy.get("labels", {})

    # 1. Exact alias.
    if label in aliases:
        return aliases[label]

    # 2. Normalized alias.
    target = normalize(label)

    for alias, qname in aliases.items():
        if normalize(alias) == target:
            return qname

    # 3. Exact concept-name fallback.
    hits = []

    for concept_name, concept in concepts.items():
        if normalize(concept_name) == target:
            qname = concept.get("qname")

            if qname:
                hits.append(qname)

    if len(set(hits)) == 1:
        return hits[0]

    # 4. Label fallback.
    for concept_name, concept_labels in labels.items():
        if not isinstance(concept_labels, list):
            continue

        for concept_label in concept_labels:
            if normalize(concept_label) == target:
                concept = concepts.get(concept_name, {})
                qname = concept.get("qname")

                if qname:
                    hits.append(qname)

    if len(set(hits)) == 1:
        return hits[0]

    # 5. Semantic fallback.
    selected_group = None

    for group_name, terms in SEMANTIC_GROUPS.items():
        if target in terms:
            selected_group = terms
            break

    if not selected_group:
        return None

    semantic_hits = []

    for concept_name, concept in concepts.items():
        searchable = [
            concept_name,
            concept.get("label", ""),
        ]

        searchable.extend(
            labels.get(concept_name, [])
            if isinstance(labels.get(concept_name, []), list)
            else []
        )

        combined = normalize(" ".join(searchable))

        if any(term in combined for term in selected_group):
            qname = concept.get("qname")

            if qname:
                semantic_hits.append(qname)

    unique_hits = set(semantic_hits)

    # Only use fallback when exactly one concept is found.
    if len(unique_hits) == 1:
        return next(iter(unique_hits))

    return None


# ---------------------------------------------------------------------
# Extraction
# ---------------------------------------------------------------------

PERIOD_PATTERN = re.compile(
    r"^FY\s*(\d{4})\s*[-/]\s*(\d{2,4})$",
    re.IGNORECASE,
)

LABEL_KEYS = (
    "metric",
    "line_item",
    "particulars",
    "item",
    "label",
)


def rows_to_facts(rows: list, default_label: str):
    facts = []
    warnings = []

    for row in rows:
        clean_row = {
            str(key).strip(): value
            for key, value in row.items()
            if key is not None
        }

        label = None

        for key in LABEL_KEYS:
            if clean_row.get(key):
                label = str(clean_row[key]).strip()
                break

        label = label or default_label or "UNSPECIFIED"

        identifiers = {
            key: value
            for key, value in clean_row.items()
            if not PERIOD_PATTERN.match(key)
            and key not in LABEL_KEYS
        }

        for column, raw_value in clean_row.items():
            match = PERIOD_PATTERN.match(column)

            if not match:
                continue

            number = parse_number(raw_value)

            if number is None:
                continue

            start_year = int(match.group(1))
            end_year_text = match.group(2)

            if len(end_year_text) == 2:
                end_year = int(str(start_year)[:2] + end_year_text)
            else:
                end_year = int(end_year_text)

            facts.append(
                {
                    "label": label,
                    "value": str(number),
                    "start": f"{start_year}-04-01",
                    "end": f"{end_year}-03-31",
                    "period_col": column,
                    "ids": identifiers,
                }
            )

    if not facts:
        warnings.append(
            "No period columns like FY2024-25 were found."
        )

    return facts, warnings


def extract_file(
    filename: str,
    data: bytes,
    default_label: str,
) -> dict:
    name = filename.lower()

    result = {
        "facts": [],
        "tables": [],
        "warnings": [],
    }

    if name.endswith(".json"):
        payload = json.loads(
            data.decode("utf-8", errors="replace")
        )

        rows = (
            payload
            if isinstance(payload, list)
            else payload.get("rows", [payload])
        )

        result["facts"], result["warnings"] = rows_to_facts(
            rows,
            default_label,
        )

    elif name.endswith(".csv"):
        rows = list(
            csv.DictReader(
                io.StringIO(
                    data.decode("utf-8-sig", errors="replace")
                )
            )
        )

        result["facts"], result["warnings"] = rows_to_facts(
            rows,
            default_label,
        )

    elif name.endswith((".xlsx", ".xlsm")):
        import openpyxl

        workbook = openpyxl.load_workbook(
            io.BytesIO(data),
            read_only=True,
            data_only=True,
        )

        worksheet = workbook.worksheets[0]
        iterator = worksheet.iter_rows(values_only=True)

        header = [
            str(value) if value is not None else ""
            for value in next(iterator, [])
        ]

        rows = [
            dict(zip(header, row))
            for row in iterator
        ]

        result["facts"], result["warnings"] = rows_to_facts(
            rows,
            default_label,
        )

    elif name.endswith(".pdf"):
        import pdfplumber

        with pdfplumber.open(io.BytesIO(data)) as pdf:
            for page_number, page in enumerate(
                pdf.pages[:60],
                start=1,
            ):
                for table in page.extract_tables():
                    result["tables"].append(
                        {
                            "page": page_number,
                            "rows": table,
                        }
                    )

        if not result["tables"]:
            result["warnings"].append(
                "No PDF tables found. The PDF may be scanned and require OCR."
            )
        else:
            result["warnings"].append(
                "PDF tables were extracted for review."
            )

    else:
        result["warnings"].append(
            f"Unsupported file type: {filename}"
        )

    return result


# ---------------------------------------------------------------------
# XBRL generation
# ---------------------------------------------------------------------

def split_qname(qname: str):
    prefix, separator, local_name = qname.partition(":")

    if not separator or not prefix or not local_name:
        return None, None

    return prefix, local_name


def build_xbrl(job: dict, mapped_facts: list) -> Optional[str]:
    if not mapped_facts:
        return None

    taxonomy = job["taxonomy_config"]
    namespaces = taxonomy.get("namespaces", {})

    # Ensure required namespaces exist.
    namespaces = dict(namespaces)
    namespaces.setdefault("xbrli", NS_XBRLI)
    namespaces.setdefault("link", NS_LINK)
    namespaces.setdefault("xlink", NS_XLINK)
    namespaces.setdefault("iso4217", NS_ISO4217)

    root = ET.Element(
        f"{{{NS_XBRLI}}}xbrl"
    )

    for prefix, uri in namespaces.items():
        ET.register_namespace(prefix, uri)

    schema_ref = taxonomy.get("schema_ref", "")

    ET.SubElement(
        root,
        f"{{{NS_LINK}}}schemaRef",
        {
            f"{{{NS_XLINK}}}type": "simple",
            f"{{{NS_XLINK}}}href": schema_ref,
        },
    )

    contexts = {}

    for fact in mapped_facts:
        context_key = (
            fact["start"],
            fact["end"],
        )

        if context_key in contexts:
            continue

        context_id = (
            "D"
            + fact["start"].replace("-", "")
            + "_"
            + fact["end"].replace("-", "")
        )

        contexts[context_key] = context_id

        context = ET.SubElement(
            root,
            f"{{{NS_XBRLI}}}context",
            {"id": context_id},
        )

        entity = ET.SubElement(
            context,
            f"{{{NS_XBRLI}}}entity",
        )

        identifier = ET.SubElement(
            entity,
            f"{{{NS_XBRLI}}}identifier",
            {
                "scheme": taxonomy.get(
                    "entity_scheme",
                    "urn:in:cin",
                )
            },
        )

        identifier.text = str(
            job.get("entity_id") or "UNKNOWN_ENTITY"
        )

        period = ET.SubElement(
            context,
            f"{{{NS_XBRLI}}}period",
        )

        ET.SubElement(
            period,
            f"{{{NS_XBRLI}}}startDate",
        ).text = fact["start"]

        ET.SubElement(
            period,
            f"{{{NS_XBRLI}}}endDate",
        ).text = fact["end"]

    unit = ET.SubElement(
        root,
        f"{{{NS_XBRLI}}}unit",
        {"id": "INR"},
    )

    ET.SubElement(
        unit,
        f"{{{NS_XBRLI}}}measure",
    ).text = "iso4217:INR"

    elements = load_taxonomy_elements(job["taxonomy"])

    for fact in mapped_facts:
        prefix, local_name = split_qname(
            fact["qname"]
        )

        if not prefix or not local_name:
            continue

        namespace_uri = namespaces.get(prefix)

        if not namespace_uri:
            continue

        # Safety check before writing facts.
        if elements and local_name not in elements:
            continue

        element = ET.SubElement(
            root,
            f"{{{namespace_uri}}}{local_name}",
            {
                "contextRef": contexts[
                    (fact["start"], fact["end"])
                ],
                "unitRef": "INR",
                "decimals": "0",
            },
        )

        element.text = safe_xml_text(fact["value"])

    xml_bytes = ET.tostring(
        root,
        encoding="unicode",
    )

    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        + xml_bytes
    )


# ---------------------------------------------------------------------
# Job processing
# ---------------------------------------------------------------------

def build_result(job: dict, extracted: dict) -> dict:
    _, taxonomy = taxonomy_config(job["taxonomy"])

    elements = load_taxonomy_elements(
        job["taxonomy"]
    )

    issues = list(extracted.get("warnings", []))
    unmapped = {}
    mapped = []

    aliases = taxonomy.get("aliases", {})
    overrides = job.get("overrides", {})

    combined_mapping = dict(aliases)
    combined_mapping.update(overrides)

    for fact in extracted.get("facts", []):
        label = fact["label"]
        qname = concept_qname(
            label,
            {
                **taxonomy,
                "aliases": combined_mapping,
            },
        )

        prefix, local_name = split_qname(qname or "")

        if not qname:
            unmapped[label] = "no mapping"
            continue

        if not prefix or not local_name:
            unmapped[label] = (
                f"invalid QName '{qname}'"
            )
            continue

        namespaces = taxonomy.get("namespaces", {})

        if prefix not in namespaces:
            unmapped[label] = (
                f"namespace for prefix '{prefix}' "
                "not configured"
            )
            continue

        if elements and local_name not in elements:
            unmapped[label] = (
                f"'{qname}' not found in loaded taxonomy"
            )
            continue

        mapped.append(
            {
                **fact,
                "qname": qname,
                "prefix": prefix,
                "local_name": local_name,
            }
        )

    for label, reason in unmapped.items():
        issues.append(
            f"unmapped: '{label}' ({reason})"
        )

    bases = {
        fact["ids"].get("basis")
        for fact in extracted.get("facts", [])
        if fact["ids"].get("basis")
    }

    if len(bases) > 1:
        issues.append(
            "Multiple bases found in one file. "
            "Standalone and consolidated data should "
            "be submitted separately."
        )

    if not job.get("entity_id"):
        issues.append(
            "entity_id was not supplied."
        )

    if not taxonomy.get("schema_ref"):
        issues.append(
            "schema_ref is missing."
        )

    xml = build_xbrl(
        job,
        mapped,
    )

    status = (
        "ready_for_validation"
        if xml and not issues
        else "review_required"
    )

    return {
        "job_id": job["id"],
        "taxonomy": job["taxonomy"],
        "status": status,
        "xbrl": xml,
        "mapped_facts": len(mapped),
        "unmapped": unmapped,
        "issues": issues,
        "extracted": extracted.get("facts", []),
        "tables": extracted.get("tables", []),
        "note": (
            "ready_for_validation means mapped and complete, "
            "not filing-valid. Validate with the applicable "
            "XBRL validator before filing."
        ),
    }


def process_job(
    job: dict,
    data: Optional[bytes],
) -> dict:
    if data is not None:
        extracted = extract_file(
            job["filename"],
            data,
            job.get("metric") or "",
        )

        job["extracted_internal"] = extracted

    return build_result(
        job,
        job["extracted_internal"],
    )


# ---------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------

def authenticate(
    x_api_key: Optional[str] = Header(
        default=None,
        alias="X-API-Key",
    )
):
    if API_KEY and not hmac.compare_digest(
        x_api_key or "",
        API_KEY,
    ):
        raise HTTPException(
            status_code=401,
            detail="invalid api key",
        )


# ---------------------------------------------------------------------
# Lifespan and workers
# ---------------------------------------------------------------------

@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()

    workers = [
        asyncio.create_task(worker_loop())
        for _ in range(CONCURRENCY)
    ]

    for job_id in pending_job_ids():
        await QUEUE.put(job_id)

    yield

    for worker_task in workers:
        worker_task.cancel()


app = FastAPI(
    title="Financial Conversion API",
    version="0.6.0",
    lifespan=lifespan,
)


async def worker_loop():
    while True:
        job_id = await QUEUE.get()
        job = load_job(job_id)

        try:
            if not job:
                continue

            job["status"] = "processing"
            save_job(job)

            upload_path = UPLOAD_DIR / job_id
            data = upload_path.read_bytes()

            result = await asyncio.wait_for(
                asyncio.to_thread(
                    process_job,
                    job,
                    data,
                ),
                timeout=TIMEOUT,
            )

            job["result"] = result
            job["status"] = result["status"]
            job["completed_at"] = time.time()

            result_json_path = (
                RESULT_DIR / f"{job_id}.json"
            )

            result_json_path.write_text(
                json.dumps(
                    result,
                    indent=2,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            if result.get("xbrl"):
                result_xbrl_path = (
                    RESULT_DIR / f"{job_id}.xbrl"
                )

                result_xbrl_path.write_text(
                    result["xbrl"],
                    encoding="utf-8",
                )

        except asyncio.TimeoutError:
            job["status"] = "failed"
            job["error"] = "job timeout"

        except Exception as exc:
            job["status"] = "failed"
            job["error"] = str(exc)[:1000]

        finally:
            if job:
                save_job(job)

            QUEUE.task_done()


# ---------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------

@app.get("/healthz")
async def healthz():
    return {
        "status": "ok",
        "service": "financial-conversion",
        "version": "0.6.0",
    }


@app.post(
    "/v1/jobs",
    status_code=202,
    dependencies=[Depends(authenticate)],
)
async def create_job(
    file: UploadFile = File(...),
    taxonomy: str = Form("mca_ind_as"),
    scale: Optional[int] = Form(None),
    entity_id: Optional[str] = Form(None),
    metric: Optional[str] = Form(None),
):
    if not file.filename:
        raise HTTPException(
            status_code=400,
            detail="filename required",
        )

    taxonomy_name, _ = taxonomy_config(taxonomy)

    data = await file.read(MAX_UPLOAD + 1)

    if len(data) > MAX_UPLOAD:
        raise HTTPException(
            status_code=413,
            detail="file exceeds upload limit",
        )

    job_id = str(uuid.uuid4())

    digest = hashlib.sha256(data).hexdigest()

    (UPLOAD_DIR / job_id).write_bytes(data)

    job = {
        "id": job_id,
        "status": "queued",
        "filename": file.filename,
        "content_type": file.content_type,
        "sha256": digest,
        "taxonomy": taxonomy_name,
        "scale": scale,
        "entity_id": entity_id,
        "metric": metric,
        "overrides": {},
        "created_at": time.time(),
    }

    save_job(job)
    await QUEUE.put(job_id)

    return {
        "job_id": job_id,
        "status": "queued",
        "sha256": digest,
        "taxonomy": taxonomy_name,
    }


@app.get(
    "/v1/jobs/{job_id}",
    dependencies=[Depends(authenticate)],
)
async def job_status(job_id: str):
    job = load_job(job_id)

    if not job:
        raise HTTPException(
            status_code=404,
            detail="job not found",
        )

    result = job.get("result")

    response = {
        key: value
        for key, value in job.items()
        if key not in {
            "result",
            "extracted_internal",
            "overrides",
        }
    }

    if result:
        response.update(
            {
                "status": result.get(
                    "status",
                    job["status"],
                ),
                "mapped_facts": result.get(
                    "mapped_facts",
                    0,
                ),
                "unmapped": result.get(
                    "unmapped",
                    {},
                ),
                "issues": result.get(
                    "issues",
                    [],
                ),
            }
        )

    return response


@app.get(
    "/v1/jobs/{job_id}/result",
    dependencies=[Depends(authenticate)],
)
async def job_result(job_id: str):
    job = load_job(job_id)

    if not job:
        raise HTTPException(
            status_code=404,
            detail="job not found",
        )

    result = job.get("result")

    if not result:
        return JSONResponse(
            content={
                "job_id": job_id,
                "status": job["status"],
            },
            status_code=409,
        )

    if result["status"] not in {
        "completed",
        "review_required",
        "ready_for_validation",
    }:
        return JSONResponse(
            content=result,
            status_code=409,
        )

    return result


@app.get(
    "/v1/jobs/{job_id}/result.json",
    dependencies=[Depends(authenticate)],
)
async def result_json(job_id: str):
    return await job_result(job_id)


@app.get(
    "/v1/jobs/{job_id}/result.xbrl",
    dependencies=[Depends(authenticate)],
)
async def result_xbrl(job_id: str):
    job = load_job(job_id)

    if not job:
        raise HTTPException(
            status_code=404,
            detail="job not found",
        )

    result = job.get("result", {})
    xml = result.get("xbrl")

    if not xml:
        raise HTTPException(
            status_code=409,
            detail=(
                "No XBRL instance was generated. "
                "See result.json for mapping issues."
            ),
        )

    return Response(
        content=xml,
        media_type="application/xml",
        headers={
            "Content-Disposition": (
                f'attachment; filename="{job_id}.xbrl"'
            )
        },
    )


@app.post(
    "/v1/jobs/{job_id}/review",
    dependencies=[Depends(authenticate)],
)
async def review_job(
    job_id: str,
    body: dict,
):
    job = load_job(job_id)

    if not job:
        raise HTTPException(
            status_code=404,
            detail="job not found",
        )

    if "extracted_internal" not in job:
        raise HTTPException(
            status_code=409,
            detail="job has not been extracted yet",
        )

    mappings = body.get("mappings", {})

    if not isinstance(mappings, dict):
        raise HTTPException(
            status_code=400,
            detail="mappings must be an object",
        )

    job.setdefault("overrides", {}).update(mappings)

    if body.get("scale") is not None:
        job["scale"] = body["scale"]

    if body.get("entity_id") is not None:
        job["entity_id"] = body["entity_id"]

    result = process_job(job, None)

    job["result"] = result
    job["status"] = result["status"]

    save_job(job)

    return result


@app.get(
    "/v1/taxonomies/{taxonomy_name}/elements",
    dependencies=[Depends(authenticate)],
)
async def search_taxonomy_elements(
    taxonomy_name: str,
    q: str = "",
):
    taxonomy_config(taxonomy_name)

    elements = load_taxonomy_elements(
        taxonomy_name
    )

    query = normalize(q)

    matches = sorted(
        element
        for element in elements
        if query in normalize(element)
    )

    return {
        "taxonomy": taxonomy_name,
        "loaded": len(elements),
        "matches": matches[:200],
    }
