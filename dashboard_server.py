#!/usr/bin/env python3
import csv
import datetime
import glob
import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time
from email.parser import BytesParser
from email.policy import default
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

try:
    import fcntl
except ImportError:
    fcntl = None
    import msvcrt

import oracledb

# ============================================================
# CONFIGURATION - Edit host, port, DB defaults, and script path
# ============================================================
IS_WINDOWS        = os.name == "nt"
DEFAULT_UNIX_PORT = 7001
DEFAULT_WIN_PORT  = 0  # 0 = OS automatically picks any free available port on Windows

HOST = "127.0.0.1" if IS_WINDOWS else "0.0.0.0"
_env_port = os.environ.get("PORT", "").strip()
if _env_port:
    PORT = int(_env_port)
else:
    PORT = DEFAULT_WIN_PORT if IS_WINDOWS else DEFAULT_UNIX_PORT

PERL_SCRIPT_PATH = "/opt/portal/brm12/BRM/sys/test/bill_now_validate.pl"  # <-- UPDATE IF NEEDED
TEMP_DIR         = tempfile.gettempdir()
LOCK_FILE_PATH   = os.path.join(TEMP_DIR, "brm_bill_now_validation.lock")
ALLOWED_ROOT_DIR = "/opt/portal/brm12/BRM/sys/test"
DB_CALL_TIMEOUT  = int(os.environ.get("DB_CALL_TIMEOUT", 120))  # seconds
RUN_TIMEOUT      = int(os.environ.get("RUN_TIMEOUT", 7200))
REQUEST_TIMEOUT  = int(os.environ.get("REQUEST_TIMEOUT", 900))
MAX_BODY_BYTES   = int(os.environ.get("MAX_BODY_BYTES", 64 * 1024 * 1024))
RESTART_DELAY    = int(os.environ.get("RESTART_DELAY", 5))
DEFAULT_SCHEMA   = "PIN01"
DEFAULT_TABLE    = "AMOUNT_COMPARISON_RESULTS"
BRM_SCHEMAS      = ["BRMT", "BRM", "BRMTF", "BRMVI"]
BASE_DIR         = os.path.dirname(os.path.abspath(__file__))
TORONTO_TZ       = ZoneInfo("America/Toronto")

CLFY_DB_USER = os.environ.get("CLFY_DB_USER") or "VZUSER_MITTDE1"
CLFY_DB_PWD  = os.environ.get("CLFY_DB_PWD")  or "Winter_123"
CLFY_DB_SID  = os.environ.get("CLFY_DB_SID")  or (
    "(DESCRIPTION=(SDU=32767)(ADDRESS=(PROTOCOL=TCP)(HOST=clfyrtrp.tracfone.com)(PORT=1531))"
    "(CONNECT_DATA=(SERVICE_NAME=CLFYRTRP)))"
)

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(threadName)s %(message)s",
)
LOGGER = logging.getLogger("brm-dashboard")

DB_COLUMNS = [
    "EXECUTION_TIME",
    "EXECUTION_EPOCH",
    "ACCOUNT_NO",
    "ACCOUNT_OBJ_ID0",
    "AAC_SOURCE",
    "GL_SEGMENT",
    "CYCLE_END_T",
    "QUOTE_AMOUNT",
    "ESTIMATE_AMOUNT",
    "CYCLE_FORWARD",
    "BILL_NOW",
    "QUOTE_VS_ESTIMATE_DIFF",
    "QUOTE_VS_ESTIMATE_FLAG",
    "QUOTE_VS_CYCLE_DIFF",
    "QUOTE_VS_CYCLE_FLAG",
    "CYCLE_VS_BILL_NOW_DIFF",
    "CYCLE_VS_BILL_NOW_FLAG",
    "LOG_DIRECTORY",
]

BRAND_TABLE_MAP = {
    "ST":           "TF_SERVICE_ST_INFO_T",
    "TBV":          "TF_SERVICE_TBV_INFO_T",
    "SM":           "TF_SERVICE_SM_INFO_T",
    "WFM":          "TF_SERVICE_WFM_INFO_T",
    "TRACFONE":     "TF_SERVICE_TRACFONE_INFO_T",
    "TF":           "TF_SERVICE_TRACFONE_INFO_T",
    "VISIBLE":      "TF_SERVICE_VISIBLE_INFO_T",
    "VI":           "TF_SERVICE_VISIBLE_INFO_T",
    "SIMPLEMOBILE": "TF_SERVICE_SM_INFO_T",
    "WALMART":      "TF_SERVICE_WFM_INFO_T",
}

META_CACHE_TTL = int(os.environ.get("META_CACHE_TTL", 3600))
_META_CACHE = {}

SCHEMA_DEFAULT_BRAND = {
    "BRMT":  "TBV",
    "BRM":   "SM",
    "BRMTF": "TRACFONE",
    "BRMVI": "VISIBLE",
}

BRAND_RUN_CONFIG = {
    "ST":  {"gl_segment": ".st",           "operations": "quote"},
    "TBV": {"gl_segment": ".tbv",          "operations": "quote,estimate"},
    "SM":  {"gl_segment": ".simplemobile", "operations": "quote"},
    "WFM": {"gl_segment": ".walmart",      "operations": "quote"},
    "TF":  {"gl_segment": ".tracfone",     "operations": "quote"},
    "VI":  {"gl_segment": ".visible",      "operations": "estimate"},
}


# ============================================================
# FAST PYTHON EPOCH -> AMERICA/TORONTO FORMATTERS (NO PL/SQL CALLS)
# ============================================================
def fmt_epoch_dt(epoch_val):
    """Convert Unix epoch seconds to 'YYYY-MM-DD HH:MM:SS' in America/Toronto in pure Python."""
    if epoch_val is None or epoch_val == "":
        return ""
    try:
        ts = int(float(epoch_val))
        if ts <= 0:
            return ""
        return datetime.datetime.fromtimestamp(ts, tz=TORONTO_TZ).strftime("%Y-%m-%d %H:%M:%S")
    except (ValueError, OSError, OverflowError):
        return str(epoch_val)


def fmt_epoch_date(epoch_val):
    """Convert Unix epoch seconds to 'YYYY-MM-DD' in America/Toronto in pure Python."""
    if epoch_val is None or epoch_val == "":
        return ""
    try:
        ts = int(float(epoch_val))
        if ts <= 0:
            return ""
        return datetime.datetime.fromtimestamp(ts, tz=TORONTO_TZ).strftime("%Y-%m-%d")
    except (ValueError, OSError, OverflowError):
        return str(epoch_val)


def date_str_to_epoch(date_str, end_of_day=False):
    """Convert 'YYYY-MM-DD' in America/Toronto to Unix epoch seconds for indexed range scans."""
    dt = datetime.datetime.strptime(date_str, "%Y-%m-%d").replace(
        hour=23 if end_of_day else 0,
        minute=59 if end_of_day else 0,
        second=59 if end_of_day else 0,
        tzinfo=TORONTO_TZ,
    )
    return int(dt.timestamp())


# ============================================================
# CROSS-PLATFORM FILE LOCKING (Linux fcntl / Windows msvcrt)
# ============================================================
def acquire_nonblocking_lock(lock_path):
    """Acquire a non-blocking exclusive file lock on both Unix and Windows."""
    fd = open(lock_path, "a+")
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        else:
            fd.seek(0)
            msvcrt.locking(fd.fileno(), msvcrt.LK_NBLCK, 1)
        return fd
    except (BlockingIOError, OSError):
        fd.close()
        return None


def release_lock(fd):
    """Release and close a file lock acquired via acquire_nonblocking_lock."""
    if fd is None:
        return
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        else:
            fd.seek(0)
            msvcrt.locking(fd.fileno(), msvcrt.LK_UNLCK, 1)
    except OSError:
        pass
    finally:
        fd.close()


# ============================================================
# ORACLE CONNECTION POOLING (python-oracledb)
# ============================================================
_POOL_LOCK = threading.Lock()
_POOLS = {}


def _init_oracle_client_if_available():
    """Prefer Thick mode automatically if Oracle Instant Client is installed (faster on VPN/WAN), else Thin mode."""
    if os.environ.get("ORACLE_THIN") == "1":
        LOGGER.info("Using python-oracledb Thin mode (ORACLE_THIN=1)")
        return
    try:
        lib_dir = os.environ.get("ORACLE_CLIENT_LIB") or None
        oracledb.init_oracle_client(lib_dir=lib_dir)
        LOGGER.info("Initialized python-oracledb in Thick mode (native OCI)")
    except Exception:
        LOGGER.info("Using python-oracledb in Thin mode")


_init_oracle_client_if_available()


def _get_pool(db="clfy"):
    """Lazily create and return a thread-safe SessionPool for 'clfy' or 'pin'."""
    if db in _POOLS:
        return _POOLS[db]

    with _POOL_LOCK:
        if db in _POOLS:
            return _POOLS[db]

        if db == "pin":
            db_user = os.environ.get("PIN_DB_USER", "")
            db_pwd  = os.environ.get("PIN_DB_PWD", "")
            db_sid  = os.environ.get("PIN_DB_SID", "")
            for name, val in (("PIN_DB_USER", db_user), ("PIN_DB_PWD", db_pwd), ("PIN_DB_SID", db_sid)):
                if not val:
                    raise RuntimeError(f"Environment variable {name} is not set on the server.")
        else:
            db_user = CLFY_DB_USER
            db_pwd  = CLFY_DB_PWD
            db_sid  = CLFY_DB_SID

        t0 = time.perf_counter()
        pool = oracledb.create_pool(
            user=db_user,
            password=db_pwd,
            dsn=db_sid,
            min=1,
            max=6,
            increment=1,
            ping_interval=60,
            stmtcachesize=40,
        )
        _POOLS[db] = pool
        LOGGER.info("[PERF] Created Oracle pool '%s' in %.0f ms", db, (time.perf_counter() - t0) * 1000)
        return pool


def db_query_rows(sql, binds=None, cols=None, db="clfy", arraysize=500):
    """Execute a SELECT statement using pooled python-oracledb connection."""
    t0 = time.perf_counter()
    cleaned_sql = sql.strip().rstrip(";")
    pool = _get_pool(db)
    with pool.acquire() as conn:
        conn.call_timeout = DB_CALL_TIMEOUT * 1000
        with conn.cursor() as cur:
            cur.arraysize = arraysize
            cur.prefetchrows = arraysize
            cur.execute(cleaned_sql, binds or {})
            raw_rows = cur.fetchall()
            LOGGER.info("[PERF] Query (%d rows) completed in %.0f ms", len(raw_rows), (time.perf_counter() - t0) * 1000)
            if cols:
                return [
                    {col: ("" if val is None else str(val)) for col, val in zip(cols, row)}
                    for row in raw_rows
                ]
            return raw_rows


def db_exec_multi_cursors(plsql_block, binds, cursor_specs, db="clfy", arraysize=500):
    """
    Execute multiple SELECT queries in ONE network round-trip using an anonymous PL/SQL
    block with SYS_REFCURSOR OUT bind variables.
    """
    t0 = time.perf_counter()
    pool = _get_pool(db)
    results = {name: [] for name in cursor_specs}

    with pool.acquire() as conn:
        conn.call_timeout = DB_CALL_TIMEOUT * 1000
        with conn.cursor() as cur:
            exec_binds = dict(binds)
            ref_vars = {}
            for name in cursor_specs:
                var = cur.var(oracledb.CURSOR)
                ref_vars[name] = var
                exec_binds[name] = var

            cur.execute(plsql_block, exec_binds)

            for name, cols in cursor_specs.items():
                ref_cur = ref_vars[name].getvalue()
                if ref_cur is not None:
                    ref_cur.arraysize = arraysize
                    ref_cur.prefetchrows = arraysize
                    raw_rows = ref_cur.fetchall()
                    ref_cur.close()
                    results[name] = [
                        {col: ("" if val is None else str(val)) for col, val in zip(cols, row)}
                        for row in raw_rows
                    ]

    LOGGER.info(
        "[PERF] Batched %d cursors in 1 round-trip in %.0f ms",
        len(cursor_specs),
        (time.perf_counter() - t0) * 1000,
    )
    return results


def _cache_get(key):
    hit = _META_CACHE.get(key)
    if hit and time.time() - hit[0] < META_CACHE_TTL:
        return hit[1]
    return None


def parse_multipart(content_type, body_bytes):
    """Parse multipart/form-data using Python's built-in email parser."""
    fields = {}
    files = {}
    raw_headers = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("utf-8")
    msg = BytesParser(policy=default).parsebytes(raw_headers + body_bytes)

    if not msg.is_multipart():
        return fields, files

    for part in msg.iter_parts():
        name = part.get_param("name", header="content-disposition")
        filename = part.get_param("filename", header="content-disposition")
        payload = part.get_payload(decode=True) or b""
        if filename is not None:
            files[name] = {"filename": filename, "data": payload}
        elif name is not None:
            fields[name] = payload.decode("utf-8", errors="replace")

    return fields, files


def fetch_db_records(schema, table, limit=500):
    """Query AMOUNT_COMPARISON_RESULTS via pooled oracledb connection."""
    schema = (schema or DEFAULT_SCHEMA).upper()
    table  = (table or DEFAULT_TABLE).upper()

    if not re.match(r"^[A-Z][A-Z0-9_]{0,127}$", schema):
        raise ValueError(f"Invalid schema name: {schema}")
    if not re.match(r"^[A-Z][A-Z0-9_]{0,127}$", table):
        raise ValueError(f"Invalid table name: {table}")

    sql = f"""
    SELECT * FROM (
        SELECT
            TO_CHAR(EXECUTION_TIME, 'YYYY-MM-DD HH24:MI:SS'),
            NVL(TO_CHAR(EXECUTION_EPOCH), ''),
            NVL(ACCOUNT_NO, ''),
            NVL(TO_CHAR(ACCOUNT_OBJ_ID0), ''),
            NVL(AAC_SOURCE, ''),
            NVL(GL_SEGMENT, ''),
            NVL(TO_CHAR(CYCLE_END_T), ''),
            NVL(TO_CHAR(QUOTE_AMOUNT, 'FM999999990.00'), ''),
            NVL(TO_CHAR(ESTIMATE_AMOUNT, 'FM999999990.00'), ''),
            NVL(TO_CHAR(CYCLE_FORWARD, 'FM999999990.00'), ''),
            NVL(TO_CHAR(BILL_NOW, 'FM999999990.00'), ''),
            NVL(TO_CHAR(QUOTE_VS_ESTIMATE_DIFF, 'FM999999990.00'), ''),
            NVL(TO_CHAR(QUOTE_VS_ESTIMATE_FLAG), '0'),
            NVL(TO_CHAR(QUOTE_VS_CYCLE_DIFF, 'FM999999990.00'), ''),
            NVL(TO_CHAR(QUOTE_VS_CYCLE_FLAG), '0'),
            NVL(TO_CHAR(CYCLE_VS_BILL_NOW_DIFF, 'FM999999990.00'), ''),
            NVL(TO_CHAR(CYCLE_VS_BILL_NOW_FLAG), '0'),
            NVL(LOG_DIRECTORY, '')
        FROM {schema}.{table}
        ORDER BY EXECUTION_TIME DESC, ACCOUNT_NO ASC
    ) WHERE ROWNUM <= :lim
    """
    return db_query_rows(sql, binds={"lim": int(limit)}, cols=DB_COLUMNS, db="pin")


META_TABLES = [
    "ACCOUNT_T", "TF_PAYMENT_REQUEST_T", "TF_PAYMENT_REQUEST_ITEM_T", "ITEM_T",
    "EVENT_BAL_IMPACTS_T", "EVENT_T", "PRODUCT_T", "DISCOUNT_T",
    "PURCHASED_PRODUCT_T", "PURCHASED_PRODUCT_CYCLE_FEES_T", "DEAL_T",
    "PURCHASED_DISCOUNT_T", "TF_ENROLLMENT_PROFILE_T", "ENROLLMENT_T", "TF_NSA_BATCH_JOB_T", "PROFILE_T",
    "TF_PROMO_PROFILE_T", "TF_PROFILE_CHANGE_PLAN_T", "TF_LIFELINE_PROFILE_T", "TF_CASH_BALANCE_T",
    "TF_CASH_BAL_MTA_LOG_T",
]

CAND_COLS = ["schema", "account_no", "aac_source", "account_poid", "gl_segment", "created_epoch"]

PAYMENT_SECTIONS = {"all", "core", "core_payments", "payments", "payment_ebi"}
EBI_SECTIONS     = {"all", "payment_ebi"}
PROFILE_SECTIONS = {"all", "core", "profiles"}
CASH_SECTIONS    = {"all", "core", "cash"}
NSA_SECTIONS     = {"all", "core", "nsa"}


def _load_metadata():
    """One cached ALL_TAB_COLUMNS call covering every BRM schema and every table the dashboard uses."""
    cached = _cache_get("__meta__")
    if cached is not None:
        return cached
    tables = sorted(set(META_TABLES) | set(BRAND_TABLE_MAP.values()))
    owners = ",".join(f"'{s}'" for s in BRM_SCHEMAS)
    tbl_list = ",".join(f"'{t}'" for t in tables)
    rows = db_query_rows(
        f"""
        SELECT OWNER, TABLE_NAME, COLUMN_NAME
        FROM ALL_TAB_COLUMNS
        WHERE OWNER IN ({owners}) AND TABLE_NAME IN ({tbl_list})
        """,
        arraysize=2000,
    )
    meta = {}
    for owner, tbl, col in rows:
        meta.setdefault(owner.strip().upper(), {}).setdefault(tbl.strip().upper(), set()).add(col.strip().upper())
    _META_CACHE["__meta__"] = (time.time(), meta)
    return meta


def get_available_brm_schemas():
    """Return ordered list of candidate schemas (BRMT, BRM, BRMTF, BRMVI) that have ACCOUNT_T."""
    meta = _load_metadata()
    return [s for s in BRM_SCHEMAS if "ACCOUNT_T" in meta.get(s, {})] or BRM_SCHEMAS


def get_schema_metadata(schema):
    """Existing tables/columns for the schema so queries never hit ORA-00942 or ORA-00904."""
    return _load_metadata().get(schema.upper(), {})


ACCT_CACHE_TTL = 1800
_ACCT_CACHE = {}


def remember_accounts(rows):
    if len(_ACCT_CACHE) > 5000:
        _ACCT_CACHE.clear()
    now = time.time()
    for r in rows:
        r["created_dt"] = fmt_epoch_dt(r.get("created_epoch"))
        _ACCT_CACHE[(r["schema"], r["account_poid"])] = (now, r)


def get_account_header(schema, acct_poid):
    hit = _ACCT_CACHE.get((schema, str(acct_poid)))
    if hit and time.time() - hit[0] < ACCT_CACHE_TTL:
        return hit[1]
    rows = db_query_rows(
        f"""
        SELECT
            :sch,
            NVL(a.account_no, ''),
            NVL(a.aac_source, ''),
            NVL(TO_CHAR(a.poid_id0), ''),
            NVL(a.gl_segment, ''),
            NVL(TO_CHAR(a.created_t), '0')
        FROM {schema}.account_t a
        WHERE a.poid_id0 = :acct_poid
        """,
        binds={"sch": schema, "acct_poid": int(acct_poid)},
        cols=CAND_COLS,
    )
    if not rows:
        raise LookupError(f"Account POID {acct_poid} not found in {schema}.ACCOUNT_T.")
    remember_accounts(rows)
    return rows[0]


def resolve_brand_service_join(schema, gl_segment, schema_meta):
    """Build service extension join and column expressions using only the account's own brand table in the matched schema."""
    raw_brand = re.sub(r"[^A-Za-z0-9]", "", (gl_segment or "")).upper()
    if not raw_brand:
        raw_brand = SCHEMA_DEFAULT_BRAND.get(schema.upper(), "")

    table_name = BRAND_TABLE_MAP.get(raw_brand)
    if not table_name and raw_brand:
        table_name = f"TF_SERVICE_{raw_brand}_INFO_T"

    found_cols = schema_meta.get(table_name, set()) if table_name else set()
    brand_label = "TRACFONE" if raw_brand == "TF" else ("VISIBLE" if raw_brand == "VI" else (raw_brand or "BASE"))

    if not found_cols:
        return brand_label, "", "''", "''", "''", "''", "''"

    join_clause = f"LEFT JOIN {schema}.{table_name} ext ON s.poid_id0 = ext.obj_id0"
    line_expr   = "NVL(ext.line_number, '')" if "LINE_NUMBER" in found_cols else "''"
    promo_expr  = "NVL(ext.promo_group, '')" if "PROMO_GROUP" in found_cols else "''"
    src_expr    = "NVL(ext.source_login, '')" if "SOURCE_LOGIN" in found_cols else "''"
    sed_expr    = "NVL(TO_CHAR(ext.service_end_t), '')" if "SERVICE_END_T" in found_cols else "''"
    pause_expr  = "NVL(TO_CHAR(ext.pause_renewal_flag), '')" if "PAUSE_RENEWAL_FLAG" in found_cols else "''"
    return brand_label, join_clause, line_expr, promo_expr, src_expr, sed_expr, pause_expr


def resolve_mins_for_esn(clean_esn):
    """Resolve x_min (service login) from Clarify table_site_part by ESN (x_service_id)."""
    try:
        rows = db_query_rows(
            """
            SELECT DISTINCT sp.x_min
            FROM table_site_part sp
            WHERE sp.x_service_id = :esn
              AND sp.x_min IS NOT NULL
            """,
            binds={"esn": clean_esn},
        )
    except Exception:
        return []
    mins = [
        re.sub(r"[^0-9A-Za-z_.-]", "", str(r[0]).strip())
        for r in rows
        if r and r[0] and str(r[0]).strip()
    ]
    return list(dict.fromkeys(mins))


def build_account_where(schema, clean_val, lookup_type, binds, resolved_mins=None):
    if lookup_type == "aac_source":
        binds["val"] = clean_val
        return "a.aac_source = :val"
    if lookup_type == "account_poid":
        if not clean_val.isdigit():
            raise ValueError("Account POID must be numeric.")
        binds["val_num"] = int(clean_val)
        return "a.poid_id0 = :val_num"
    if lookup_type == "serv_poid":
        if not clean_val.isdigit():
            raise ValueError("Service POID must be numeric.")
        binds["val_num"] = int(clean_val)
        return f"a.poid_id0 IN (SELECT account_obj_id0 FROM {schema}.service_t WHERE poid_id0 = :val_num)"
    if lookup_type == "login":
        binds["val"] = clean_val
        return f"a.poid_id0 IN (SELECT account_obj_id0 FROM {schema}.service_t WHERE login = :val)"
    if lookup_type == "esn":
        if resolved_mins:
            placeholders = []
            for idx, m in enumerate(resolved_mins):
                key = f"min_{idx}"
                binds[key] = m
                placeholders.append(f":{key}")
            return f"a.poid_id0 IN (SELECT account_obj_id0 FROM {schema}.service_t WHERE login IN ({','.join(placeholders)}))"
        binds["val"] = clean_val
        return f"a.poid_id0 IN (SELECT account_obj_id0 FROM {schema}.service_t WHERE login = :val)"
    binds["val"] = clean_val
    return "a.account_no = :val"


def find_matching_accounts(clean_val, lookup_type, target_schema=""):
    """Scan BRMT, BRM, BRMTF, BRMVI for all matching accounts (supports ESN lookup via Clarify)."""
    resolved_mins = None
    if lookup_type == "esn":
        resolved_mins = resolve_mins_for_esn(clean_val)

    candidate_schemas = [target_schema.upper()] if target_schema else get_available_brm_schemas()
    union_parts = []
    binds = {}
    for sch in candidate_schemas:
        if sch not in BRM_SCHEMAS:
            continue
        where_acct = build_account_where(sch, clean_val, lookup_type, binds, resolved_mins)
        union_parts.append(f"""
        SELECT
            '{sch}',
            NVL(a.account_no, ''),
            NVL(a.aac_source, ''),
            NVL(TO_CHAR(a.poid_id0), ''),
            NVL(a.gl_segment, ''),
            NVL(TO_CHAR(a.created_t), '0')
        FROM {sch}.account_t a
        WHERE {where_acct}
        """)

    if not union_parts:
        return [], candidate_schemas

    cand_sql = "\nUNION ALL\n".join(union_parts)
    candidates = db_query_rows(cand_sql, binds=binds, cols=CAND_COLS)
    candidates.sort(key=lambda r: int(r["created_epoch"] or 0), reverse=True)
    remember_accounts(candidates)
    return candidates, candidate_schemas


def build_clfy_sql(matched_schema, brand_tbl, brand_cols):
    """
    Clarify SED (CLFY_SED) vs BRM SED (BRM_SED), plus ESN and ICCID,
    for every service on the account that has a login.
    """
    has_sed = bool(brand_tbl) and "SERVICE_END_T" in brand_cols
    sed_join = f"LEFT JOIN {matched_schema}.{brand_tbl} tw ON s.poid_id0 = tw.obj_id0" if has_sed else ""
    sed_col = "tw.service_end_t" if has_sed else "CAST(NULL AS NUMBER)"
    brm_sed_expr = "NVL(TO_CHAR(l.service_end_t), '')" if has_sed else "''"
    return f"""
    WITH lines AS (
        SELECT s.poid_id0, s.login, {sed_col} service_end_t
        FROM {matched_schema}.service_t s
        {sed_join}
        WHERE s.account_obj_id0 = :acct_poid AND s.login IS NOT NULL
    ),
    sp AS (
        SELECT x_min, part_status, x_expire_dt, x_service_id, x_iccid,
               ROW_NUMBER() OVER (PARTITION BY x_min ORDER BY objid DESC) rn
        FROM table_site_part
        WHERE x_min IN (SELECT DISTINCT login FROM lines)
    ),
    qc AS (
        SELECT pi_min.part_serial_no x_min, SUM(ext.brm_service_days) qcards_days
        FROM table_part_inst pi_min, table_part_inst pi_pin, sa.x_part_inst_ext ext
        WHERE pi_min.part_serial_no IN (SELECT DISTINCT login FROM lines)
          AND pi_pin.objid = ext.part_inst_objid
          AND pi_pin.x_part_inst_status = '400'
          AND pi_min.x_domain = 'LINES'
          AND pi_pin.part_to_esn2part_inst = pi_min.part_to_esn2part_inst
          AND pi_pin.x_domain = 'REDEMPTION CARDS'
        GROUP BY pi_min.part_serial_no
    )
    SELECT
        NVL(l.login, ''),
        NVL(TO_CHAR(l.poid_id0), ''),
        NVL(TO_CHAR(TRUNC(sp.x_expire_dt + NVL(qc.qcards_days, 0)), 'YYYY-MM-DD'), ''),
        {brm_sed_expr},
        NVL(sp.part_status, ''),
        NVL(sp.x_service_id, ''),
        NVL(sp.x_iccid, ''),
        NVL(TO_CHAR(qc.qcards_days), '0')
    FROM lines l
    JOIN sp ON sp.x_min = l.login AND sp.rn = 1
    LEFT JOIN qc ON qc.x_min = l.login
    """


def fetch_account_summary(
    lookup_val,
    lookup_type="account_no",
    from_date="",
    to_date="",
    target_schema="",
    target_poid="",
    section="all",
    target_pay_poid="",
):
    """
    Search across BRMT, BRM, BRMTF, BRMVI and execute all active section queries
    in a SINGLE database round-trip via PL/SQL SYS_REFCURSOR batching.
    """
    t_total = time.perf_counter()
    section = section if section in {"all", "core", "core_payments", "payments", "payment_ebi", "profiles", "cash", "nsa"} else "all"
    include_core = section in {"all", "core", "core_payments", "profiles"}
    clean_val = re.sub(r"[^0-9A-Za-z_.-]", "", (lookup_val or "").strip())
    if not clean_val:
        raise ValueError("Please enter a valid Account Number, POID, AAC Source, Login, or ESN.")

    clean_schema = re.sub(r"[^A-Za-z0-9_]", "", (target_schema or "").strip()).upper()
    clean_poid   = re.sub(r"[^0-9]", "", (target_poid or "").strip())

    if clean_schema and clean_poid:
        if clean_schema not in BRM_SCHEMAS:
            raise ValueError(f"Unsupported schema: {clean_schema}")
        matched_schema = clean_schema
        acct_poid = int(clean_poid)
    else:
        candidates, searched_schemas = find_matching_accounts(clean_val, lookup_type, clean_schema)
        if not candidates:
            searched_str = ", ".join(searched_schemas)
            raise LookupError(f"No account record found across schemas ({searched_str}) for {lookup_type}='{clean_val}'.")

        if len(candidates) > 1:
            return {
                "multiple": True,
                "candidates": candidates,
                "searched_schemas": searched_schemas,
            }

        matched_schema = candidates[0]["schema"]
        acct_poid = int(candidates[0]["account_poid"])

    acct_header = get_account_header(matched_schema, acct_poid)
    acct_no     = acct_header["account_no"]
    gl_segment  = acct_header["gl_segment"]

    raw_brand = re.sub(r"[^A-Za-z0-9]", "", (gl_segment or "")).upper()
    if not raw_brand:
        raw_brand = SCHEMA_DEFAULT_BRAND.get(matched_schema, "")
    brand_tbl = BRAND_TABLE_MAP.get(raw_brand) or (f"TF_SERVICE_{raw_brand}_INFO_T" if raw_brand else "")

    schema_meta = get_schema_metadata(matched_schema)
    brand_label, ext_join, line_expr, promo_expr, src_expr, sed_expr, pause_expr = resolve_brand_service_join(
        matched_schema, gl_segment, schema_meta
    )

    # Use raw integer epoch bounds on p.created_t so Oracle uses indexes instead of calling PL/SQL per row
    date_clause = ""
    binds = {"acct_poid": acct_poid}
    if from_date and re.match(r"^\d{4}-\d{2}-\d{2}$", from_date):
        date_clause += " AND p.created_t >= :from_epoch"
        binds["from_epoch"] = date_str_to_epoch(from_date, end_of_day=False)
    if to_date and re.match(r"^\d{4}-\d{2}-\d{2}$", to_date):
        date_clause += " AND p.created_t <= :to_epoch"
        binds["to_epoch"] = date_str_to_epoch(to_date, end_of_day=True)

    pay_cols              = schema_meta.get("TF_PAYMENT_REQUEST_T", set())
    item_cols             = schema_meta.get("TF_PAYMENT_REQUEST_ITEM_T", set())
    brm_item_cols         = schema_meta.get("ITEM_T", set())
    ebi_cols              = schema_meta.get("EVENT_BAL_IMPACTS_T", set())
    evt_cols              = schema_meta.get("EVENT_T", set())
    prod_cols             = schema_meta.get("PRODUCT_T", set())
    disc_cols             = schema_meta.get("DISCOUNT_T", set())
    pp_cols               = schema_meta.get("PURCHASED_PRODUCT_T", set())
    pcf_exists            = "PURCHASED_PRODUCT_CYCLE_FEES_T" in schema_meta
    deal_exists           = "DEAL_T" in schema_meta
    purchased_disc_exists = "PURCHASED_DISCOUNT_T" in schema_meta
    product_exists        = "PRODUCT_T" in schema_meta
    discount_exists       = "DISCOUNT_T" in schema_meta

    plsql_stmts = []
    cursor_specs = {}

    def add_cursor(name, sql, cols, soft=False):
        cursor_specs[name] = cols
        if soft:
            plsql_stmts.append(f"""
            BEGIN
                OPEN :{name} FOR {sql.strip()};
            EXCEPTION WHEN OTHERS THEN
                OPEN :{name} FOR SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL FROM DUAL WHERE 1 = 0;
            END;
            """)
        else:
            plsql_stmts.append(f"OPEN :{name} FOR {sql.strip()};")

    # 1. Payments & Payment Line Items
    if pay_cols and section in PAYMENT_SECTIONS and section != "payment_ebi":
        def p_str(col):
            return f"NVL(TO_CHAR(p.{col}), '')" if col in pay_cols else "''"

        def p_amt(col):
            return f"NVL(TO_CHAR(p.{col}, 'FM999999990.00'), '0.00')" if col in pay_cols else "'0.00'"

        pay_sql = f"""
        SELECT * FROM (
            SELECT
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(TO_CHAR(p.created_t), '0'),
                {p_str('TRANS_ID')},
                {p_str('ORDER_TYPE')},
                {p_str('CASH_TYPE')},
                {p_str('CHANNEL_ID')},
                {p_amt('CS_AMOUNT')},
                {p_amt('DUE')},
                {p_amt('ADJUSTED')},
                {p_amt('AUTH_AMOUNT')},
                {p_amt('CS_TAX_AMOUNT')},
                {p_amt('TAX_MANDATORY')},
                {p_amt('TAX_OTHER')},
                {p_str('STATUS')},
                {p_str('REASON_CODE')},
                {p_str('ERROR_DESCR')},
                {p_str('REFUND_REASON')},
                {p_str('MERCHANTREFNUM')},
                {p_str('ZIP')},
                {p_str('GEOCODE')},
                {p_str('ICS_APPLICATIONS')}
            FROM {matched_schema}.tf_payment_request_t p
            WHERE p.account_obj_id0 = :acct_poid {date_clause}
            ORDER BY p.created_t DESC
        ) WHERE ROWNUM <= 10
        """
        add_cursor("pay", pay_sql, [
            "pay_poid", "created_epoch", "trans_id", "order_type", "cash_type", "channel_id", "cs_amount",
            "due", "adjusted", "auth_amount", "cs_tax_amount", "tax_mandatory", "tax_other",
            "status", "reason_code", "error_descr", "refund_reason", "merchantrefnum",
            "zip", "geocode", "ics_applications",
        ])

        if item_cols:
            def i_str(col):
                return f"NVL(TO_CHAR(i.{col}), '')" if col in item_cols else "''"

            def i_amt(col):
                return f"NVL(TO_CHAR(i.{col}, 'FM999999990.00'), '0.00')" if col in item_cols else "'0.00'"

            has_svc_obj     = "SERVICE_OBJ_ID0" in item_cols
            has_item_obj    = "ITEM_OBJ_ID0" in item_cols
            svc_join_clause = f"LEFT JOIN {matched_schema}.service_t s ON i.service_obj_id0 = s.poid_id0" if has_svc_obj else ""
            svc_poid_expr   = "NVL(TO_CHAR(i.service_obj_id0), '')" if has_svc_obj else "''"
            svc_login_expr  = f"NVL(s.login, {i_str('LOGIN')})" if has_svc_obj else i_str("LOGIN")
            svc_stat_expr   = "NVL(TO_CHAR(s.status), '')" if has_svc_obj else "''"
            item_obj_expr   = "NVL(TO_CHAR(i.item_obj_id0), '')" if has_item_obj else "''"

            pay_item_sql = f"""
            SELECT
                NVL(TO_CHAR(p.poid_id0), ''),
                {p_str('TRANS_ID')},
                {item_obj_expr},
                {svc_poid_expr},
                {svc_login_expr},
                {svc_stat_expr},
                {i_amt('BASE_AMOUNT')},
                {i_amt('LL_DISC_AMT')},
                {i_amt('OTH_DISC_AMT')},
                {i_amt('TOT_MANDATORY_TAX')},
                {i_amt('TAX_OTHER')},
                {i_amt('TOTAL_TAXES')},
                {i_amt('TOTAL_AMOUNT')}
            FROM {matched_schema}.tf_payment_request_t p
            JOIN {matched_schema}.tf_payment_request_item_t i ON p.poid_id0 = i.obj_id0
            {svc_join_clause}
            WHERE p.poid_id0 IN (
                SELECT poid_id0 FROM (
                    SELECT p.poid_id0
                    FROM {matched_schema}.tf_payment_request_t p
                    WHERE p.account_obj_id0 = :acct_poid {date_clause}
                    ORDER BY p.created_t DESC
                ) WHERE ROWNUM <= 10
            )
            ORDER BY p.created_t DESC, i.rec_id ASC
            """
            add_cursor("pay_item", pay_item_sql, [
                "pay_poid", "trans_id", "item_obj_id0", "serv_poid", "login", "serv_status",
                "base_amount", "ll_disc_amt", "oth_disc_amt",
                "tot_mandatory_tax", "tax_other", "total_taxes", "total_amount",
            ])

    # 2. Event Balance Impacts (Fixed join & bill/item resolution)
    if pay_cols and brm_item_cols and ebi_cols and section in EBI_SECTIONS:
        bill_fk_col = (
            "BILL_OBJ_ID0" if "BILL_OBJ_ID0" in brm_item_cols
            else ("AR_BILL_OBJ_ID0" if "AR_BILL_OBJ_ID0" in brm_item_cols else "")
        )
        rate_expr  = "NVL(ebi.rate_tag, '')" if "RATE_TAG" in ebi_cols else "''"
        disc_expr  = "NVL(ebi.discount_info, '')" if "DISCOUNT_INFO" in ebi_cols else "''"
        pct_expr   = "NVL(TO_CHAR(ebi.percent), '')" if "PERCENT" in ebi_cols else "''"
        res_filter = "AND ebi.resource_id = 840" if "RESOURCE_ID" in ebi_cols else ""
        has_evt    = bool(evt_cols)
        usage_expr = "NVL(e.usage_type, '')" if (has_evt and "USAGE_TYPE" in evt_cols) else "''"

        item_type_expr = "NVL(it.poid_type, '')" if "POID_TYPE" in brm_item_cols else "''"
        item_name_expr = "NVL(it.name, '')" if "NAME" in brm_item_cols else "''"
        has_it_svc     = "SERVICE_OBJ_ID0" in brm_item_cols
        it_svc_join    = f"LEFT JOIN {matched_schema}.service_t s_it ON it.service_obj_id0 = s_it.poid_id0" if has_it_svc else ""
        it_login_expr  = (
            f"COALESCE(s_it.login, {item_name_expr}, {item_type_expr})"
            if has_it_svc else f"COALESCE({item_name_expr}, {item_type_expr})"
        )

        clean_pay = re.sub(r"[^0-9]", "", (target_pay_poid or "").strip())
        if clean_pay:
            binds["pay_poid"] = int(clean_pay)
            it_acct_filter = "AND it.account_obj_id0 = :acct_poid" if "ACCOUNT_OBJ_ID0" in brm_item_cols else ""

            bill_union_parts = []
            if "BILL_OBJ_ID0" in pay_cols and bill_fk_col:
                bill_union_parts.append(f"""
                    SELECT p.poid_id0 pay_poid, p.bill_obj_id0, p.created_t,
                           it.poid_id0 item_obj_id0, {item_type_expr} item_type, {it_login_expr} login
                    FROM {matched_schema}.tf_payment_request_t p
                    JOIN {matched_schema}.item_t it ON it.{bill_fk_col} = p.bill_obj_id0 {it_acct_filter}
                    {it_svc_join}
                    WHERE p.poid_id0 = :pay_poid AND p.account_obj_id0 = :acct_poid AND p.bill_obj_id0 > 0
                """)
            if item_cols and "ITEM_OBJ_ID0" in item_cols:
                bill_union_parts.append(f"""
                    SELECT p.poid_id0 pay_poid, NVL(it.{bill_fk_col or 'poid_id0'}, 0) bill_obj_id0, p.created_t,
                           it.poid_id0 item_obj_id0, {item_type_expr} item_type, {it_login_expr} login
                    FROM {matched_schema}.tf_payment_request_t p
                    JOIN {matched_schema}.tf_payment_request_item_t pri ON pri.obj_id0 = p.poid_id0
                    JOIN {matched_schema}.item_t it ON it.poid_id0 = pri.item_obj_id0 {it_acct_filter}
                    {it_svc_join}
                    WHERE p.poid_id0 = :pay_poid AND p.account_obj_id0 = :acct_poid AND pri.item_obj_id0 > 0
                """)

            if bill_union_parts:
                if "ITEM_OBJ_ID0" in ebi_cols:
                    evt_join = f"LEFT JOIN {matched_schema}.event_t e ON e.poid_id0 = ebi.obj_id0" if has_evt else ""
                    evt_ebi_join = f"""
                    JOIN {matched_schema}.event_bal_impacts_t ebi ON ebi.item_obj_id0 = bi.item_obj_id0
                    {evt_join}
                    """
                elif has_evt and "ITEM_OBJ_ID0" in evt_cols:
                    acct_evt_filter = "AND e.account_obj_id0 = :acct_poid" if "ACCOUNT_OBJ_ID0" in evt_cols else ""
                    evt_ebi_join = f"""
                    JOIN {matched_schema}.event_t e ON e.item_obj_id0 = bi.item_obj_id0 {acct_evt_filter}
                    JOIN {matched_schema}.event_bal_impacts_t ebi ON ebi.obj_id0 = e.poid_id0
                    """
                else:
                    evt_ebi_join = ""

                if evt_ebi_join:
                    union_sql = "\nUNION\n".join(bill_union_parts)
                    pay_ebi_sql = f"""
                    WITH bill_items AS (
                        {union_sql}
                    )
                    SELECT
                        NVL(TO_CHAR(bi.pay_poid), ''),
                        NVL(TO_CHAR(bi.bill_obj_id0), ''),
                        NVL(TO_CHAR(bi.item_obj_id0), ''),
                        NVL(bi.item_type, ''),
                        NVL(bi.login, ''),
                        NVL(TO_CHAR(ebi.amount, 'FM999999990.00'), '0.00'),
                        DECODE(ebi.impact_type, 1, 'CHARGE', 4, 'TAX', 128, 'DISCOUNT', TO_CHAR(ebi.impact_type)),
                        {usage_expr},
                        {rate_expr},
                        {disc_expr},
                        {pct_expr}
                    FROM bill_items bi
                    {evt_ebi_join}
                    WHERE 1 = 1 {res_filter}
                    ORDER BY bi.created_t DESC, bi.item_obj_id0 ASC, ebi.obj_id0 ASC, ebi.rec_id ASC
                    """
                    add_cursor("pay_ebi", pay_ebi_sql, [
                        "pay_poid", "bill_obj_id0", "item_obj_id0", "item_type", "login",
                        "amount", "impact", "usage_type", "deal", "discount", "percent",
                    ])

    # 3. Enrollment Profiles & Service Enrollments
    ep_cols = schema_meta.get("TF_ENROLLMENT_PROFILE_T", set())
    if ep_cols and section in PROFILE_SECTIONS:
        cnt_expr = "NVL(TO_CHAR(ep.count), '')" if "COUNT" in ep_cols else "''"
        rem_expr = "NVL(TO_CHAR(ep.remaining_count), '')" if "REMAINING_COUNT" in ep_cols else "''"
        add_cursor(
            "enroll_prof",
            f"""
            SELECT
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(p.name, ''),
                NVL(p.poid_type, ''),
                {cnt_expr},
                {rem_expr},
                NVL(TO_CHAR(p.created_t), '0')
            FROM {matched_schema}.profile_t p
            JOIN {matched_schema}.tf_enrollment_profile_t ep ON p.poid_id0 = ep.obj_id0
            WHERE p.account_obj_id0 = :acct_poid
            ORDER BY p.created_t DESC
            """,
            ["profile_poid", "profile_name", "poid_type", "count", "remaining_count", "p_created_epoch"],
        )

    enr_cols = schema_meta.get("ENROLLMENT_T", set())
    if enr_cols and section in PROFILE_SECTIONS:
        e_stat_expr   = "NVL(TO_CHAR(e.status), '')" if "STATUS" in enr_cols else "''"
        e_vendor_expr = "NVL(e.aac_vendor, '')" if "AAC_VENDOR" in enr_cols else "''"
        e_reason_expr = "NVL(e.reason_code, '')" if "REASON_CODE" in enr_cols else "''"
        add_cursor(
            "enroll_svc",
            f"""
            SELECT
                NVL(TO_CHAR(e.poid_id0), ''),
                NVL(TO_CHAR(s.poid_id0), ''),
                NVL(s.login, ''),
                NVL(TO_CHAR(s.status), ''),
                {e_stat_expr},
                {e_vendor_expr},
                {e_reason_expr},
                NVL(TO_CHAR(e.created_t), '0')
            FROM {matched_schema}.enrollment_t e
            LEFT JOIN {matched_schema}.service_t s ON e.service_obj_id0 = s.poid_id0
            WHERE e.account_obj_id0 = :acct_poid
            ORDER BY e.created_t DESC, s.login ASC
            """,
            ["enroll_poid", "serv_poid", "login", "serv_status", "e_status", "aac_vendor", "reason_code", "e_created_epoch"],
        )

    # 4. Service-Level Profiles (Promo / Churn, Change Plan, Lifeline)
    promo_prof_cols = schema_meta.get("TF_PROMO_PROFILE_T", set())
    if promo_prof_cols and section in PROFILE_SECTIONS:
        def pr_s(c):
            return f"NVL(TO_CHAR(pp.{c}), '')" if c in promo_prof_cols else "''"

        rule_expr = (
            "DECODE(pp.consumption_rule, 0, '0', 1, 'FIXED', 2, 'PERCENT', TO_CHAR(pp.consumption_rule))"
            if "CONSUMPTION_RULE" in promo_prof_cols else "''"
        )
        valid_expr = "NVL(TO_CHAR(pp.valid_to), '0')" if "VALID_TO" in promo_prof_cols else "'0'"
        add_cursor(
            "promo_prof",
            f"""
            SELECT
                NVL(TO_CHAR(s.poid_id0), ''),
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(p.poid_type, ''),
                NVL(p.name, ''),
                NVL(TO_CHAR(p.created_t), '0'),
                {pr_s('DISC_CODE')},
                {pr_s('DISC_NAME')},
                {pr_s('HELP_STRING')},
                {rule_expr},
                {pr_s('COUNT')},
                {pr_s('LAST_COUNT')},
                {pr_s('DISCOUNT')},
                {pr_s('PERCENT')},
                {valid_expr}
            FROM {matched_schema}.service_t s
            JOIN {matched_schema}.profile_t p ON s.poid_id0 = p.service_obj_id0
            JOIN {matched_schema}.tf_promo_profile_t pp ON p.poid_id0 = pp.obj_id0
            WHERE s.account_obj_id0 = :acct_poid
            ORDER BY p.created_t DESC
            """,
            [
                "serv_poid", "profile_poid", "poid_type", "name", "created_epoch",
                "disc_code", "disc_name", "help_string", "consumption_rule",
                "count", "last_count", "discount", "percent", "valid_to_epoch",
            ],
        )

    cp_prof_cols = schema_meta.get("TF_PROFILE_CHANGE_PLAN_T", set())
    if cp_prof_cols and section in PROFILE_SECTIONS:
        def cp_s(c):
            return f"NVL(TO_CHAR(pp.{c}), '')" if c in cp_prof_cols else "''"

        st_expr = "NVL(TO_CHAR(pp.start_t), '0')" if "START_T" in cp_prof_cols else "'0'"
        en_expr = "NVL(TO_CHAR(pp.end_t), '0')" if "END_T" in cp_prof_cols else "'0'"
        add_cursor(
            "cp_prof",
            f"""
            SELECT
                NVL(TO_CHAR(s.poid_id0), ''),
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(p.poid_type, ''),
                NVL(p.name, ''),
                NVL(TO_CHAR(p.created_t), '0'),
                {st_expr},
                {en_expr},
                {cp_s('STATUS')},
                {cp_s('CURRENT_PLAN')},
                {cp_s('NEW_PLAN')}
            FROM {matched_schema}.service_t s
            JOIN {matched_schema}.profile_t p ON s.poid_id0 = p.service_obj_id0
            JOIN {matched_schema}.tf_profile_change_plan_t pp ON p.poid_id0 = pp.obj_id0
            WHERE s.account_obj_id0 = :acct_poid
            ORDER BY p.created_t DESC
            """,
            ["serv_poid", "profile_poid", "poid_type", "name", "created_epoch", "start_epoch", "end_epoch", "status", "current_plan", "new_plan"],
        )

    ll_prof_cols = schema_meta.get("TF_LIFELINE_PROFILE_T", set())
    if ll_prof_cols and section in PROFILE_SECTIONS:
        extra_ll_cols = [c for c in sorted(ll_prof_cols) if c not in ("OBJ_ID0", "REC_ID")]
        if extra_ll_cols:
            kv_pairs = [f"'{col}: ' || NVL(TO_CHAR(pp.{col}), '—')" for col in extra_ll_cols[:14]]
            ll_detail_expr = " || ' • ' || ".join(kv_pairs)
        else:
            ll_detail_expr = "''"

        add_cursor(
            "ll_prof",
            f"""
            SELECT
                NVL(TO_CHAR(s.poid_id0), ''),
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(p.poid_type, ''),
                NVL(p.name, ''),
                NVL(TO_CHAR(p.created_t), '0'),
                {ll_detail_expr}
            FROM {matched_schema}.service_t s
            JOIN {matched_schema}.profile_t p ON s.poid_id0 = p.service_obj_id0
            JOIN {matched_schema}.tf_lifeline_profile_t pp ON p.poid_id0 = pp.obj_id0
            WHERE s.account_obj_id0 = :acct_poid
            ORDER BY p.created_t DESC
            """,
            ["serv_poid", "profile_poid", "poid_type", "name", "created_epoch", "details"],
        )

    # 5. Cash Balance Wallet & MTA Logs
    cb_cols = schema_meta.get("TF_CASH_BALANCE_T", set())
    if cb_cols and "CURRENT_BAL" in cb_cols and section in CASH_SECTIONS:
        if "ACCOUNT_OBJ_ID0" in cb_cols:
            cb_where = "account_obj_id0 = :acct_poid"
        elif "ACCOUNT_NO" in cb_cols:
            cb_where = "account_no = :acct_no"
            binds["acct_no"] = acct_no
        else:
            cb_where = "1=0"

        add_cursor(
            "cash_bal",
            f"SELECT NVL(TO_CHAR(current_bal, 'FM999999990.00'), '0.00') FROM {matched_schema}.tf_cash_balance_t WHERE {cb_where}",
            ["current_bal"],
        )

    cb_log_cols = schema_meta.get("TF_CASH_BAL_MTA_LOG_T", set())
    if cb_log_cols and section in CASH_SECTIONS:
        def cl_s(col):
            return f"NVL(TO_CHAR({col}), '')" if col in cb_log_cols else "''"

        def cl_a(col):
            return f"NVL(TO_CHAR({col}, 'FM999999990.00'), '0.00')" if col in cb_log_cols else "'0.00'"

        if "ACCOUNT_OBJ_ID0" in cb_log_cols:
            cl_where = "account_obj_id0 = :acct_poid"
        elif "ACCOUNT_NO" in cb_log_cols:
            cl_where = "account_no = :acct_no"
            binds["acct_no"] = acct_no
        else:
            cl_where = "1=0"

        add_cursor(
            "cash_log",
            f"""
            SELECT
                NVL(TO_CHAR(created_t), '0'),
                {cl_a('QUOTE_AMOUNT')},
                {cl_a('CURRENT_BAL')},
                {cl_s('STATUS')},
                {cl_s('TRANS_ID')},
                {cl_s('ZIPCODE')},
                {cl_s('GEOCODE')},
                {cl_s('ERROR_MSG')},
                {cl_s('SUBERROR_MSG')}
            FROM {matched_schema}.tf_cash_bal_mta_log_t
            WHERE {cl_where}
            ORDER BY created_t DESC
            """,
            ["crt_epoch", "quote_amount", "current_bal", "status", "trans_id", "zipcode", "geocode", "error_msg", "suberror_msg"],
        )

    # 6. NSA Batch Jobs
    nsa_cols = schema_meta.get("TF_NSA_BATCH_JOB_T", set())
    if nsa_cols and section in NSA_SECTIONS:
        def n_str(col):
            return f"NVL(TO_CHAR({col}), '')" if col in nsa_cols else "''"

        add_cursor(
            "nsa",
            f"""
            SELECT
                NVL(TO_CHAR(created_t), '0'),
                {n_str('ACCOUNT_NO')},
                {n_str('DESCR')},
                {n_str('STATUS')},
                {n_str('SOURCE')},
                {n_str('TRACKING_ID')}
            FROM {matched_schema}.tf_nsa_batch_job_t
            WHERE account_obj_id0 = :acct_poid
            ORDER BY created_t DESC
            """,
            ["trans_epoch", "account_no", "descr", "status", "source", "tracking_id"],
        )

    # 7. Core Services, Products, Discounts
    if include_core:
        ext_join_line = f"\n        {ext_join}" if ext_join else ""
        add_cursor(
            "svc",
            f"""
            SELECT
                NVL(TO_CHAR(s.poid_id0), ''),
                NVL(s.login, ''),
                NVL(TO_CHAR(s.status), ''),
                NVL(s.poid_type, ''),
                NVL(TO_CHAR(s.created_t), '0'),
                '{brand_label}',
                {line_expr},
                {promo_expr},
                {src_expr},
                {sed_expr},
                {pause_expr},
                NVL(s2.login, ''),
                NVL(TO_CHAR(bg.poid_id0), ''),
                NVL(bg.name, ''),
                NVL(TO_CHAR(bi.poid_id0), ''),
                NVL(bi.bill_info_id, ''),
                NVL(TO_CHAR(p.poid_id0), ''),
                NVL(cc.card_type, ''),
                NVL(cc.debit_num, '')
            FROM {matched_schema}.service_t s
            LEFT JOIN {matched_schema}.service_t s2 ON s.subscription_obj_id0 = s2.poid_id0
            LEFT JOIN {matched_schema}.bal_grp_t bg ON s.bal_grp_obj_id0 = bg.poid_id0
            LEFT JOIN {matched_schema}.billinfo_t bi ON bg.billinfo_obj_id0 = bi.poid_id0
            LEFT JOIN {matched_schema}.payinfo_t p ON bi.payinfo_obj_id0 = p.poid_id0
            LEFT JOIN {matched_schema}.payinfo_cc_t cc ON p.poid_id0 = cc.obj_id0{ext_join_line}
            WHERE s.account_obj_id0 = :acct_poid
            ORDER BY CASE WHEN LOWER(s.poid_type) = '/service/subscription' THEN 0 ELSE 1 END,
                     s.status ASC, s.created_t DESC, s.poid_id0 DESC
            """,
            [
                "serv_poid", "login", "status", "poid_type", "created_epoch",
                "brand_ext", "line_number", "promo_group", "source_login", "sed_epoch", "pause_renewal_flag", "group_id",
                "bal_grp", "bal_grp_name", "billinfo", "bill_info_id", "payinfo", "card_type", "debit_num",
            ],
        )

        if "PURCHASED_PRODUCT_T" in schema_meta:
            prod_descr_expr   = "NVL(p.descr, '')" if "DESCR" in prod_cols else "''"
            pp_descr_expr     = "NVL(pp.descr, '')" if "DESCR" in pp_cols else "''"
            pcf_join          = f"LEFT JOIN {matched_schema}.purchased_product_cycle_fees_t pcf ON pp.poid_id0 = pcf.obj_id0" if pcf_exists else ""
            deal_join         = f"LEFT JOIN {matched_schema}.deal_t d ON pp.deal_obj_id0 = d.poid_id0" if deal_exists else ""
            deal_name_expr    = "NVL(d.name, '')" if deal_exists else "''"
            product_name_expr = "NVL(p.name, '')" if product_exists else "''"
            charged_from_expr = "NVL(TO_CHAR(pcf.charged_from_t), '0')" if pcf_exists else "'0'"
            charged_to_expr   = "NVL(TO_CHAR(pcf.charged_to_t), '0')" if pcf_exists else "'0'"
            product_join      = f"LEFT JOIN {matched_schema}.product_t p ON pp.product_obj_id0 = p.poid_id0" if product_exists else ""

            add_cursor(
                "prod",
                f"""
                SELECT
                    NVL(TO_CHAR(s.poid_id0), ''),
                    NVL(TO_CHAR(pp.poid_id0), ''),
                    {product_name_expr},
                    {prod_descr_expr},
                    {pp_descr_expr},
                    {deal_name_expr},
                    NVL(TO_CHAR(pp.status), ''),
                    NVL(TO_CHAR(pp.mmc_type), ''),
                    {charged_from_expr},
                    {charged_to_expr},
                    NVL(TO_CHAR(pp.cycle_start_t), '0'),
                    NVL(TO_CHAR(pp.cycle_end_t), '0')
                FROM {matched_schema}.service_t s
                JOIN {matched_schema}.purchased_product_t pp ON s.poid_id0 = pp.service_obj_id0
                {pcf_join}
                {deal_join}
                {product_join}
                WHERE s.account_obj_id0 = :acct_poid
                ORDER BY pp.status ASC, pp.created_t DESC
                """,
                ["serv_poid", "pp_poid", "product", "product_descr", "pp_pin", "deal", "status", "mmc_type", "cft_epoch", "ctt_epoch", "cst_epoch", "cet_epoch"],
            )

        if purchased_disc_exists:
            disc_descr_expr    = "NVL(d.descr, '')" if "DESCR" in disc_cols else "''"
            discount_name_expr = "NVL(d.name, '')" if discount_exists else "''"
            discount_join      = f"LEFT JOIN {matched_schema}.discount_t d ON pd.discount_obj_id0 = d.poid_id0" if discount_exists else ""

            add_cursor(
                "disc",
                f"""
                SELECT
                    NVL(TO_CHAR(s.poid_id0), ''),
                    NVL(TO_CHAR(pd.poid_id0), ''),
                    {discount_name_expr},
                    {disc_descr_expr},
                    NVL(TO_CHAR(pd.status), ''),
                    NVL(TO_CHAR(pd.cycle_start_t), '0'),
                    NVL(TO_CHAR(pd.cycle_end_t), '0')
                FROM {matched_schema}.service_t s
                JOIN {matched_schema}.purchased_discount_t pd ON s.poid_id0 = pd.service_obj_id0
                {discount_join}
                WHERE s.account_obj_id0 = :acct_poid
                ORDER BY pd.status ASC, pd.created_t DESC
                """,
                ["serv_poid", "pd_poid", "discount", "discount_descr", "status", "cst_epoch", "cet_epoch"],
            )

    # 8. Clarify SED / ESN / ICCID (soft errors caught inside PL/SQL block)
    if section in PROFILE_SECTIONS:
        add_cursor(
            "clfy",
            build_clfy_sql(matched_schema, brand_tbl, schema_meta.get(brand_tbl, set())),
            ["login", "serv_poid", "clfy_sed", "brm_sed_epoch", "part_status", "x_service_id", "x_iccid", "qcards_days"],
            soft=True,
        )

    results = {}
    if plsql_stmts:
        plsql_block = "BEGIN\n" + "\n".join(plsql_stmts) + "\nEND;"
        results = db_exec_multi_cursors(plsql_block, binds, cursor_specs)

    svc_rows        = results.get("svc", [])
    prod_rows       = results.get("prod", [])
    disc_rows       = results.get("disc", [])
    pay_rows        = results.get("pay", [])
    pay_item_rows   = results.get("pay_item", [])
    pay_ebi_rows    = results.get("pay_ebi", [])
    enroll_profiles = results.get("enroll_prof", [])
    enroll_services = results.get("enroll_svc", [])
    promo_profiles  = results.get("promo_prof", [])
    cp_profiles     = results.get("cp_prof", [])
    ll_profiles     = results.get("ll_prof", [])
    cash_bal_rows   = results.get("cash_bal", [])
    cash_log_rows   = results.get("cash_log", [])
    nsa_jobs        = results.get("nsa", [])
    clfy_rows       = results.get("clfy", [])

    # Format timestamps in Python (zero PL/SQL context switches)
    for r in svc_rows:
        r["created_dt"] = fmt_epoch_dt(r.pop("created_epoch", ""))
        r["sed"]        = fmt_epoch_date(r.pop("sed_epoch", ""))

    for r in prod_rows:
        r["cft"] = fmt_epoch_dt(r.pop("cft_epoch", ""))
        r["ctt"] = fmt_epoch_dt(r.pop("ctt_epoch", ""))
        r["cst"] = fmt_epoch_dt(r.pop("cst_epoch", ""))
        r["cet"] = fmt_epoch_dt(r.pop("cet_epoch", ""))

    for r in disc_rows:
        r["cst"] = fmt_epoch_dt(r.pop("cst_epoch", ""))
        r["cet"] = fmt_epoch_dt(r.pop("cet_epoch", ""))

    for r in pay_rows:
        r["created_dt"] = fmt_epoch_dt(r.pop("created_epoch", ""))

    for r in enroll_profiles:
        r["p_created_dt"] = fmt_epoch_dt(r.pop("p_created_epoch", ""))

    for r in enroll_services:
        r["e_created_dt"] = fmt_epoch_dt(r.pop("e_created_epoch", ""))

    for r in promo_profiles:
        r["created_dt"] = fmt_epoch_dt(r.pop("created_epoch", ""))
        r["valid_to"]   = fmt_epoch_dt(r.pop("valid_to_epoch", ""))

    for r in cp_profiles:
        r["created_dt"] = fmt_epoch_dt(r.pop("created_epoch", ""))
        r["start_t"]    = fmt_epoch_dt(r.pop("start_epoch", ""))
        r["end_t"]      = fmt_epoch_dt(r.pop("end_epoch", ""))

    for r in ll_profiles:
        r["created_dt"] = fmt_epoch_dt(r.pop("created_epoch", ""))

    for r in cash_log_rows:
        r["crt"] = fmt_epoch_dt(r.pop("crt_epoch", ""))

    for r in nsa_jobs:
        r["trans_date"] = fmt_epoch_dt(r.pop("trans_epoch", ""))

    for r in clfy_rows:
        r["brm_sed"] = fmt_epoch_date(r.pop("brm_sed_epoch", ""))

    clfy_sed_map = {r["serv_poid"]: r for r in clfy_rows if r["serv_poid"]}

    identity = dict(acct_header)
    identity.pop("schema", None)
    identity["matched_schema"] = matched_schema
    if svc_rows:
        primary = sorted(svc_rows, key=lambda r: r.get("created_dt") or "", reverse=True)
        primary.sort(key=lambda r: int(r["status"]) if (r.get("status") or "").isdigit() else 99999999)
        p0 = primary[0]
        identity.update({
            "serv_poid": p0["serv_poid"], "login": p0["login"], "serv_status": p0["status"],
            "bal_grp": p0["bal_grp"], "bal_grp_name": p0["bal_grp_name"], "billinfo": p0["billinfo"],
            "bill_info_id": p0["bill_info_id"], "payinfo": p0["payinfo"],
            "card_type": p0["card_type"], "debit_num": p0["debit_num"],
        })

    svc_map = {}
    login_counts = {}
    for s in svc_rows:
        lg = (s["login"] or "").strip()
        if lg:
            login_counts[lg] = login_counts.get(lg, 0) + 1

    for s in svc_rows:
        sp = s["serv_poid"]
        if sp not in svc_map:
            s["products"] = []
            s["discounts"] = []
            s["enrollments"] = []
            s["attached_plans"] = []
            s["active_pins"] = []
            s["promo_profiles"] = []
            s["change_plan_profiles"] = []
            s["lifeline_profiles"] = []
            s["ctt"] = ""
            s["clfy"] = clfy_sed_map.get(sp, {})
            svc_map[sp] = s

    for pr in prod_rows:
        sp = pr["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["products"].append(pr)
            if not svc_map[sp]["ctt"] and pr["ctt"]:
                svc_map[sp]["ctt"] = pr["ctt"]
            if pr["status"] == "1" and pr.get("mmc_type") == "1" and pr.get("pp_pin"):
                pin_val = pr["pp_pin"].strip()
                if pin_val and pin_val not in svc_map[sp]["active_pins"]:
                    svc_map[sp]["active_pins"].append(pin_val)

    for dc in disc_rows:
        sp = dc["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["discounts"].append(dc)

    for es in enroll_services:
        sp = es["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["enrollments"].append(es)

    for pp in promo_profiles:
        sp = pp["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["promo_profiles"].append(pp)

    for cp in cp_profiles:
        sp = cp["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["change_plan_profiles"].append(cp)

    for ll in ll_profiles:
        sp = ll["serv_poid"]
        if sp in svc_map:
            svc_map[sp]["lifeline_profiles"].append(ll)

    all_services = list(svc_map.values())
    line_svc_by_login = {}
    for s in all_services:
        lg = (s["login"] or "").strip()
        src = (s["source_login"] or "").strip()
        ptype_lower = (s["poid_type"] or "").lower()
        is_sub = ptype_lower == "/service/subscription"
        s["is_subscription"] = is_sub
        if not is_sub and lg and not src and "vas" not in ptype_lower and "perk" not in ptype_lower and "assurant" not in ptype_lower:
            if lg not in line_svc_by_login or s["status"] == "10100":
                line_svc_by_login[lg] = s

    subscription_services = []
    line_services = []

    for s in all_services:
        if s["is_subscription"]:
            s["plan_category"] = "SUBSCRIPTION"
            subscription_services.append(s)
            continue

        lg = (s["login"] or "").strip()
        src = (s["source_login"] or "").strip()
        ptype_lower = (s["poid_type"] or "").lower()
        prod_names = " ".join((p.get("product") or "").lower() for p in s["products"])

        is_assurant = (
            (bool(src) and src in line_svc_by_login and src != lg)
            or ("assurant" in ptype_lower)
            or ("assurant" in prod_names)
        )
        is_perk = (
            not is_assurant
            and ("perk" in ptype_lower or "perk" in prod_names)
            and (lg in line_svc_by_login and line_svc_by_login[lg] is not s)
        )
        is_vas = (
            not is_assurant
            and not is_perk
            and (
                ("vas" in ptype_lower)
                or (lg in login_counts and login_counts[lg] > 1 and line_svc_by_login.get(lg) is not s)
            )
        )

        if is_assurant:
            s["plan_category"] = "ASSURANT"
            if src in line_svc_by_login:
                line_svc_by_login[src]["attached_plans"].append(s)
            else:
                line_services.append(s)
        elif is_perk:
            s["plan_category"] = "PERK"
            if lg in line_svc_by_login:
                line_svc_by_login[lg]["attached_plans"].append(s)
            else:
                line_services.append(s)
        elif is_vas:
            s["plan_category"] = "VAS"
            if lg in line_svc_by_login:
                line_svc_by_login[lg]["attached_plans"].append(s)
            else:
                line_services.append(s)
        else:
            s["plan_category"] = "LINE"
            line_services.append(s)

    top_level_services = subscription_services + line_services

    pay_map = {}
    for p in pay_rows:
        p["items"] = []
        p["bal_impacts"] = []
        pay_map[p["pay_poid"]] = p

    for item in pay_item_rows:
        pp = item["pay_poid"]
        if pp in pay_map:
            pay_map[pp]["items"].append(item)

    for ebi in pay_ebi_rows:
        pp = ebi["pay_poid"]
        if pp in pay_map:
            pay_map[pp]["bal_impacts"].append(ebi)

    countable_services = [s for s in all_services if not s.get("is_subscription")]
    active_service_count = sum(1 for s in countable_services if s["status"] == "10100")
    current_cash_bal = cash_bal_rows[0]["current_bal"] if cash_bal_rows else None

    LOGGER.info(
        "[PERF] fetch_account_summary(section=%s) total=%.0f ms",
        section,
        (time.perf_counter() - t_total) * 1000,
    )

    return {
        "multiple": False,
        "matched_schema": matched_schema,
        "identity": identity,
        "all_service_links": [identity],
        "services": top_level_services,
        "all_services_flat": all_services,
        "active_service_count": active_service_count,
        "total_service_count": len(countable_services),
        "payments": pay_rows,
        "enrollment_profiles": enroll_profiles,
        "service_enrollments": enroll_services,
        "cash_balance": current_cash_bal,
        "cash_balance_logs": cash_log_rows,
        "nsa_jobs": nsa_jobs,
        "payment_bal_impacts": pay_ebi_rows,
    }


def read_account_logs(log_dir, account_no):
    """Locate and read quote, cycle forward, and estimate logs for an account in log_dir."""
    if not log_dir:
        raise ValueError("No LOG_DIRECTORY recorded for this row.")

    real_dir = os.path.realpath(log_dir)
    allowed_prefixes = (os.path.realpath(ALLOWED_ROOT_DIR), os.path.realpath(TEMP_DIR), "/tmp")
    if not real_dir.startswith(allowed_prefixes):
        raise ValueError(f"Access denied outside allowed directories: {real_dir}")
    if not os.path.isdir(real_dir):
        raise FileNotFoundError(f"Log directory not found on disk: {real_dir}")

    sanitized_acct = re.sub(r"[^0-9A-Za-z_.-]", "_", account_no or "")

    def find_latest_log(suffix):
        if sanitized_acct:
            acct_matches = sorted(glob.glob(os.path.join(real_dir, f"*_{sanitized_acct}_{suffix}")))
            if acct_matches:
                return acct_matches[-1]
        generic_matches = sorted(glob.glob(os.path.join(real_dir, f"*{suffix}")))
        return generic_matches[-1] if generic_matches else ""

    def read_text(path):
        if not path or not os.path.isfile(path):
            return ""
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            return f.read()

    quote_file    = find_latest_log("quote_output.log")
    cycle_file    = find_latest_log("step2_cycle_forward_bill_now_output.log")
    estimate_file = find_latest_log("estimate_charge_output.log")

    return {
        "log_dir": real_dir,
        "quote_file": quote_file,
        "quote_output": read_text(quote_file) or "(Quote output log not found in directory)",
        "cycle_file": cycle_file,
        "cycle_output": read_text(cycle_file) or "(Cycle forward / Bill Now output log not found in directory)",
        "estimate_file": estimate_file,
        "estimate_output": read_text(estimate_file) or "(Estimate charge was skipped or log not found)",
    }


class ValidationHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(REQUEST_TIMEOUT)

    def log_message(self, format_string, *args):
        LOGGER.info("%s - %s", self.address_string(), format_string % args)

    def send_json(self, status_code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)

        if parsed.path == "/":
            html_path = os.path.join(BASE_DIR, "dashboard_index.html")
            if not os.path.isfile(html_path):
                self.send_error(404, "dashboard_index.html not found")
                return
            with open(html_path, "rb") as f:
                content = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        if parsed.path == "/api/db":
            schema = params.get("schema", [DEFAULT_SCHEMA])[0]
            table  = params.get("table", [DEFAULT_TABLE])[0]
            try:
                rows = fetch_db_records(schema, table)
                self.send_json(200, {"ok": True, "columns": DB_COLUMNS, "rows": rows})
            except Exception as exc:
                self.send_json(500, {"ok": False, "error": str(exc)})
            return

        if parsed.path == "/api/account-summary":
            lookup_val    = params.get("value", [""])[0]
            lookup_type   = params.get("type", ["account_no"])[0]
            from_date     = params.get("from_date", [""])[0]
            to_date       = params.get("to_date", [""])[0]
            target_schema = params.get("schema", [""])[0]
            target_poid   = params.get("account_poid", [""])[0]
            section       = params.get("section", ["all"])[0]
            try:
                summary = fetch_account_summary(
                    lookup_val, lookup_type, from_date, to_date, target_schema, target_poid, section, params.get("pay_poid", [""])[0]
                )
                summary["ok"] = True
                self.send_json(200, summary)
            except LookupError as exc:
                self.send_json(404, {"ok": False, "error": str(exc)})
            except Exception as exc:
                self.send_json(400, {"ok": False, "error": str(exc)})
            return

        if parsed.path == "/api/logs":
            log_dir    = params.get("log_dir", [""])[0]
            account_no = params.get("account_no", [""])[0]
            try:
                data = read_account_logs(log_dir, account_no)
                data["ok"] = True
                self.send_json(200, data)
            except Exception as exc:
                self.send_json(400, {"ok": False, "error": str(exc)})
            return

        if parsed.path == "/api/download":
            file_path = params.get("file", [""])[0]
            real_path = os.path.realpath(file_path)

            allowed_prefixes = (os.path.realpath(ALLOWED_ROOT_DIR), os.path.realpath(TEMP_DIR), "/tmp")
            if not real_path.startswith(allowed_prefixes) or not real_path.endswith((".csv", ".txt", ".log")):
                self.send_error(400, "Invalid or unauthorized file path")
                return
            if not os.path.isfile(real_path):
                self.send_error(404, "File not found")
                return

            with open(real_path, "rb") as f:
                data = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Disposition", f'attachment; filename="{os.path.basename(real_path)}"')
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return

        self.send_error(404, "Not Found")

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path != "/api/run":
            self.send_error(404, "Not Found")
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_json(400, {"ok": False, "error": "Invalid Content-Length header."})
            return
        if content_length < 0 or content_length > MAX_BODY_BYTES:
            self.send_json(413, {"ok": False, "error": "Request body is too large."})
            return
        content_type = self.headers.get("Content-Type", "")
        body_bytes = self.rfile.read(content_length)

        fields, files = parse_multipart(content_type, body_bytes)

        mode       = fields.get("mode", "single").strip()
        account_no = fields.get("account_no", "").strip()
        output_dir = fields.get("output_dir", "").strip()
        db_schema  = fields.get("db_schema", "").strip()
        db_table   = fields.get("db_table", "").strip()
        mail_to    = fields.get("mail_to", "").strip()
        brand      = fields.get("brand", "TBV").strip().upper()
        no_db      = fields.get("no_db") == "1"
        no_mail    = fields.get("no_mail") == "1"
        cleanup    = fields.get("cleanup") == "1"

        lock_fd = acquire_nonblocking_lock(LOCK_FILE_PATH)
        if lock_fd is None:
            self.send_json(409, {
                "ok": False,
                "error": "Another validation run is currently in progress. Please wait until it finishes."
            })
            return

        temp_csv_path = None
        try:
            run_config = BRAND_RUN_CONFIG.get(brand)
            if not run_config:
                self.send_json(400, {"ok": False, "error": f"Unsupported brand: {brand}"})
                return

            cmd = ["perl", PERL_SCRIPT_PATH, "--no-color"]

            if output_dir:
                cmd.extend(["--output-dir", output_dir])
            if db_schema:
                cmd.extend(["--db-schema", db_schema])
            if db_table:
                cmd.extend(["--db-table", db_table])
            if no_db:
                cmd.append("--no-db")
            if cleanup:
                cmd.append("--cleanup")

            if no_mail:
                cmd.append("--no-mail")
            elif mail_to:
                cmd.extend(["--mail", mail_to])

            if mode == "bulk":
                csv_file = files.get("csv_file")
                if not csv_file or not csv_file["filename"] or len(csv_file["data"]) == 0:
                    self.send_json(400, {"ok": False, "error": "Please select a non-empty CSV file."})
                    return

                safe_prefix = re.sub(r"[^A-Za-z0-9_.-]", "_", os.path.splitext(csv_file["filename"])[0])
                fd, temp_csv_path = tempfile.mkstemp(prefix=f"web_{safe_prefix}_", suffix=".csv", dir=TEMP_DIR)
                with os.fdopen(fd, "wb") as tf:
                    tf.write(csv_file["data"])

                cmd.append(temp_csv_path)
            else:
                if not re.match(r"^[A-Za-z0-9_.-]+$", account_no):
                    self.send_json(400, {"ok": False, "error": "Invalid or empty Account Number."})
                    return
                cmd.append(account_no)

            proc = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env={
                    **os.environ,
                    "BRM_RUN_BRAND": brand,
                    "BRM_RUN_GL_SEGMENT": run_config["gl_segment"],
                    "BRM_RUN_OPERATIONS": run_config["operations"],
                },
                timeout=RUN_TIMEOUT,
            )
            log_output = proc.stdout

            csv_match     = re.search(r"Comparison CSV\s*:\s*(\S+\.csv)", log_output)
            summary_match = re.search(r"Summary saved\s*:\s*(\S+summary\.txt)", log_output)
            dir_match     = re.search(r"Output [Dd]irectory\s*:\s*(\S+)", log_output)

            csv_path     = csv_match.group(1) if csv_match else ""
            summary_path = summary_match.group(1) if summary_match else ""
            out_dir_used = os.path.realpath(dir_match.group(1)) if dir_match else ""

            csv_rows = []
            if csv_path and os.path.isfile(csv_path):
                with open(csv_path, mode="r", newline="", encoding="utf-8", errors="replace") as f:
                    reader = csv.reader(f)
                    csv_rows = [row for row in reader if row]

            self.send_json(200, {
                "ok": True,
                "exit_code": proc.returncode,
                "command": " ".join(cmd),
                "log": log_output,
                "csv_path": csv_path,
                "summary_path": summary_path,
                "output_dir": out_dir_used,
                "csv_rows": csv_rows,
            })

        except subprocess.TimeoutExpired:
            LOGGER.error("Validation timed out after %ss", RUN_TIMEOUT)
            self.send_json(504, {"ok": False, "error": "Validation timed out."})
        except Exception:
            LOGGER.exception("Unhandled request failure")
            self.send_json(500, {"ok": False, "error": "Internal server error."})

        finally:
            if temp_csv_path and os.path.exists(temp_csv_path):
                os.remove(temp_csv_path)
            release_lock(lock_fd)


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False


def _background_warmup():
    """Warm up pool and metadata in background so the web server starts accepting immediately."""
    try:
        _get_pool("clfy")
        _load_metadata()
    except Exception as exc:
        LOGGER.warning("Background warmup deferred: %s", exc)


if __name__ == "__main__":
    threading.Thread(target=_background_warmup, name="db-warmup", daemon=True).start()

    while True:
        server = None
        try:
            server = ReusableThreadingHTTPServer((HOST, PORT), ValidationHandler)
            bound_host, bound_port = server.server_address[:2]
            LOGGER.info("BRM Operations Dashboard running at http://%s:%s", bound_host, bound_port)
            server.serve_forever(poll_interval=1)
        except KeyboardInterrupt:
            LOGGER.info("Shutdown requested")
            break
        except Exception:
            LOGGER.exception("Server loop failed; restarting in %ss", RESTART_DELAY)
            time.sleep(RESTART_DELAY)
        finally:
            if server is not None:
                server.server_close()