# 市场链路调度 Agent（Railway 单文件服务）+ 上传门户
import base64, csv, hashlib, io, os, re, json, secrets, time, zipfile
import httpx
from fastapi import FastAPI, File, UploadFile, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response, StreamingResponse

app = FastAPI(title="mi-orchestrator", version="3.2.0")

# 门户口令：设置了 PORTAL_PASSWORD 就对除 /health 外的所有路径启用 HTTP Basic 认证（用户名 PORTAL_USER，默认 admin）
PORTAL_USER = os.environ.get("PORTAL_USER", "admin")
PORTAL_PASSWORD = os.environ.get("PORTAL_PASSWORD", "")


@app.middleware("http")
async def _auth(request: Request, call_next):
    if PORTAL_PASSWORD and request.url.path != "/health":
        ok = False
        h = request.headers.get("authorization", "")
        if h.lower().startswith("basic "):
            try:
                u, _, pw = base64.b64decode(h[6:]).decode("utf-8").partition(":")
                ok = secrets.compare_digest(u.encode(), PORTAL_USER.encode()) and \
                    secrets.compare_digest(pw.encode(), PORTAL_PASSWORD.encode())
            except Exception:
                ok = False
        if not ok:
            return Response("authentication required", status_code=401,
                            headers={"WWW-Authenticate": 'Basic realm="mi-orchestrator"'})
    return await call_next(request)


SERVICES = {k: os.environ.get(f"{k.upper()}_URL", "").rstrip("/")
            for k in ("cleanse", "filter", "analyze", "aggregate", "report", "connector")}
TIMEOUT = httpx.Timeout(600.0, connect=30.0)
LOGS = {}
ALLOWED_EXT = (".txt", ".csv", ".xlsx")
STEPS = ("cleanse", "filter", "analyze", "aggregate", "report", "connector")
# 调度记录落盘（挂了 Volume 就能跨重启保留；目录不可写则只留内存）
DATA_DIR = os.environ.get("ORCH_DATA_DIR", "/data/orchestrator")
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except OSError:
    DATA_DIR = ""
PORTAL = open(os.path.join(os.path.dirname(__file__), "portal.html"), encoding="utf-8").read()


def _ext_ok(upload, label, allowed=ALLOWED_EXT):
    if upload and upload.filename and not upload.filename.lower().endswith(allowed):
        raise HTTPException(400, f"{label} 仅支持 {' / '.join(e[1:] for e in allowed)}，收到: {upload.filename}")


def _rid(run_id):
    """run_id 会成为各步骤服务磁盘上的目录名，只放行安全字符。"""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", run_id or "") or ".." in run_id:
        raise HTTPException(400, "run_id 只能用字母、数字、'.'、'-'、'_'（不超过 100 个字符）")
    return run_id


def _fname(name, default):
    return os.path.basename((name or default).replace("\\", "/")) or default


def _csv_rows(data):
    """.csv / .txt 解码并切成行（自动识别编码与分隔符）。"""
    for enc in ("utf-8-sig", "utf-16", "gb18030", "latin-1"):
        try:
            text = data.decode(enc)
            break
        except UnicodeError:
            continue
    head = text[:20000]
    try:
        dialect = csv.Sniffer().sniff(head, delimiters=",\t;|")
    except csv.Error:
        dialect = csv.excel_tab if "\t" in head.split("\n", 1)[0] else csv.excel
    return [[c if c != "" else None for c in row] for row in csv.reader(io.StringIO(text, newline=""), dialect)]


def _xlsx_bytes(sheets):
    """[(sheet 名, 行列表)] → xlsx 字节。"""
    from openpyxl import Workbook
    wb = Workbook(write_only=True)
    for title, rows in sheets:
        ws = wb.create_sheet(title[:31])
        for row in rows:
            ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _as_xlsx(name, data):
    """清洗引擎只读 Excel：.csv / .txt 关键词导出在这里转成 .xlsx 再下发（单元格保持原文，交给引擎解析）。"""
    name = _fname(name, "keywords.xlsx")
    if name.lower().endswith(".xlsx"):
        return name, data
    rows = _csv_rows(data)
    if len(rows) < 2:
        raise HTTPException(400, f"{name} 里没有数据行（需要表头 + 至少一行）")
    return os.path.splitext(name)[0] + ".xlsx", _xlsx_bytes([("Sheet1", rows)])


# ---------------------------------------------------------------------------------
# 文件归类：一批文件里哪些是关键词导出、哪些是 Google Trends 导出（按表头判断，不靠文件名）
# ---------------------------------------------------------------------------------
G_TIME = ("time", "day", "week", "month", "date")
G_REGION = ("region", "subregion", "city", "metro", "dma")
G_RELATED = ("query", "topic")
G_LABEL = {"time_series": "时间序列", "region": "地区分布", "query": "相关查询", "topic": "相关主题", "workbook": "整本工作簿"}


def _name_month(name):
    """文件名里的 YYYYMM（与清洗引擎 C13 同一条规则）→ 'YYYY-MM'；没有则 None。"""
    m = re.search(r"(20\d{2})(0[1-9]|1[0-2])(?!\d)", os.path.basename(name or ""))
    return f"{m.group(1)}-{m.group(2)}" if m else None


def _period(raw, kw_name):
    """period 容错：2026_12 / 2026/12 / 2026.12 / 202612 / 2026年12月 都按 2026-12；留空则取文件名里的 YYYYMM。"""
    raw = (raw or "").strip()
    if not raw:
        p = _name_month(kw_name)
        if not p:
            raise HTTPException(400, f"period 没填，文件名 {kw_name} 里也没有 YYYYMM：请填 period（如 2026-12）")
        return p
    m = re.fullmatch(r"(20\d{2})\s*[-_/.年 ]?\s*(0?[1-9]|1[0-2])\s*月?", raw)
    if not m:
        raise HTTPException(400, f"period 要写成 YYYY-MM（如 2026-12），收到: {raw}")
    return f"{m.group(1)}-{int(m.group(2)):02d}"


def _read_table(name, data, limit=None):
    """读第一张表：返回 (行列表, sheet 名列表)。limit 只读前几行（归类时用）。"""
    if name.lower().endswith(".xlsx"):
        from openpyxl import load_workbook
        try:
            wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
        except Exception as e:
            raise HTTPException(400, f"{name} 不是可读的 xlsx 工作簿: {type(e).__name__}")
        try:
            rows = []
            for row in wb.worksheets[0].iter_rows(values_only=True):
                rows.append(list(row))
                if limit and len(rows) >= limit:
                    break
            return rows, list(wb.sheetnames)
        finally:
            wb.close()
    rows = _csv_rows(data)
    return (rows[:limit] if limit else rows), ["Sheet1"]


def _header_at(rows):
    """表头 = 前几行里第一个至少两格有内容的行（旧版 Google 导出表头前有说明行）。"""
    for i, r in enumerate(rows[:6]):
        if sum(1 for c in r if c is not None and str(c).strip()) >= 2:
            return i
    return None


def _sniff(name, data):
    """一份文件是什么：keywords（关键词导出）/ google（Google Trends 导出）/ unknown。"""
    name = _fname(name, "upload")
    rows, sheets = _read_table(name, data, limit=8)
    info = {"file": name, "kind": "unknown", "period_from_name": _name_month(name)}
    hi = _header_at(rows)
    if hi is None:
        info["note"] = "没读到表头"
        return info
    head = [str(c).strip() if c is not None else "" for c in rows[hi]]
    h0 = head[0].lower()
    if "Keyword" in head and "Monthly Searches" in head:
        info["kind"] = "keywords"
    elif len(sheets) > 1 and any("time" in s.lower() for s in sheets):
        info.update(kind="google", table="workbook", period_from_name=None)
    elif h0 in G_TIME or h0 in G_REGION or h0 in G_RELATED:
        table = "time_series" if h0 in G_TIME else "region" if h0 in G_REGION else h0
        info.update(kind="google", table=table, period_from_name=None)
        if table in ("time_series", "region") and len(head) > 1:
            info["term"] = head[1]
        if table in G_RELATED:
            low = name.lower()
            info["rank"] = "rising" if "rising" in low else "top" if "top" in low else ""
    else:
        info["note"] = "表头既不像关键词导出，也不像 Google Trends 导出；按关键词文件处理"
    if info["kind"] == "google":
        info["label"] = G_LABEL[info["table"]]
    return info


def _window(name):
    """Google 导出文件名里的 地区 + 起止日期（同一次拉取的各张表靠它配对）。"""
    m = re.search(r"_([A-Za-z]{2}(?:-[A-Za-z0-9]+)?)_(\d{8})-\d{4}_(\d{8})-\d{4}", name)
    return (m.group(1).upper(), m.group(2), m.group(3)) if m else None


def _cell(v):
    """csv 里的数字串写成数字（'<1'、百分号、日期等原样留给引擎解析）。"""
    if isinstance(v, str) and re.fullmatch(r"-?\d+(\.\d+)?", v.strip()):
        return float(v) if "." in v else int(v)
    return v


def _google_pulls(files):
    """把一批 Google Trends 导出拼成清洗引擎要的工作簿：一次拉取 = 一本（time_series 表 + 该次拉取的地区 / 相关查询 / 相关主题表）。
    返回 ([(文件名, xlsx 字节)], 说明)。没有 time_series 的表引擎用不上，列进 ignored。"""
    pulls, loose, ignored, seen = [], [], [], set()
    for name, data in files:
        name = _fname(name, "google")
        h = hashlib.sha1(data).hexdigest()
        if h in seen:
            ignored.append({"file": name, "reason": "与本批另一个文件内容完全相同"})
            continue
        seen.add(h)
        info = _sniff(name, data)
        if info["kind"] != "google":
            ignored.append({"file": name, "reason": "不是 Google Trends 导出"})
            continue
        if info["table"] == "workbook":
            pulls.append({"file": name, "bytes": data, "window": _window(name), "term": None, "tables": ["workbook"]})
            continue
        rows, _ = _read_table(name, data)
        hi = _header_at(rows)
        rows = [[_cell(c) for c in r] for r in rows[hi:] if any(c is not None and str(c).strip() for c in r)]
        if len(rows) < 2:
            ignored.append({"file": name, "reason": "没有数据行"})
            continue
        if info["table"] == "time_series":
            pulls.append({"file": os.path.splitext(name)[0] + ".xlsx", "window": _window(name), "term": info.get("term"),
                          "sheets": [("time_series", rows)], "tables": ["time_series"], "sources": [name]})
        else:
            sheet = "by_region" if info["table"] == "region" else \
                f"{info.get('rank') or 'related'}_{'queries' if info['table'] == 'query' else 'topics'}"
            loose.append((name, sheet, rows))
    for name, sheet, rows in loose:
        open_pulls = [p for p in pulls if "sheets" in p]
        target = next((p for p in open_pulls if p["window"] and p["window"] == _window(name)), None) or \
            (open_pulls[0] if open_pulls else None)
        if not target:
            ignored.append({"file": name, "reason": "本批没有 time_series 文件：单独的地区 / 相关表引擎用不上"})
            continue
        used, title, k = {t for t, _ in target["sheets"]}, sheet, 2
        while title in used:
            title, k = f"{sheet}_{k}", k + 1
        target["sheets"].append((title, rows))
        target["tables"].append(title)
        target["sources"].append(name)
    out = [(p["file"], p["bytes"] if "bytes" in p else _xlsx_bytes(p["sheets"])) for p in pulls]
    report = {"pulls": [{"file": p["file"], "term": p["term"], "tables": p["tables"], "from": p.get("sources", [p["file"]])}
                        for p in pulls], "ignored": ignored}
    return out, report


def _intake(keywords, period, trends):
    """/run 与 /run_chain 共用：关键词文件转 xlsx、period 定值、Google 文件拼成拉取工作簿。"""
    raw = keywords.file.read()
    info = _sniff(keywords.filename or "keywords.xlsx", raw)
    if info["kind"] == "google":
        raise HTTPException(400, f"{info['file']} 是 Google Trends 导出（{info['label']}），不是关键词导出："
                                 "把它和关键词导出一起上传即可（门户会自动归类；API 里放进 trends 字段）")
    kw_name, kw_bytes = _as_xlsx(keywords.filename, raw)
    g = [(t.filename, t.file.read()) for t in (trends or []) if t and t.filename]
    for n, _ in g:
        if not n.lower().endswith(ALLOWED_EXT):
            raise HTTPException(400, f"trends 仅支持 {' / '.join(e[1:] for e in ALLOWED_EXT)}，收到: {n}")
    pulls, report = _google_pulls(g) if g else ([], None)
    return kw_name, kw_bytes, _period(period, kw_name), pulls, report


def _post(client, step, path, **kw):
    """调一步；连不上 / 超时给出可读的 502，而不是裸 500。"""
    try:
        return client.post(f"{_need(step)}{path}", **kw)
    except httpx.TimeoutException:
        raise HTTPException(504, f"{step} 超时（>{int(TIMEOUT.read)}s）未返回")
    except httpx.HTTPError as e:
        raise HTTPException(502, f"{step} 服务连不上（检查 {step.upper()}_URL 与该服务是否在线）: {type(e).__name__}: {e}")


def _json(resp, step):
    try:
        return resp.json()
    except ValueError:
        raise HTTPException(502, f"{step} 返回的不是 JSON（HTTP {resp.status_code}）: {resp.text[:800]}")


def _remember(run_id, rec):
    LOGS[run_id] = rec
    if DATA_DIR:
        try:
            with open(os.path.join(DATA_DIR, f"{run_id}.json"), "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False, indent=2)
        except OSError:
            pass
    return rec


def _need(name):
    url = SERVICES.get(name)
    if not url:
        raise HTTPException(500, f"环境变量 {name.upper()}_URL 未配置")
    return url


def _check(resp, step):
    if resp.status_code != 200:
        raise HTTPException(502, f"{step} HTTP {resp.status_code}: {resp.text[:800]}")
    j = _json(resp, step)
    status = j.get("status")
    if status and status != "complete":
        raise HTTPException(422, f"{step} stopped: {j.get('tail', j)}"[:1500])
    return j


def _download(client, base, run_id):
    try:
        r = client.get(f"{base}/runs/{run_id}/download")
    except httpx.HTTPError as e:
        raise HTTPException(502, f"download {run_id} from {base}: {type(e).__name__}: {e}")
    if r.status_code != 200:
        raise HTTPException(502, f"download {run_id} from {base}: HTTP {r.status_code}")
    return r.content


def _reviews(digest):
    return [dict(file=r.get("review_file"), rows=r.get("rows"), needs_review=r.get("needs_review"))
            for r in digest.get("reviews", [])]


def run_pipeline(run_id, keywords_bytes, keywords_name, period, country, platform,
                 market, seed, definition_bytes, definition_name, pulls=(), google=None):
    rec = {"run_id": run_id, "keywords_file": keywords_name, "period": period, "steps": [],
           "started": time.strftime("%Y-%m-%d %H:%M:%S")}
    if google:
        rec["google"] = google
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "cleanse", "/run",
                   files=[("keywords", (keywords_name, keywords_bytes))] + [("trends", (n, b)) for n, b in pulls],
                   data={"run_id": run_id, "period": period, "country": country, "platform": platform})
        d = _check(r, "cleanse")
        if pulls and "trends_combined.csv" not in {f.get("file") for f in d.get("files", [])}:
            # 旧版 cleanse 服务不认 trends 字段，会悄悄丢掉：明说，不装作用上了
            rec["google"]["warning"] = "cleanse 产物里没有 trends_combined.csv：Google 数据没有进入本次运行（cleanse 服务需要更新到支持 trends 的版本）"
        rec["steps"].append({"step": "cleanse", "status": d.get("status"), "reviews": _reviews(d)})
        z = _download(c, SERVICES["cleanse"], run_id)

        data = {"run_id": run_id}
        files = {"step1": ("step1.zip", z)}
        if definition_bytes:
            files["definition"] = (definition_name, definition_bytes)
        else:
            data.update({"market": market, "seed": seed})
        r = _post(c, "filter", "/run", files=files, data=data)
        d = _check(r, "filter")
        rec["steps"].append({"step": "filter", "status": d.get("status"),
                             "registry": d.get("registry"), "reviews": _reviews(d)})
        z2 = _download(c, SERVICES["filter"], run_id)

        if not definition_bytes:
            with zipfile.ZipFile(io.BytesIO(z2)) as zf:
                cand = [n for n in zf.namelist()
                        if n.endswith(".xlsx") and os.path.basename(n).lower().startswith("definition")]
                if not cand:
                    raise HTTPException(422, "filter 产物里没找到 definition 工作簿（filter 服务需要更新到带 definition 的版本）；"
                                             "或直接上传 definition 文件")
                definition_name, definition_bytes = cand[0], zf.read(cand[0])

        r = _post(c, "analyze", "/run",
                   files={"step2": ("step2.zip", z2),
                          "definition": (definition_name, definition_bytes)},
                   data={"run_id": run_id})
        d = _check(r, "analyze")
        rec["steps"].append({"step": "analyze", "status": d.get("status"), "reviews": _reviews(d)})
        z3 = _download(c, SERVICES["analyze"], run_id)

        r = _post(c, "aggregate", "/run", files={"step3": ("step3.zip", z3)},
                   data={"run_id": run_id})
        d = _check(r, "aggregate")
        rec["steps"].append({"step": "aggregate", "status": d.get("status"), "reviews": _reviews(d)})
        z4 = _download(c, SERVICES["aggregate"], run_id)

        r = _post(c, "report", "/base", files={"step4": ("step4.zip", z4)},
                   data={"run_id": run_id})
        d = _check(r, "report base")
        rec["steps"].append({"step": "report_base", "status": d.get("status"), "reviews": _reviews(d)})
        z5 = _download(c, SERVICES["report"], run_id)

        with zipfile.ZipFile(io.BytesIO(z5)) as zf:
            names = {os.path.basename(n): n for n in zf.namelist()
                     if "/5_analysis/" in n.replace("\\", "/") or n.startswith("5_analysis/")}
            def grab(base_name):
                n = names.get(base_name)
                return (base_name, zf.read(n)) if n else None
            report = grab("report_skeleton.md") or grab("report.md")
            log = grab("analysis_log.csv")
            record = grab("analysis_record.csv")
            candidates = grab("findings_candidates.csv")
        if not report or not log:
            raise HTTPException(422, "report 产物缺少 report_skeleton.md/report.md 或 analysis_log.csv")
        files = {"report": report, "log": log}
        if record:
            files["record"] = record
        if candidates:
            files["candidates"] = candidates
        r = _post(c, "report", "/check", files=files, data={"strict": "true"})
        if r.status_code != 200:
            raise HTTPException(502, f"report check HTTP {r.status_code}: {r.text[:800]}")
        j = _json(r, "report check")
        rec["check"] = {"passed": j.get("passed"), "strict": True,
                        "output": (j.get("output") or "")[:2000]}

    # 步骤服务只在私网里，链接一律走本服务的转发口（浏览器可直接点开）
    rec["summaries"] = {s: f"/runs/{run_id}/{s}/summary" for s in
                        ("cleanse", "filter", "analyze", "aggregate", "report") if SERVICES.get(s)}
    rec["final_zip"] = f"/runs/{run_id}/report/download"
    rec["verdict"] = ("OK：严格校验通过，可交付" if rec["check"]["passed"] else
                      "链路已跑完，报告尚不可交付：骨架待填写、候选决策待 owner 签名（明细见 check.output）")
    return _remember(run_id, rec)


@app.get("/", response_class=HTMLResponse)
def portal():
    return PORTAL


@app.get("/health")
def health():
    return {"status": "ok", "configured": {k: bool(v) for k, v in SERVICES.items()}}


@app.get("/runs/{run_id}")
def get_run(run_id: str):
    _rid(run_id)
    if run_id in LOGS:
        return LOGS[run_id]
    p = os.path.join(DATA_DIR, f"{run_id}.json") if DATA_DIR else ""
    if p and os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    raise HTTPException(404, "没有这个 run 的调度记录")


@app.get("/runs/{run_id}/{step}/summary", response_class=PlainTextResponse)
def step_summary(run_id: str, step: str):
    return _proxy(run_id, step, "summary")


@app.get("/runs/{run_id}/{step}/digest")
def step_digest(run_id: str, step: str):
    return _proxy(run_id, step, "digest")


@app.get("/runs/{run_id}/{step}/download")
def step_download(run_id: str, step: str):
    return _proxy(run_id, step, "download")


def _proxy(run_id, step, what):
    """把私网里步骤服务的 summary / digest / 累积 zip 转发给浏览器。"""
    _rid(run_id)
    if step not in STEPS:
        raise HTTPException(404, f"没有这个步骤: {step}")
    url = f"{_need(step)}/runs/{run_id}/{what}"
    client = httpx.Client(timeout=TIMEOUT)
    try:
        r = client.send(client.build_request("GET", url), stream=True)
    except httpx.HTTPError as e:
        client.close()
        raise HTTPException(502, f"{step} 服务连不上: {type(e).__name__}: {e}")
    if r.status_code != 200:
        r.close(); client.close()
        raise HTTPException(404 if r.status_code == 404 else 502,
                            f"{step} 没有 {run_id} 的 {what}（HTTP {r.status_code}；未挂 Volume 时服务重启后产物即清）")

    def body():
        try:
            yield from r.iter_bytes()
        finally:
            r.close(); client.close()
    headers = {}
    if what == "download":
        headers["Content-Disposition"] = r.headers.get("content-disposition") or f'attachment; filename="{run_id}_{step}.zip"'
    return StreamingResponse(body(), media_type=r.headers.get("content-type", "application/octet-stream"), headers=headers)


@app.post("/inspect")
def inspect(file: UploadFile):
    """门户选完文件就问一下：这份是关键词导出还是 Google Trends 导出、文件名里有没有月份。"""
    _ext_ok(file, "file")
    return _sniff(file.filename, file.file.read())


@app.post("/run")
def run(keywords: UploadFile, run_id: str = Form(...), period: str = Form(""),
        country: str = Form(...), platform: str = Form(...),
        market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
        trends: list[UploadFile] | None = File(None)):
    _rid(run_id); _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition", (".xlsx",))
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    kw_name, kw_bytes, period, pulls, google = _intake(keywords, period, trends)
    return run_pipeline(run_id, kw_bytes, kw_name, period, country, platform,
                        market, seed,
                        definition.file.read() if definition else None,
                        _fname(definition.filename, "definition.xlsx") if definition else None,
                        pulls, google)


@app.post("/run_chain")
def run_chain(keywords: UploadFile, run_id: str = Form(...), period: str = Form(""),
              country: str = Form(...), platform: str = Form(...),
              market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
              resume: bool = Form(False), allow_shard: bool = Form(False),
              trends: list[UploadFile] | None = File(None)):
    _rid(run_id); _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition", (".xlsx",))
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    kw_name, kw_bytes, period, pulls, google = _intake(keywords, period, trends)
    data = {"run_id": run_id, "period": period, "country": country, "platform": platform,
            "resume": str(resume).lower(), "allow_shard": str(allow_shard).lower()}
    files = [("keywords", (kw_name, kw_bytes))] + [("trends", (n, b)) for n, b in pulls]
    if definition:
        files.append(("definition", (_fname(definition.filename, "definition.xlsx"), definition.file.read())))
    else:
        data.update({"market": market, "seed": seed})
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "connector", "/run_chain", files=files, data=data)
    if r.status_code != 200:
        raise HTTPException(502, f"connector HTTP {r.status_code}: {r.text[:1200]}")
    result = _json(r, "connector")
    ok = bool(result.get("ok", True)) if isinstance(result, dict) else False
    rec = {"run_id": run_id, "via": "connector", "keywords_file": kw_name, "period": period, "ok": ok, "result": result}
    if google:
        rec["google"] = google
    if ok:
        rec["summary"] = f"/runs/{run_id}/connector/summary"
        rec["final_zip"] = f"/runs/{run_id}/connector/download"
    else:
        rec["verdict"] = "链路未跑完：" + str(result.get("error") or f"停在 {result.get('stopped_at', '?')}"
                                        if isinstance(result, dict) else result)[:600]
    _remember(run_id, rec)
    # 链路被拦下 / 中途停下不是成功：用 422 返回，门户与脚本都能据此判红
    return rec if ok else JSONResponse(rec, status_code=422)
