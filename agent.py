# 市场链路调度 Agent（Railway 单文件服务）+ 上传门户
import base64, csv, io, os, re, json, secrets, time, zipfile
import httpx
from fastapi import FastAPI, UploadFile, Form, HTTPException, Request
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


def _as_xlsx(name, data):
    """清洗引擎只读 Excel：.csv / .txt 关键词导出在这里转成 .xlsx 再下发（单元格保持原文，交给引擎解析）。"""
    name = _fname(name, "keywords.xlsx")
    if name.lower().endswith(".xlsx"):
        return name, data
    from openpyxl import Workbook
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
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("Sheet1")
    rows = 0
    for row in csv.reader(io.StringIO(text, newline=""), dialect):
        ws.append([c if c != "" else None for c in row])
        rows += 1
    if rows < 2:
        raise HTTPException(400, f"{name} 里没有数据行（需要表头 + 至少一行）")
    buf = io.BytesIO()
    wb.save(buf)
    return os.path.splitext(name)[0] + ".xlsx", buf.getvalue()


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
                 market, seed, definition_bytes, definition_name):
    rec = {"run_id": run_id, "steps": [], "started": time.strftime("%Y-%m-%d %H:%M:%S")}
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "cleanse", "/run",
                   files={"keywords": (keywords_name, keywords_bytes)},
                   data={"run_id": run_id, "period": period, "country": country, "platform": platform})
        d = _check(r, "cleanse")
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


@app.post("/run")
def run(keywords: UploadFile, run_id: str = Form(...), period: str = Form(...),
        country: str = Form(...), platform: str = Form(...),
        market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None):
    _rid(run_id); _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition", (".xlsx",))
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    kw_name, kw_bytes = _as_xlsx(keywords.filename, keywords.file.read())
    return run_pipeline(run_id, kw_bytes, kw_name, period, country, platform,
                        market, seed,
                        definition.file.read() if definition else None,
                        _fname(definition.filename, "definition.xlsx") if definition else None)


@app.post("/run_chain")
def run_chain(keywords: UploadFile, run_id: str = Form(...), period: str = Form(...),
              country: str = Form(...), platform: str = Form(...),
              market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
              resume: bool = Form(False), allow_shard: bool = Form(False)):
    _rid(run_id); _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition", (".xlsx",))
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    data = {"run_id": run_id, "period": period, "country": country, "platform": platform,
            "resume": str(resume).lower(), "allow_shard": str(allow_shard).lower()}
    files = {"keywords": _as_xlsx(keywords.filename, keywords.file.read())}
    if definition:
        files["definition"] = (_fname(definition.filename, "definition.xlsx"), definition.file.read())
    else:
        data.update({"market": market, "seed": seed})
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "connector", "/run_chain", files=files, data=data)
    if r.status_code != 200:
        raise HTTPException(502, f"connector HTTP {r.status_code}: {r.text[:1200]}")
    result = _json(r, "connector")
    ok = bool(result.get("ok", True)) if isinstance(result, dict) else False
    rec = {"run_id": run_id, "via": "connector", "ok": ok, "result": result}
    if ok:
        rec["summary"] = f"/runs/{run_id}/connector/summary"
        rec["final_zip"] = f"/runs/{run_id}/connector/download"
    else:
        rec["verdict"] = "链路未跑完：" + str(result.get("error") or f"停在 {result.get('stopped_at', '?')}"
                                        if isinstance(result, dict) else result)[:600]
    _remember(run_id, rec)
    # 链路被拦下 / 中途停下不是成功：用 422 返回，门户与脚本都能据此判红
    return rec if ok else JSONResponse(rec, status_code=422)
