# 市场链路调度 Agent（Railway 单文件服务）+ 上传门户
import io, os, json, time, zipfile
import httpx
from fastapi import FastAPI, UploadFile, Form, HTTPException
from fastapi.responses import HTMLResponse

app = FastAPI(title="mi-orchestrator", version="3.1.0")

SERVICES = {k: os.environ.get(f"{k.upper()}_URL", "").rstrip("/")
            for k in ("cleanse", "filter", "analyze", "aggregate", "report", "connector")}
TIMEOUT = httpx.Timeout(600.0, connect=30.0)
LOGS = {}
ALLOWED_EXT = (".txt", ".csv", ".xlsx")
PORTAL = open(os.path.join(os.path.dirname(__file__), "portal.html"), encoding="utf-8").read()


def _ext_ok(upload, label):
    if upload and not (upload.filename or "").lower().endswith(ALLOWED_EXT):
        raise HTTPException(400, f"{label} 仅支持 txt / csv / xlsx，收到: {upload.filename}")


def _need(name):
    url = SERVICES.get(name)
    if not url:
        raise HTTPException(500, f"环境变量 {name.upper()}_URL 未配置")
    return url


def _check(resp, step):
    if resp.status_code != 200:
        raise HTTPException(502, f"{step} HTTP {resp.status_code}: {resp.text[:800]}")
    j = resp.json()
    status = j.get("status")
    if status and status != "complete":
        raise HTTPException(422, f"{step} stopped: {j.get('tail', j)}"[:1500])
    return j


def _download(client, base, run_id):
    r = client.get(f"{base}/runs/{run_id}/download")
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
        r = c.post(f"{_need('cleanse')}/run",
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
        r = c.post(f"{_need('filter')}/run", files=files, data=data)
        d = _check(r, "filter")
        rec["steps"].append({"step": "filter", "status": d.get("status"),
                             "registry": d.get("registry"), "reviews": _reviews(d)})
        z2 = _download(c, SERVICES["filter"], run_id)

        if not definition_bytes:
            with zipfile.ZipFile(io.BytesIO(z2)) as zf:
                cand = [n for n in zf.namelist() if n.endswith(".xlsx") and "definition" in n.lower()]
                if not cand:
                    raise HTTPException(422, "filter 产物里没找到 definition 工作簿；请上传 definition_file")
                definition_name, definition_bytes = cand[0], zf.read(cand[0])

        r = c.post(f"{_need('analyze')}/run",
                   files={"step2": ("step2.zip", z2),
                          "definition": (definition_name, definition_bytes)},
                   data={"run_id": run_id})
        d = _check(r, "analyze")
        rec["steps"].append({"step": "analyze", "status": d.get("status"), "reviews": _reviews(d)})
        z3 = _download(c, SERVICES["analyze"], run_id)

        r = c.post(f"{_need('aggregate')}/run", files={"step3": ("step3.zip", z3)},
                   data={"run_id": run_id})
        d = _check(r, "aggregate")
        rec["steps"].append({"step": "aggregate", "status": d.get("status"), "reviews": _reviews(d)})
        z4 = _download(c, SERVICES["aggregate"], run_id)

        r = c.post(f"{_need('report')}/base", files={"step4": ("step4.zip", z4)},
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
        if not report or not log:
            raise HTTPException(422, "report 产物缺少 report_skeleton.md/report.md 或 analysis_log.csv")
        files = {"report": report, "log": log}
        if record:
            files["record"] = record
        r = c.post(f"{_need('report')}/check", files=files, data={"strict": "true"})
        j = r.json()
        rec["check"] = {"passed": j.get("passed"), "strict": True,
                        "output": (j.get("output") or "")[:2000]}

    rec["summaries"] = {s: f"{SERVICES[s]}/runs/{run_id}/summary" for s in
                        ("cleanse", "filter", "analyze", "aggregate", "report") if SERVICES.get(s)}
    rec["final_zip"] = f"{SERVICES['report']}/runs/{run_id}/download"
    rec["verdict"] = "OK" if rec["check"]["passed"] else "NOT DELIVERABLE（看 check.output，多半是决策未签名）"
    LOGS[run_id] = rec
    return rec


@app.get("/", response_class=HTMLResponse)
def portal():
    return PORTAL


@app.get("/health")
def health():
    return {"status": "ok", "configured": {k: bool(v) for k, v in SERVICES.items()}}


@app.get("/runs/{run_id}")
def get_run(run_id: str):
    if run_id not in LOGS:
        raise HTTPException(404, "没有这个 run 的调度记录（本服务重启后记录即清，产物在各步骤服务的 /runs 里）")
    return LOGS[run_id]


@app.post("/run")
def run(keywords: UploadFile, run_id: str = Form(...), period: str = Form(...),
        country: str = Form(...), platform: str = Form(...),
        market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None):
    _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition")
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    return run_pipeline(run_id, keywords.file.read(), keywords.filename, period, country, platform,
                        market, seed,
                        definition.file.read() if definition else None,
                        definition.filename if definition else None)


@app.post("/run_chain")
def run_chain(keywords: UploadFile, run_id: str = Form(...), period: str = Form(...),
              country: str = Form(...), platform: str = Form(...),
              market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
              resume: bool = Form(False), allow_shard: bool = Form(False)):
    _ext_ok(keywords, "keywords"); _ext_ok(definition, "definition")
    if definition and not definition.filename:
        definition = None
    data = {"run_id": run_id, "period": period, "country": country, "platform": platform,
            "resume": str(resume).lower(), "allow_shard": str(allow_shard).lower()}
    files = {"keywords": (keywords.filename, keywords.file.read())}
    if definition:
        files["definition"] = (definition.filename, definition.file.read())
    else:
        data.update({"market": market, "seed": seed})
    with httpx.Client(timeout=TIMEOUT) as c:
        r = c.post(f"{_need('connector')}/run_chain", files=files, data=data)
    if r.status_code != 200:
        raise HTTPException(502, f"connector HTTP {r.status_code}: {r.text[:1200]}")
    rec = {"run_id": run_id, "via": "connector", "result": r.json(),
           "summary": f"{SERVICES['connector']}/runs/{run_id}/summary",
           "final_zip": f"{SERVICES['connector']}/runs/{run_id}/download"}
    LOGS[run_id] = rec
    return rec
