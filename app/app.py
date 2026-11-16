#!/usr/bin/env python3
"""双端 FASTQ 配对修复服务（Flask + SQLite）。

- 网页上传 R1/R2 两份 gzip FASTQ，后台流式配对（原有功能保留）；
- 收件目录接入：只读扫描仪器交付目录，按 JSON 清单把两端文件复制核验后
  才受理并自动建配对任务；同批同清单无论重扫、并发、重启都只对应一个任务，
  已受理批次遇到同批号异清单只报冲突、不重复计算；
- 全部结果文件发布且 SQLite 登记成功后才开放下载；失败不暴露任何部分结果；
- 重启恢复：已开始配对的中断任务按原规则标记失败并清理产物；
  尚未启动的排队任务（含已受理未配对的批次）重启后继续执行；
  收件中断的批次复位为失败可重扫，暂存与未受理残留一律清除，
  已受理副本绝不删除；配对只使用受理副本，源端改删不影响结果。
"""
import os
import shutil
import sqlite3
import threading
import time
import uuid

from flask import (Flask, abort, flash, g, redirect, render_template,
                   request, send_file, url_for)
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.utils import secure_filename

import intake
import pipeline

DATA_DIR = os.path.abspath(os.environ.get(
    "DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")))
JOBS_DIR = os.path.join(DATA_DIR, "jobs")
DB_PATH = os.path.join(DATA_DIR, "app.db")

# 收件目录（只读）与受理库（数据卷内）
INBOX_DIR = os.path.abspath(os.environ.get(
    "INBOX_DIR", os.path.join(DATA_DIR, "..", "inbox")))
INTAKE_DIR = os.path.join(DATA_DIR, "intake")
INTAKE_STAGING = os.path.join(INTAKE_DIR, "staging")   # 复制暂存（未受理）
INTAKE_STORE = os.path.join(INTAKE_DIR, "batches")     # 受理库（已受理副本）
# 复制节流（毫秒/块），用于慢收件场景与测试；默认 0 不节流
INTAKE_COPY_DELAY_MS = int(os.environ.get("INTAKE_COPY_DELAY_MS", "0"))

# 解压后上限（默认 256 MiB，可用环境变量覆盖以便测试）
MAX_DECOMP_BYTES = int(os.environ.get(
    "MAX_DECOMP_BYTES", str(pipeline.DEFAULT_MAX_DECOMP_BYTES)))
# 上传压缩包上限：解压上限 + 2 MiB 余量（不可压缩数据 gzip 后略大于原始）
MAX_UPLOAD_BYTES = int(os.environ.get(
    "MAX_UPLOAD_BYTES", str(MAX_DECOMP_BYTES + 2 * 1024 * 1024)))

OUTPUTS = {
    "paired_r1": "配对 R1（按 R1 原顺序）",
    "paired_r2": "配对 R2（按 R1 原顺序）",
    "unpaired_r1": "缺端 R1（R2 中无配对）",
    "unpaired_r2": "缺端 R2（R1 中无配对）",
}

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = MAX_UPLOAD_BYTES
app.secret_key = os.environ.get("SECRET_KEY", "fastq-pairer-dev-secret")


def now_str():
    return time.strftime("%Y-%m-%d %H:%M:%S")


# ---------------- SQLite 登记库 ----------------

def connect_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=30000")
    return con


def get_db():
    if "db" not in g:
        g.db = connect_db()
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def _init_schema(con):
    con.execute(
        """CREATE TABLE IF NOT EXISTS jobs(
               id TEXT PRIMARY KEY,
               created_at TEXT NOT NULL,
               status TEXT NOT NULL,          -- queued/processing/done/failed
               message TEXT NOT NULL DEFAULT '',
               r1_name TEXT NOT NULL DEFAULT '',
               r2_name TEXT NOT NULL DEFAULT '',
               source TEXT NOT NULL DEFAULT 'upload',  -- upload/inbox
               batch_id TEXT,                 -- source=inbox 时的批次号
               paired INTEGER, r1_only INTEGER, r2_only INTEGER)""")
    # 兼容旧版登记库：缺列则补
    cols = {r[1] for r in con.execute("PRAGMA table_info(jobs)")}
    if "source" not in cols:
        con.execute("ALTER TABLE jobs ADD COLUMN source TEXT NOT NULL DEFAULT 'upload'")
    if "batch_id" not in cols:
        con.execute("ALTER TABLE jobs ADD COLUMN batch_id TEXT")
    con.execute(
        """CREATE TABLE IF NOT EXISTS batches(
               batch_id TEXT PRIMARY KEY,     -- 批次号（来自清单）
               fingerprint TEXT NOT NULL,     -- 受理清单的语义指纹
               status TEXT NOT NULL,          -- copying/accepted/failed
               message TEXT NOT NULL DEFAULT '',
               r1_name TEXT NOT NULL DEFAULT '',
               r2_name TEXT NOT NULL DEFAULT '',
               job_id TEXT,                   -- 受理后关联的配对任务
               conflict_fingerprint TEXT,     -- 最近被拒的异清单指纹
               conflict_at TEXT,
               created_at TEXT NOT NULL,
               updated_at TEXT NOT NULL)""")
    con.commit()


def init_and_recover():
    """建表 + 启动恢复。

    - processing 任务：沿用原失败规则，标记失败并清理其未完成产物；
    - queued 任务（含已受理但尚未启动配对的批次）：重启后继续执行；
    - copying 批次：收件被重启打断，复位为 failed（可重扫），
      其暂存与未受理残留全部清除（不留可运行半批）；
    - 已受理批次的副本绝不删除；登记库之外的孤儿目录一律清除。
    """
    os.makedirs(JOBS_DIR, exist_ok=True)
    os.makedirs(INTAKE_STAGING, exist_ok=True)
    os.makedirs(INTAKE_STORE, exist_ok=True)
    con = connect_db()
    _init_schema(con)

    # 1) 配对任务：已开始的中断 -> 失败（原规则）；未启动的 -> 重新排队执行
    interrupted = [r["id"] for r in con.execute(
        "SELECT id FROM jobs WHERE status='processing'")]
    for jid in interrupted:
        job_dir = os.path.join(JOBS_DIR, jid)
        shutil.rmtree(os.path.join(job_dir, "work"), ignore_errors=True)
        shutil.rmtree(os.path.join(job_dir, "out"), ignore_errors=True)
        con.execute(
            "UPDATE jobs SET status='failed', "
            "message='服务重启导致任务中断，未完成产物已清理' WHERE id=?", (jid,))
    requeue = [r["id"] for r in con.execute(
        "SELECT id FROM jobs WHERE status='queued'")]
    for jid in requeue:  # 防御性清理（queued 任务正常不会有产物）
        job_dir = os.path.join(JOBS_DIR, jid)
        shutil.rmtree(os.path.join(job_dir, "work"), ignore_errors=True)
        shutil.rmtree(os.path.join(job_dir, "out"), ignore_errors=True)

    # 2) 收件：中断的 copying -> failed，可重扫
    n_copying = con.execute(
        "UPDATE batches SET status='failed', "
        "message='服务重启导致收件中断，可重扫', updated_at=? "
        "WHERE status='copying'", (now_str(),)).rowcount
    con.commit()

    # 3) 文件系统清理：孤儿任务目录、全部暂存、未受理的受理库残留
    known_jobs = {r["id"] for r in con.execute("SELECT id FROM jobs")}
    for name in os.listdir(JOBS_DIR):
        if name not in known_jobs:
            shutil.rmtree(os.path.join(JOBS_DIR, name), ignore_errors=True)
    for name in os.listdir(INTAKE_STAGING):
        # 此时没有任何进行中的收件，暂存区一律清空
        shutil.rmtree(os.path.join(INTAKE_STAGING, name), ignore_errors=True)
    accepted = {r["batch_id"] for r in con.execute(
        "SELECT batch_id FROM batches WHERE status='accepted'")}
    for name in os.listdir(INTAKE_STORE):
        if name not in accepted:
            shutil.rmtree(os.path.join(INTAKE_STORE, name), ignore_errors=True)
    con.close()

    if interrupted:
        app.logger.info("已清理 %d 个中断任务", len(interrupted))
    if n_copying:
        app.logger.info("已复位 %d 个中断收件批次", n_copying)
    # 4) 未启动的排队任务重启后继续执行
    for jid in requeue:
        threading.Thread(target=process_job, args=(jid,), daemon=True).start()
    if requeue:
        app.logger.info("已重新排队 %d 个未启动任务", len(requeue))


# ---------------- 后台配对 ----------------

def process_job(jid):
    """后台线程：跑流水线；全部结果发布 + SQLite 登记成功才算完成。"""
    job_dir = os.path.join(JOBS_DIR, jid)
    work = os.path.join(job_dir, "work")
    out = os.path.join(job_dir, "out")
    con = connect_db()
    try:
        row = con.execute(
            "SELECT source, batch_id FROM jobs WHERE id=?", (jid,)).fetchone()
        if row is None:
            return
        if row["source"] == "inbox":
            # 配对只使用受理库中的副本，源端改删不影响结果
            r1 = os.path.join(INTAKE_STORE, row["batch_id"], "r1.fastq.gz")
            r2 = os.path.join(INTAKE_STORE, row["batch_id"], "r2.fastq.gz")
        else:
            r1 = os.path.join(job_dir, "uploads", "r1.fastq.gz")
            r2 = os.path.join(job_dir, "uploads", "r2.fastq.gz")
        if not (os.path.isfile(r1) and os.path.isfile(r2)):
            raise pipeline.PipelineError("输入文件缺失（上传或受理副本不存在）")
        con.execute("UPDATE jobs SET status='processing' WHERE id=?", (jid,))
        con.commit()
        os.makedirs(work, exist_ok=True)
        counts = pipeline.run(r1, r2, work, out, max_bytes=MAX_DECOMP_BYTES)
        # 结果文件已全部落盘，最后登记；若此处失败则走 except 删除结果
        con.execute(
            "UPDATE jobs SET status='done', paired=?, r1_only=?, r2_only=?, "
            "message='' WHERE id=?",
            (counts["paired"], counts["r1_only"], counts["r2_only"], jid))
        con.commit()
    except pipeline.PipelineError as e:
        con.rollback()
        shutil.rmtree(out, ignore_errors=True)  # 失败不暴露部分结果
        con.execute("UPDATE jobs SET status='failed', message=? WHERE id=?",
                    (str(e), jid))
        con.commit()
    except Exception as e:  # 意外错误（含登记失败）：同样清理结果
        con.rollback()
        shutil.rmtree(out, ignore_errors=True)
        con.execute("UPDATE jobs SET status='failed', message=? WHERE id=?",
                    (f"内部错误: {e!r}", jid))
        con.commit()
        app.logger.exception("任务 %s 处理异常", jid)
    finally:
        shutil.rmtree(work, ignore_errors=True)  # 中间产物（索引/记录文件）即清
        con.close()


# ---------------- 收件接入 ----------------

def claim_batch(batch_id, fingerprint, r1_name, r2_name):
    """认领一批的收件权。返回 (claimed, note)：

    claimed=True  —— 调用方获得收件权（行已置 copying），应启动收件线程；
    note="exists"    同批同清单已受理，跳过（幂等，不重复计算）；
    note="conflict"  同批号异清单且已受理，已登记冲突；
    note="busy"      另有线程正在收件（或认领竞争失败），跳过。
    """
    now = now_str()
    con = connect_db()
    try:
        row = con.execute("SELECT * FROM batches WHERE batch_id=?",
                          (batch_id,)).fetchone()
        if row is None:
            try:
                con.execute(
                    "INSERT INTO batches(batch_id, fingerprint, status, "
                    "r1_name, r2_name, created_at, updated_at) "
                    "VALUES (?,?, 'copying',?,?,?,?)",
                    (batch_id, fingerprint, r1_name, r2_name, now, now))
                con.commit()
                return True, ""
            except sqlite3.IntegrityError:  # 并发扫描撞主键：重读后按已有行处理
                con.rollback()
                row = con.execute("SELECT * FROM batches WHERE batch_id=?",
                                  (batch_id,)).fetchone()
        if row["status"] == "accepted":
            if row["fingerprint"] == fingerprint:
                return False, "exists"
            con.execute(
                "UPDATE batches SET conflict_fingerprint=?, conflict_at=?, "
                "updated_at=? WHERE batch_id=?",
                (fingerprint, now, now, batch_id))
            con.commit()
            return False, "conflict"
        if row["status"] == "copying":
            return False, "busy"
        # failed：CAS 夺回收件权（同/异清单均可重试；异清单更新指纹）
        cur = con.execute(
            "UPDATE batches SET status='copying', fingerprint=?, message='', "
            "r1_name=?, r2_name=?, job_id=NULL, conflict_fingerprint=NULL, "
            "conflict_at=NULL, updated_at=? "
            "WHERE batch_id=? AND status='failed'",
            (fingerprint, r1_name, r2_name, now, batch_id))
        con.commit()
        return (cur.rowcount == 1), ("" if cur.rowcount == 1 else "busy")
    finally:
        con.close()


def _mark_intake_failed(batch_id, message):
    con = connect_db()
    try:
        con.execute(
            "UPDATE batches SET status='failed', message=?, updated_at=? "
            "WHERE batch_id=? AND status='copying'",
            (message, now_str(), batch_id))
        con.commit()
    finally:
        con.close()


def intake_worker(batch_dir, raw_manifest, manifest, fingerprint):
    """后台线程：复制核验 -> 发布受理副本 -> 同事务建任务并标记受理 -> 启动配对。"""
    batch_id = manifest["batch_id"]
    stage = os.path.join(INTAKE_STAGING, batch_id)
    final = os.path.join(INTAKE_STORE, batch_id)
    accepted = False
    try:
        intake.intake_batch(batch_dir, raw_manifest, manifest, stage, final,
                            delay_ms=INTAKE_COPY_DELAY_MS)
        # 任务 ID 由批次号+清单指纹派生：同批同清单天然幂等
        jid = f"inbox-{batch_id[:24]}-{fingerprint[:8]}"
        con = connect_db()
        try:
            con.execute(
                "INSERT INTO jobs(id, created_at, status, r1_name, r2_name, "
                "source, batch_id) VALUES (?,?, 'queued',?,?, 'inbox', ?)",
                (jid, now_str(), manifest["r1"]["name"],
                 manifest["r2"]["name"], batch_id))
            cur = con.execute(
                "UPDATE batches SET status='accepted', job_id=?, message='', "
                "updated_at=? WHERE batch_id=? AND status='copying'",
                (jid, now_str(), batch_id))
            if cur.rowcount != 1:
                raise RuntimeError("批次状态在登记期间被并发修改")
            con.commit()  # 建任务与受理标记同一事务：要么都成，要么都回滚
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()
        accepted = True
        threading.Thread(target=process_job, args=(jid,), daemon=True).start()
        app.logger.info("批次 %s 已受理，配对任务 %s", batch_id, jid)
    except intake.IntakeError as e:
        _mark_intake_failed(batch_id, str(e))
        app.logger.info("批次 %s 收件失败: %s", batch_id, e)
    except Exception as e:
        _mark_intake_failed(batch_id, f"内部错误: {e!r}")
        app.logger.exception("批次 %s 收件异常", batch_id)
    finally:
        if not accepted:
            # 未受理：不留可运行半批（暂存与未受理残留全部清除）
            shutil.rmtree(stage, ignore_errors=True)
            shutil.rmtree(final, ignore_errors=True)


# ---------------- 页面与接口 ----------------

@app.route("/")
def index():
    db = get_db()
    jobs = db.execute(
        "SELECT * FROM jobs ORDER BY created_at DESC, id DESC LIMIT 200").fetchall()
    batches = db.execute(
        "SELECT * FROM batches ORDER BY created_at DESC, batch_id DESC "
        "LIMIT 200").fetchall()
    active = (any(j["status"] in ("queued", "processing") for j in jobs)
              or any(b["status"] == "copying" for b in batches))
    return render_template("index.html", jobs=jobs, batches=batches,
                           active=active, inbox_dir=INBOX_DIR,
                           max_mib=MAX_DECOMP_BYTES // (1024 * 1024))


@app.route("/intake/scan", methods=["POST"])
def scan_inbox():
    """只读扫描收件目录；为每个可受理批次启动独立收件线程（慢收件不互相阻塞）。"""
    if not os.path.isdir(INBOX_DIR):
        flash(f"收件目录不存在或不可读: {INBOX_DIR}", "error")
        return redirect(url_for("index") + "#intake")
    try:
        candidates, notices = intake.scan_inbox(INBOX_DIR)
    except intake.IntakeError as e:
        flash(str(e), "error")
        return redirect(url_for("index") + "#intake")
    started = exists = conflict = busy = 0
    for batch_dir, raw, manifest in candidates:
        fp = intake.manifest_fingerprint(manifest)
        claimed, note = claim_batch(manifest["batch_id"], fp,
                                    manifest["r1"]["name"],
                                    manifest["r2"]["name"])
        if claimed:
            started += 1
            threading.Thread(
                target=intake_worker,
                args=(batch_dir, raw, manifest, fp), daemon=True).start()
        elif note == "exists":
            exists += 1
        elif note == "conflict":
            conflict += 1
        else:
            busy += 1
    parts = [f"扫描完成：开始收件 {started} 批"]
    if exists:
        parts.append(f"同批同清单已受理 {exists} 批（未重复建任务）")
    if busy:
        parts.append(f"收件进行中 {busy} 批")
    if conflict:
        parts.append(f"清单冲突 {conflict} 批（已受理批次维持原任务）")
    if notices:
        parts.append(f"跳过 {len(notices)} 个目录")
    flash("；".join(parts) + "。", "error" if conflict else "ok")
    for n in notices[:5]:
        flash(n, "info")
    return redirect(url_for("index") + "#intake")


@app.route("/jobs", methods=["POST"])
def create_job():
    f1 = request.files.get("r1")
    f2 = request.files.get("r2")
    if not f1 or not f1.filename or not f2 or not f2.filename:
        flash("请同时选择 R1 和 R2 两个 gzip FASTQ 文件", "error")
        return redirect(url_for("index"))
    jid = time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:8]
    uploads = os.path.join(JOBS_DIR, jid, "uploads")
    os.makedirs(uploads)
    f1.save(os.path.join(uploads, "r1.fastq.gz"))
    f2.save(os.path.join(uploads, "r2.fastq.gz"))
    db = get_db()
    db.execute(
        "INSERT INTO jobs(id, created_at, status, r1_name, r2_name, source) "
        "VALUES (?,?,?,?,?, 'upload')",
        (jid, now_str(), "queued",
         secure_filename(f1.filename) or "r1.fastq.gz",
         secure_filename(f2.filename) or "r2.fastq.gz"))
    db.commit()
    threading.Thread(target=process_job, args=(jid,), daemon=True).start()
    return redirect(url_for("job_detail", jid=jid))


@app.route("/jobs/<jid>")
def job_detail(jid):
    job = get_db().execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if job is None:
        abort(404)
    return render_template("job.html", job=job, outputs=OUTPUTS,
                           output_files=pipeline.OUTPUT_FILES)


@app.route("/jobs/<jid>/download/<key>")
def download(jid, key):
    if key not in OUTPUTS:
        abort(404)
    job = get_db().execute("SELECT status FROM jobs WHERE id=?", (jid,)).fetchone()
    if job is None:
        abort(404)
    if job["status"] != "done":
        # 未完成/失败任务一律不暴露产物
        abort(409)
    path = os.path.join(JOBS_DIR, jid, "out", pipeline.OUTPUT_FILES[key])
    if not os.path.isfile(path):
        abort(404)
    return send_file(path, mimetype="application/gzip", as_attachment=True,
                     download_name=f"{jid}_{pipeline.OUTPUT_FILES[key]}")


@app.route("/healthz")
def healthz():
    return "ok"


@app.errorhandler(RequestEntityTooLarge)
def too_large(_e):
    flash(f"上传文件超过压缩大小上限（{MAX_UPLOAD_BYTES // (1024 * 1024)} MiB）",
          "error")
    return redirect(url_for("index")), 413


if __name__ == "__main__":
    init_and_recover()
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, threaded=True)
