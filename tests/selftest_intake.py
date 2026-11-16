#!/usr/bin/env python3
"""收件接入端到端自测（真实 app 子进程 + HTTP 驱动，不 mock）。

覆盖：
  A. 正常收件 -> 复制核验 -> 受理 -> 自动配对 -> 结果下载（独立校验器复核）
  B. 缺件 / 摘要不符 / 清单非法 / 无清单目录 -> 不建任务，可修正重扫
  C. 同批同清单：重扫、并发扫描、重启均只对应一个任务
  D. 复制期间清单变化 -> 放弃受理，可重扫
  E. 已受理批次遇同批号异清单 -> 报冲突，不重复计算
  F. 源端改删不影响已受理结果（配对用受理副本）
  G. 慢收件不阻塞其他批次收件、配对与网页上传
  H. 重启恢复：已受理未启动 -> 继续执行；已开始配对 -> 原失败规则；
     收件中断 -> 复位可重扫；不留可运行半批；不误删已受理副本
  I. 网页上传功能保留

用法: python3 tests/selftest_intake.py
"""
import gzip
import hashlib
import http.cookiejar
import json
import os
import random
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP = os.path.join(REPO, "app", "app.py")
VERIFY = os.path.join(REPO, "tests", "verify_pairing.py")
SAMPLES = os.path.join(REPO, "samples")

FAILS = []

# 带 cookie 的 opener：模拟浏览器会话（flash 消息经 session cookie 传递）
_OPENER = urllib.request.build_opener(
    urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def check(name, cond, extra=""):
    print(("PASS  " if cond else "FAIL  ") + name)
    if extra and not cond:
        print("       " + extra)
    if not cond:
        FAILS.append(name)


# ---------------- 基础工具 ----------------

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def http(url, data=None, headers=None, method=None):
    req = urllib.request.Request(url, data=data, headers=headers or {},
                                 method=method)
    try:
        with _OPENER.open(req, timeout=30) as r:
            return r.status, r.read(), r.geturl()
    except urllib.error.HTTPError as e:
        return e.code, e.read(), url


def post_scan(port):
    st, body, _ = http(f"http://127.0.0.1:{port}/intake/scan", data=b"")
    return st, body.decode("utf-8", "replace")


def upload_pair(port, r1_path, r2_path):
    boundary = "----selftest-boundary-7d1a9f3c"

    def field(name, path):
        return (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; "
                f"filename=\"{os.path.basename(path)}\"\r\n"
                f"Content-Type: application/gzip\r\n\r\n").encode() \
            + open(path, "rb").read() + b"\r\n"

    body = field("r1", r1_path) + field("r2", r2_path) \
        + f"--{boundary}--\r\n".encode()
    st, _, url = http(f"http://127.0.0.1:{port}/jobs", data=body, headers={
        "Content-Type": f"multipart/form-data; boundary={boundary}"})
    return st, url.rsplit("/", 1)[-1]


def start_app(data, inbox, port, delay_ms=0):
    os.makedirs(data, exist_ok=True)
    log = open(os.path.join(data, "app.log"), "ab")
    env = dict(os.environ, DATA_DIR=data, INBOX_DIR=inbox, PORT=str(port),
               INTAKE_COPY_DELAY_MS=str(delay_ms), PYTHONUNBUFFERED="1")
    proc = subprocess.Popen([sys.executable, APP], stdout=log, stderr=log, env=env)
    t0 = time.time()
    while time.time() - t0 < 20:
        if proc.poll() is not None:
            raise RuntimeError("app 启动失败，日志：\n"
                               + open(os.path.join(data, "app.log")).read()[-2000:])
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/healthz", timeout=2) as r:
                if r.status == 200:
                    return proc
        except Exception:
            time.sleep(0.15)
    proc.kill()
    raise RuntimeError("app healthz 超时")


def stop_app(proc, kill=False):
    if kill:
        proc.kill()
    else:
        proc.terminate()
    proc.wait(timeout=15)


def db(data, sql, args=()):
    con = sqlite3.connect(os.path.join(data, "app.db"))
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def wait_cond(desc, fn, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v
        time.sleep(0.1)
    raise AssertionError("超时: " + desc)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ---------------- 样本生成 ----------------

def small_pair_texts(n_paired=120, n_r1=5, n_r2=3, seed=1):
    rng = random.Random(seed)
    paired = [f"P{i}" for i in range(n_paired)]
    r1o = [f"A{i}" for i in range(n_r1)]
    r2o = [f"B{i}" for i in range(n_r2)]

    def rec(rid, side):
        r = random.Random("s" + rid)
        seq = "".join(r.choice("ACGT") for _ in range(100))
        return f"@T:{rid}/{side}\n{seq}\n+\n{'I' * 100}\n"

    o1 = paired + r1o
    rng.shuffle(o1)
    o2 = paired + r2o
    rng.shuffle(o2)
    return "".join(rec(i, 1) for i in o1), "".join(rec(i, 2) for i in o2)


_BASES = bytes.maketrans(bytes(range(256)), b"ACGT" * 64)


def big_pair_files(d, n1, n2, n=100_000, seed=7):
    """生成 gz 约 2.8 MiB 一端的有效双端样例（用于慢收件/中断测试）。"""
    rng = random.Random(seed)
    pool = os.urandom(n * 100).translate(_BASES)
    qual = b"I" * 100
    ids = list(range(n))

    def build(order, side, path):
        parts = []
        for rid in order:
            parts.append(b"@BIG:%d/%d\n%s\n+\n%s\n"
                         % (rid, side, pool[rid * 100:rid * 100 + 100], qual))
        with gzip.open(path, "wb", compresslevel=6) as f:
            f.write(b"".join(parts))

    o1 = ids[:]
    rng.shuffle(o1)
    o2 = ids[:]
    rng.shuffle(o2)
    build(o1, 1, os.path.join(d, n1))
    build(o2, 2, os.path.join(d, n2))


def write_gz_text(path, text):
    with gzip.open(path, "wt", newline="") as f:
        f.write(text)


def write_manifest(bdir, batch_id, n1, n2, bad_sha=False, compact=False):
    ent = {}
    for key, name in (("r1", n1), ("r2", n2)):
        p = os.path.join(bdir, name)
        ent[key] = {"name": name, "bytes": os.path.getsize(p),
                    "sha256": sha256_file(p)}
    if bad_sha:
        ent["r2"]["sha256"] = "0" * 64
    m = {"batch_id": batch_id, "r1": ent["r1"], "r2": ent["r2"]}
    with open(os.path.join(bdir, "manifest.json"), "w", encoding="utf-8") as f:
        if compact:
            json.dump(m, f, sort_keys=True, separators=(",", ":"))
        else:
            json.dump(m, f, ensure_ascii=False, indent=2)


def make_batch(inbox, batch_id, r1_text, r2_text, **kw):
    d = os.path.join(inbox, batch_id)
    os.makedirs(d, exist_ok=True)
    n1, n2 = f"{batch_id}_R1.fastq.gz", f"{batch_id}_R2.fastq.gz"
    write_gz_text(os.path.join(d, n1), r1_text)
    write_gz_text(os.path.join(d, n2), r2_text)
    write_manifest(d, batch_id, n1, n2, **kw)
    return d


def download(port, jid, key, dest):
    st, body, _ = http(f"http://127.0.0.1:{port}/jobs/{jid}/download/{key}")
    if st != 200:
        return st
    with open(dest, "wb") as f:
        f.write(body)
    return st


def verify_outputs(r1, r2, outdir):
    r = subprocess.run(
        [sys.executable, VERIFY, r1, r2,
         os.path.join(outdir, "paired_R1.fastq.gz"),
         os.path.join(outdir, "paired_R2.fastq.gz"),
         os.path.join(outdir, "unpaired_R1.fastq.gz"),
         os.path.join(outdir, "unpaired_R2.fastq.gz")],
        capture_output=True, text=True)
    return r.returncode == 0, r.stdout + r.stderr


def job_of(data, batch_id):
    rows = db(data, "SELECT * FROM jobs WHERE batch_id=?", (batch_id,))
    return rows


# ---------------- Phase A：基本收件 / 幂等 / 冲突 / 源端独立 / 上传保留 ----------------

def phase_a():
    print("\n== Phase A: 正常收件、幂等重扫、并发、冲突、源端独立、上传保留 ==")
    root = tempfile.mkdtemp(prefix="selftest-a-")
    data, inbox = os.path.join(root, "data"), os.path.join(root, "inbox")
    os.makedirs(inbox)
    r1t, r2t = small_pair_texts()
    make_batch(inbox, "B001", r1t, r2t)                       # 正常
    d = make_batch(inbox, "B003", r1t, r2t)                   # 缺件
    os.unlink(os.path.join(d, "B003_R2.fastq.gz"))
    make_batch(inbox, "B004", r1t, r2t, bad_sha=True)         # 摘要不符
    d = os.path.join(inbox, "B0JSON")                          # 清单非法
    os.makedirs(d)
    with open(os.path.join(d, "manifest.json"), "w") as f:
        f.write("{ not json")
    os.makedirs(os.path.join(inbox, "B0NOM"))                  # 无清单目录

    port = free_port()
    proc = start_app(data, inbox, port)
    try:
        st, page = post_scan(port)
        check("A1 扫描请求成功", st == 200)
        check("A2 扫描摘要提示开始收件 3 批", "开始收件 3 批" in page, page[-500:])
        check("A3 跳过提示（无清单/非法清单）", "跳过 2 个目录" in page)

        # B001 受理 + 自动配对完成
        wait_cond("B001 accepted", lambda: db(
            data, "SELECT 1 x FROM batches WHERE batch_id='B001' "
                  "AND status='accepted'"))
        job = wait_cond("B001 job done", lambda: db(
            data, "SELECT * FROM jobs WHERE batch_id='B001' AND status='done'"))
        job = job[0]
        check("A4 B001 已受理并自动配对完成", True)
        check("A5 任务来源为收件批次",
              job["source"] == "inbox" and job["batch_id"] == "B001")
        check("A6 配对计数正确",
              (job["paired"], job["r1_only"], job["r2_only"]) == (120, 5, 3),
              f"paired={job['paired']} r1={job['r1_only']} r2={job['r2_only']}")

        # 下载四个结果并用独立校验器复核
        outdir = os.path.join(root, "dl")
        os.makedirs(outdir)
        names = {"paired_r1": "paired_R1.fastq.gz", "paired_r2": "paired_R2.fastq.gz",
                 "unpaired_r1": "unpaired_R1.fastq.gz",
                 "unpaired_r2": "unpaired_R2.fastq.gz"}
        sts = [download(port, job["id"], k, os.path.join(outdir, v))
               for k, v in names.items()]
        check("A7 四个结果均可下载", all(s == 200 for s in sts), str(sts))
        ok, log = verify_outputs(os.path.join(inbox, "B001", "B001_R1.fastq.gz"),
                                 os.path.join(inbox, "B001", "B001_R2.fastq.gz"),
                                 outdir)
        check("A8 独立校验器复核输出逐字节正确", ok, log)

        # 失败批次：缺件 / 摘要不符；非法清单与无清单目录不产生任何记录
        wait_cond("B003 failed", lambda: db(
            data, "SELECT 1 x FROM batches WHERE batch_id='B003' "
                  "AND status='failed'"))
        wait_cond("B004 failed", lambda: db(
            data, "SELECT 1 x FROM batches WHERE batch_id='B004' "
                  "AND status='failed'"))
        b3 = db(data, "SELECT message FROM batches WHERE batch_id='B003'")[0]
        b4 = db(data, "SELECT message FROM batches WHERE batch_id='B004'")[0]
        check("A9 缺件批次失败且提示缺件", "缺件" in b3["message"], b3["message"])
        check("A10 摘要不符批次失败且提示摘要", "摘要" in b4["message"],
              b4["message"])
        check("A11 失败批次未建任务",
              not job_of(data, "B003") and not job_of(data, "B004"))
        check("A12 非法清单/无清单目录不产生批次记录",
              not db(data, "SELECT 1 x FROM batches WHERE batch_id IN "
                           "('B0JSON','B0NOM')"))
        check("A13 暂存区无残留、受理库仅含 B001",
              os.listdir(os.path.join(data, "intake", "staging")) == []
              and os.listdir(os.path.join(data, "intake", "batches")) == ["B001"])

        # 幂等重扫
        n0 = db(data, "SELECT COUNT(*) c FROM jobs")[0]["c"]
        st, page = post_scan(port)
        check("A14 重扫不重复建任务",
              db(data, "SELECT COUNT(*) c FROM jobs")[0]["c"] == n0
              and "已受理 1 批" in page, page[-300:])

        # 并发扫描：同批同清单只对应一个任务
        make_batch(inbox, "B002", *small_pair_texts(seed=2))
        errs = []

        def one_scan():
            try:
                post_scan(port)
            except Exception as e:
                errs.append(e)

        ths = [threading.Thread(target=one_scan) for _ in range(8)]
        for t in ths:
            t.start()
        for t in ths:
            t.join()
        wait_cond("B002 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B002' AND status='done'"),
            timeout=30)
        check("A15 并发扫描无异常", not errs, str(errs))
        check("A16 并发下同批同清单只有一个任务",
              len(job_of(data, "B002")) == 1
              and len(db(data, "SELECT 1 x FROM batches WHERE batch_id='B002'")) == 1)

        # 修正后重扫：B004 修正清单 -> 受理成功
        write_manifest(os.path.join(inbox, "B004"), "B004",
                       "B004_R1.fastq.gz", "B004_R2.fastq.gz")
        post_scan(port)
        wait_cond("B004 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B004' AND status='done'"),
            timeout=30)
        check("A17 失败批次修正清单后可重扫受理", True)

        # 冲突：已受理的 B001 换异清单
        write_manifest(os.path.join(inbox, "B001"), "B001",
                       "B001_R1.fastq.gz", "B001_R2.fastq.gz", bad_sha=True)
        st, page = post_scan(port)
        row = db(data, "SELECT * FROM batches WHERE batch_id='B001'")[0]
        check("A18 同批异清单报冲突且维持原受理",
              row["status"] == "accepted"
              and row["conflict_fingerprint"] is not None
              and "清单冲突 1 批" in page, page[-300:])
        check("A19 冲突不重复建任务", len(job_of(data, "B001")) == 1)
        _, page_b, _ = http(f"http://127.0.0.1:{port}/")
        check("A20 首页展示冲突标记", "清单冲突" in page_b.decode("utf-8", "replace"))

        # 源端改删不影响已受理结果
        sha_before = {k: sha256_file(os.path.join(outdir, v))
                      for k, v in names.items()}
        shutil.rmtree(os.path.join(inbox, "B001"))
        outdir2 = os.path.join(root, "dl2")
        os.makedirs(outdir2)
        sts = [download(port, job["id"], k, os.path.join(outdir2, v))
               for k, v in names.items()]
        sha_after = {k: sha256_file(os.path.join(outdir2, v))
                     for k, v in names.items()}
        check("A21 源端删除后结果不变（配对用受理副本）",
              all(s == 200 for s in sts) and sha_before == sha_after)

        # 网页上传保留
        st, jid = upload_pair(port, os.path.join(SAMPLES, "normal_r1.fastq.gz"),
                              os.path.join(SAMPLES, "normal_r2.fastq.gz"))
        wait_cond("upload done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE id=? AND status='done'", (jid,)),
            timeout=30)
        uj = db(data, "SELECT * FROM jobs WHERE id=?", (jid,))[0]
        check("A22 网页上传功能保留",
              uj["source"] == "upload"
              and (uj["paired"], uj["r1_only"], uj["r2_only"]) == (240, 16, 8))
        check("A23 任务总数符合预期（无重复计算）",
              db(data, "SELECT COUNT(*) c FROM jobs")[0]["c"] == 4)
    finally:
        stop_app(proc)
    shutil.rmtree(root, ignore_errors=True)


# ---------------- Phase B：慢收件不阻塞 / 清单变化 / 真实崩溃恢复 ----------------

def phase_b():
    print("\n== Phase B: 慢收件不阻塞、复制期清单变化、崩溃后重扫 ==")
    root = tempfile.mkdtemp(prefix="selftest-b-")
    data, inbox = os.path.join(root, "data"), os.path.join(root, "inbox")
    os.makedirs(inbox)
    print("  生成大样本（约 100k 对/批，共 3 批）...")
    for bid, seed in (("B008", 7), ("B005", 8), ("B006", 9)):
        d = os.path.join(inbox, bid)
        os.makedirs(d)
        big_pair_files(d, f"{bid}_R1.fastq.gz", f"{bid}_R2.fastq.gz", seed=seed)
        write_manifest(d, bid, f"{bid}_R1.fastq.gz", f"{bid}_R2.fastq.gz")
    # B005/B006 先移出收件目录，按需放入
    for bid in ("B005", "B006"):
        shutil.move(os.path.join(inbox, bid), os.path.join(root, bid))
    r1t, r2t = small_pair_texts(seed=3)
    make_batch(inbox, "B009", r1t, r2t)

    port = free_port()
    proc = start_app(data, inbox, port, delay_ms=400)  # 慢收件：每块 400ms
    try:
        st, page = post_scan(port)
        check("B1 慢批次与小批次同时被发现", "开始收件 2 批" in page, page[-300:])
        # 小批次 B009 收件+配对完成时，慢批次 B008 应仍在收件
        wait_cond("B009 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B009' AND status='done'"),
            timeout=30)
        b8 = db(data, "SELECT status FROM batches WHERE batch_id='B008'")[0]
        check("B2 慢收件不阻塞其他批次收件与配对", b8["status"] == "copying",
              f"B008={b8['status']}")
        # 慢收件期间网页上传也能完成配对
        st, jid = upload_pair(port, os.path.join(SAMPLES, "normal_r1.fastq.gz"),
                              os.path.join(SAMPLES, "normal_r2.fastq.gz"))
        wait_cond("upload done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE id=? AND status='done'", (jid,)),
            timeout=30)
        b8 = db(data, "SELECT status FROM batches WHERE batch_id='B008'")[0]
        check("B3 慢收件不阻塞网页上传配对", b8["status"] == "copying",
              f"B008={b8['status']}")
        wait_cond("B008 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B008' AND status='done'"),
            timeout=120)
        cnt = db(data, "SELECT paired FROM jobs WHERE batch_id='B008'")[0]
        check("B4 慢批次最终完成且计数正确", cnt["paired"] == 100_000,
              f"paired={cnt['paired']}")

        # 复制期间清单变化 -> 放弃受理
        shutil.move(os.path.join(root, "B005"), os.path.join(inbox, "B005"))
        post_scan(port)
        time.sleep(0.7)  # 复制进行中（每端约 1.2s+）
        write_manifest(os.path.join(inbox, "B005"), "B005",
                       "B005_R1.fastq.gz", "B005_R2.fastq.gz", compact=True)
        wait_cond("B005 failed", lambda: db(
            data, "SELECT 1 x FROM batches WHERE batch_id='B005' "
                  "AND status='failed'"), timeout=30)
        msg = db(data, "SELECT message FROM batches WHERE batch_id='B005'")[0]
        check("B5 复制期间清单变化则不建任务",
              "清单" in msg["message"] and not job_of(data, "B005"),
              msg["message"])
        check("B6 清单变化后无暂存残留",
              os.listdir(os.path.join(data, "intake", "staging")) == [])
        post_scan(port)  # 清单已稳定，可重扫
        wait_cond("B005 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B005' AND status='done'"),
            timeout=120)
        check("B7 清单稳定后重扫可受理", len(job_of(data, "B005")) == 1)

        # 真实崩溃：复制中 kill -9 -> 重启复位 -> 可重扫
        shutil.move(os.path.join(root, "B006"), os.path.join(inbox, "B006"))
        post_scan(port)
        wait_cond("B006 copying", lambda: db(
            data, "SELECT 1 x FROM batches WHERE batch_id='B006' "
                  "AND status='copying'"), timeout=30)
        stop_app(proc, kill=True)
        proc = start_app(data, inbox, port)  # 重启（不再节流）
        row = db(data, "SELECT * FROM batches WHERE batch_id='B006'")[0]
        check("B8 收件中断重启后复位为失败可重扫",
              row["status"] == "failed" and "重启" in row["message"],
              f"{row['status']} {row['message']}")
        check("B9 重启后不留可运行半批",
              os.listdir(os.path.join(data, "intake", "staging")) == []
              and "B006" not in os.listdir(os.path.join(data, "intake", "batches")))
        post_scan(port)
        wait_cond("B006 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE batch_id='B006' AND status='done'"),
            timeout=120)
        check("B10 中断批次重扫后受理且仅一个任务",
              len(job_of(data, "B006")) == 1)
    finally:
        stop_app(proc)
    shutil.rmtree(root, ignore_errors=True)


# ---------------- Phase C：重启恢复规则（手工构造崩溃现场） ----------------

def phase_c():
    print("\n== Phase C: 重启恢复（未启动续跑 / 原失败规则 / 不误删已受理） ==")
    root = tempfile.mkdtemp(prefix="selftest-c-")
    data, inbox = os.path.join(root, "data"), os.path.join(root, "inbox")
    os.makedirs(inbox)
    port = free_port()
    proc = start_app(data, inbox, port)  # 第一次启动：建库建目录
    stop_app(proc)

    now = "2026-11-16 12:00:00"
    con = sqlite3.connect(os.path.join(data, "app.db"))
    con.row_factory = sqlite3.Row
    # 1) 已受理但尚未启动配对的批次 B007（受理副本 + accepted + queued 任务）
    store = os.path.join(data, "intake", "batches", "B007")
    os.makedirs(store)
    r1t, r2t = small_pair_texts(n_paired=10, n_r1=2, n_r2=1, seed=5)
    write_gz_text(os.path.join(store, "r1.fastq.gz"), r1t)
    write_gz_text(os.path.join(store, "r2.fastq.gz"), r2t)
    con.execute(
        "INSERT INTO batches(batch_id, fingerprint, status, message, r1_name, "
        "r2_name, job_id, conflict_fingerprint, conflict_at, created_at, "
        "updated_at) VALUES ('B007',?,?,?,?,?,?,?,?,?,?)",
        ("f" * 64, "accepted", "", "b7_R1.fastq.gz", "b7_R2.fastq.gz",
         "inbox-B007-fixture01", None, None, now, now))
    con.execute(
        "INSERT INTO jobs(id, created_at, status, message, r1_name, r2_name, "
        "source, batch_id) VALUES ('inbox-B007-fixture01',?,?,?,?,?,'inbox',"
        "'B007')", (now, "queued", "", "b7_R1.fastq.gz", "b7_R2.fastq.gz"))
    # 2) 已开始配对的中断任务（processing + 残留产物）-> 原失败规则
    jdir = os.path.join(data, "jobs", "job-old-processing")
    os.makedirs(os.path.join(jdir, "work"))
    os.makedirs(os.path.join(jdir, "out"))
    open(os.path.join(jdir, "work", "junk"), "w").write("x")
    open(os.path.join(jdir, "out", "junk.gz"), "w").write("x")
    con.execute(
        "INSERT INTO jobs(id, created_at, status, message, r1_name, r2_name, "
        "source) VALUES ('job-old-processing',?,?,?,?,?,'upload')",
        (now, "processing", "", "a.gz", "b.gz"))
    # 3) 排队中的上传任务（未启动）-> 重启后应继续执行
    up = os.path.join(data, "jobs", "job-old-queued", "uploads")
    os.makedirs(up)
    write_gz_text(os.path.join(up, "r1.fastq.gz"), r1t)
    write_gz_text(os.path.join(up, "r2.fastq.gz"), r2t)
    con.execute(
        "INSERT INTO jobs(id, created_at, status, message, r1_name, r2_name, "
        "source) VALUES ('job-old-queued',?,?,?,?,?,'upload')",
        (now, "queued", "", "a.gz", "b.gz"))
    # 4) 收件中断的批次（copying + 暂存与受理库半成品）
    os.makedirs(os.path.join(data, "intake", "staging", "B0CRASH"))
    open(os.path.join(data, "intake", "staging", "B0CRASH",
                      "r1.fastq.gz.tmp"), "w").write("half")
    os.makedirs(os.path.join(data, "intake", "batches", "B0CRASH"))
    open(os.path.join(data, "intake", "batches", "B0CRASH",
                      "r1.fastq.gz"), "w").write("half")
    con.execute(
        "INSERT INTO batches(batch_id, fingerprint, status, message, r1_name, "
        "r2_name, job_id, conflict_fingerprint, conflict_at, created_at, "
        "updated_at) VALUES ('B0CRASH',?,?,?,?,?,?,?,?,?,?)",
        ("e" * 64, "copying", "", "c_R1.fastq.gz", "c_R2.fastq.gz",
         None, None, None, now, now))
    # 5) 孤儿任务目录
    os.makedirs(os.path.join(data, "jobs", "orphan-junk"))
    con.commit()
    con.close()

    proc = start_app(data, inbox, port)  # 第二次启动：触发恢复
    try:
        wait_cond("B007 done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE id='inbox-B007-fixture01' "
                  "AND status='done'"), timeout=30)
        check("C1 已受理未启动批次重启后仍执行", True)
        outdir = os.path.join(root, "dl")
        os.makedirs(outdir)
        names = {"paired_r1": "paired_R1.fastq.gz",
                 "paired_r2": "paired_R2.fastq.gz",
                 "unpaired_r1": "unpaired_R1.fastq.gz",
                 "unpaired_r2": "unpaired_R2.fastq.gz"}
        sts = [download(port, "inbox-B007-fixture01", k, os.path.join(outdir, v))
               for k, v in names.items()]
        ok, log = verify_outputs(os.path.join(store, "r1.fastq.gz"),
                                 os.path.join(store, "r2.fastq.gz"), outdir)
        check("C2 续跑结果可下载且逐字节正确",
              all(s == 200 for s in sts) and ok, log)
        wait_cond("old queued done", lambda: db(
            data, "SELECT 1 x FROM jobs WHERE id='job-old-queued' "
                  "AND status='done'"), timeout=30)
        check("C3 排队中的上传任务重启后继续执行", True)
        row = db(data, "SELECT * FROM jobs WHERE id='job-old-processing'")[0]
        check("C4 已开始配对的中断任务沿用原失败规则",
              row["status"] == "failed" and "重启" in row["message"]
              and not os.path.exists(os.path.join(jdir, "work"))
              and not os.path.exists(os.path.join(jdir, "out")))
        row = db(data, "SELECT * FROM batches WHERE batch_id='B0CRASH'")[0]
        check("C5 收件中断批次复位为失败可重扫",
              row["status"] == "failed" and "重启" in row["message"])
        check("C6 不留可运行半批（暂存与未受理残留清除）",
              not os.path.exists(os.path.join(data, "intake", "staging",
                                              "B0CRASH"))
              and not os.path.exists(os.path.join(data, "intake", "batches",
                                                  "B0CRASH")))
        check("C7 不误删已受理副本",
              os.path.isfile(os.path.join(store, "r1.fastq.gz"))
              and os.path.isfile(os.path.join(store, "r2.fastq.gz")))
        check("C8 孤儿任务目录已清除",
              not os.path.exists(os.path.join(data, "jobs", "orphan-junk")))
        n0 = db(data, "SELECT COUNT(*) c FROM jobs")[0]["c"]
        post_scan(port)
        check("C9 重启后重扫不重复建任务",
              db(data, "SELECT COUNT(*) c FROM jobs")[0]["c"] == n0)
    finally:
        stop_app(proc)
    shutil.rmtree(root, ignore_errors=True)


def main():
    t0 = time.time()
    phase_a()
    phase_b()
    phase_c()
    print(f"\n耗时 {time.time() - t0:.1f}s")
    if FAILS:
        print(f"失败 {len(FAILS)} 项: {FAILS}")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    main()
