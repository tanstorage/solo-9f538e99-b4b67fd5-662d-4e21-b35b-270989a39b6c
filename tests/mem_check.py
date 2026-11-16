#!/usr/bin/env python3
"""内存验证：慢收件 + 配对 + 上传并发时，服务进程 RSS 峰值应远低于 128 MiB。"""
import os
import shutil
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from selftest_intake import big_pair_files, write_manifest  # noqa: E402

ROOT = "/tmp/mem-test"
DATA = os.path.join(ROOT, "data")
INBOX = os.path.join(ROOT, "inbox")
PORT = 18233

shutil.rmtree(ROOT, ignore_errors=True)
os.makedirs(os.path.join(INBOX, "BIG"))
big_pair_files(os.path.join(INBOX, "BIG"), "BIG_R1.fastq.gz", "BIG_R2.fastq.gz",
               n=100_000, seed=11)
write_manifest(os.path.join(INBOX, "BIG"), "BIG", "BIG_R1.fastq.gz",
               "BIG_R2.fastq.gz")
print("大批次就绪（100k 对）")

env = dict(os.environ, DATA_DIR=DATA, INBOX_DIR=INBOX, PORT=str(PORT),
           INTAKE_COPY_DELAY_MS="200")
proc = subprocess.Popen([sys.executable, "app/app.py"], cwd="/workspace",
                        env=env, stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL)
try:
    for _ in range(60):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{PORT}/healthz", timeout=1)
            break
        except Exception:
            time.sleep(0.25)
    # 慢收件 + 并发上传
    urllib.request.urlopen(f"http://127.0.0.1:{PORT}/intake/scan", data=b"",
                           timeout=10).read()
    up = subprocess.Popen(
        ["curl", "-s", "-F", "r1=@/workspace/samples/normal_r1.fastq.gz",
         "-F", "r2=@/workspace/samples/normal_r2.fastq.gz",
         f"http://127.0.0.1:{PORT}/jobs", "-o", "/dev/null"])
    peak = 0
    t0 = time.time()
    while time.time() - t0 < 25:
        try:
            with open(f"/proc/{proc.pid}/status") as f:
                for line in f:
                    if line.startswith("VmRSS"):
                        peak = max(peak, int(line.split()[1]))
        except FileNotFoundError:
            break
        time.sleep(0.1)
    up.wait()
    # 等所有任务结束
    import sqlite3
    deadline = time.time() + 60
    while time.time() < deadline:
        con = sqlite3.connect(os.path.join(DATA, "app.db"))
        rows = con.execute("SELECT status FROM jobs").fetchall()
        con.close()
        if rows and all(s in ("done", "failed") for (s,) in rows):
            break
        time.sleep(0.5)
    con = sqlite3.connect(os.path.join(DATA, "app.db"))
    print("jobs:", con.execute(
        "SELECT id, status, paired FROM jobs").fetchall())
    print("batches:", con.execute(
        "SELECT batch_id, status FROM batches").fetchall())
    con.close()
    print(f"峰值 RSS: {peak / 1024:.1f} MiB（限制 128 MiB）")
    assert peak < 100 * 1024, "RSS 超过 100 MiB"
    print("内存验证通过")
finally:
    proc.terminate()
    proc.wait(timeout=10)
