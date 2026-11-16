#!/usr/bin/env python3
"""生成演示用收件目录（默认输出到 ./inbox）：

  B2026-1101/  正常批次（清单与文件一致）  -> 应受理并自动完成配对
  B2026-1102/  清单列了 R2 但文件缺失      -> 收件失败（缺件），可补齐后重扫
  B2026-1103/  清单 SHA-256 故意写错       -> 收件失败（摘要不符），可修正后重扫
  B2026-1104/  清单不是合法 JSON           -> 扫描时报告无法解析
  B2026-1105/  尚未写入清单                -> 扫描跳过（交付未完成）

每个批次目录中：先写两份 gzip FASTQ，最后才写 manifest.json
（模拟仪器交付顺序：清单最后写入，其存在即代表本批交付完成）。

用法: python3 make_inbox.py [收件目录]   （默认 ./inbox）
"""
import gzip
import hashlib
import json
import os
import random
import sys

N_PAIRED = 120
N_R1_ONLY = 5
N_R2_ONLY = 3
SEQ_LEN = 100


def seq_for(rid):
    r = random.Random("inbox-" + rid)
    return "".join(r.choice("ACGTN") for _ in range(SEQ_LEN))


def qual_for(rid):
    r = random.Random("inbox-q" + rid)
    return "".join(r.choice("IF5<") for _ in range(SEQ_LEN))


def fmt_record(rid, side, style):
    if style == 0:
        header = f"@INST:2:FC:7:2101:{rid}/{side}"
    else:
        header = f"@INST:2:FC:7:2101:{rid} {side}:N:0:GTACGT"
    return f"{header}\n{seq_for(rid)}\n+\n{qual_for(rid)}\n"


def make_pair_texts():
    rng = random.Random(20261116)
    paired = [f"{5000+i}" for i in range(N_PAIRED)]
    r1_only = [f"{8000+i}" for i in range(N_R1_ONLY)]
    r2_only = [f"{8500+i}" for i in range(N_R2_ONLY)]
    r1_order = paired + r1_only
    rng.shuffle(r1_order)
    r2_order = paired + r2_only
    rng.shuffle(r2_order)
    r1 = "".join(fmt_record(rid, 1, i % 2) for i, rid in enumerate(r1_order))
    r2 = "".join(fmt_record(rid, 2, i % 2) for i, rid in enumerate(r2_order))
    return r1, r2


def write_gz(path, text):
    with gzip.open(path, "wt", newline="") as f:
        f.write(text)


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_manifest(bdir, batch_id, r1_name, r2_name, bad_sha=False):
    """最后写入清单；bad_sha=True 时故意写错 R2 摘要。"""
    ent = {}
    for key, name in (("r1", r1_name), ("r2", r2_name)):
        p = os.path.join(bdir, name)
        sha = sha256_of(p)
        if bad_sha and key == "r2":
            sha = "0" * 64
        ent[key] = {"name": name, "bytes": os.path.getsize(p), "sha256": sha}
    manifest = {"batch_id": batch_id, "r1": ent["r1"], "r2": ent["r2"]}
    with open(os.path.join(bdir, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)


def main():
    inbox = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "inbox")
    inbox = os.path.abspath(inbox)
    r1_text, r2_text = make_pair_texts()

    # B2026-1101：正常批次
    d = os.path.join(inbox, "B2026-1101")
    os.makedirs(d, exist_ok=True)
    write_gz(os.path.join(d, "B2026-1101_R1.fastq.gz"), r1_text)
    write_gz(os.path.join(d, "B2026-1101_R2.fastq.gz"), r2_text)
    write_manifest(d, "B2026-1101", "B2026-1101_R1.fastq.gz", "B2026-1101_R2.fastq.gz")

    # B2026-1102：清单列了 R2 但文件缺失（先写清单引用的 R1，再写清单）
    d = os.path.join(inbox, "B2026-1102")
    os.makedirs(d, exist_ok=True)
    write_gz(os.path.join(d, "B2026-1102_R1.fastq.gz"), r1_text)
    write_gz(os.path.join(d, "B2026-1102_R2.fastq.gz"), r2_text)
    write_manifest(d, "B2026-1102", "B2026-1102_R1.fastq.gz", "B2026-1102_R2.fastq.gz")
    os.unlink(os.path.join(d, "B2026-1102_R2.fastq.gz"))  # 模拟交付缺件

    # B2026-1103：清单 SHA-256 故意写错
    d = os.path.join(inbox, "B2026-1103")
    os.makedirs(d, exist_ok=True)
    write_gz(os.path.join(d, "B2026-1103_R1.fastq.gz"), r1_text)
    write_gz(os.path.join(d, "B2026-1103_R2.fastq.gz"), r2_text)
    write_manifest(d, "B2026-1103", "B2026-1103_R1.fastq.gz", "B2026-1103_R2.fastq.gz",
                   bad_sha=True)

    # B2026-1104：清单不是合法 JSON
    d = os.path.join(inbox, "B2026-1104")
    os.makedirs(d, exist_ok=True)
    write_gz(os.path.join(d, "B2026-1104_R1.fastq.gz"), r1_text)
    write_gz(os.path.join(d, "B2026-1104_R2.fastq.gz"), r2_text)
    with open(os.path.join(d, "manifest.json"), "w") as f:
        f.write("{ 这不是合法 JSON")

    # B2026-1105：尚未写入清单（交付未完成）
    d = os.path.join(inbox, "B2026-1105")
    os.makedirs(d, exist_ok=True)
    write_gz(os.path.join(d, "B2026-1105_R1.fastq.gz"), r1_text)

    print(f"演示收件目录已生成: {inbox}")
    print(f"  B2026-1101 正常批次（paired={N_PAIRED} r1_only={N_R1_ONLY} "
          f"r2_only={N_R2_ONLY}）")
    print("  B2026-1102 缺 R2 文件 / B2026-1103 摘要错误 / "
          "B2026-1104 清单非法 / B2026-1105 无清单")


if __name__ == "__main__":
    main()
