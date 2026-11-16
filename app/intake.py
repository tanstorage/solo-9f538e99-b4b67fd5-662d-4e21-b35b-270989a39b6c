#!/usr/bin/env python3
"""收件目录接入：清单解析、流式复制核验、原子发布（纯标准库，不依赖 Flask）。

收件目录布局（服务只读，绝不写入）：

    INBOX_DIR/<批次目录>/manifest.json   # 仪器最后写入的 JSON 清单
    INBOX_DIR/<批次目录>/<R1 文件名>
    INBOX_DIR/<批次目录>/<R2 文件名>

清单格式（字节数与 SHA-256 针对 gzip 文件本身）：

    {"batch_id": "B2026-1101",
     "r1": {"name": "a_R1.fastq.gz", "bytes": 1234, "sha256": "<64 位十六进制>"},
     "r2": {"name": "a_R2.fastq.gz", "bytes": 5678, "sha256": "<64 位十六进制>"}}

受理步骤（与 app.py 的登记配合）：

  1. 逐块复制 R1/R2 到暂存区，边复制边算 SHA-256，核对字节数与摘要；
  2. 复制完成后重读清单，与扫描时读到的字节完全一致才继续
     （复制期间清单被改写则整批放弃，可修正后重扫）；
  3. 暂存文件 rename 进受理库（同一数据卷，原子），并 fsync；
  4. 调用方在同一 SQLite 事务内建配对任务并把批次标记为已受理。

任何一步失败都抛 IntakeError，此时暂存区被清空、受理库中不会有该批次的
半成品；已受理批次的副本绝不在本模块被删除。
"""
import hashlib
import json
import os
import shutil
import time

MANIFEST_NAME = "manifest.json"
MAX_MANIFEST_BYTES = 4 * 1024 * 1024   # 清单大小保护上限
COPY_CHUNK = 1024 * 1024               # 复制块 1 MiB，内存占用恒定

_BATCH_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")
_HEX = frozenset("0123456789abcdef")


class IntakeError(Exception):
    """收件数据或清单问题导致的可预期失败（信息可直接展示给用户）。"""


def _valid_name(name):
    return (isinstance(name, str) and name and name not in (".", "..")
            and "/" not in name and "\\" not in name and "\x00" not in name)


def parse_manifest(raw):
    """解析并校验清单字节，返回规范化 dict；任何问题抛 IntakeError。"""
    if len(raw) > MAX_MANIFEST_BYTES:
        raise IntakeError(
            f"清单文件超过 {MAX_MANIFEST_BYTES // (1024 * 1024)} MiB 上限")
    try:
        m = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise IntakeError(f"清单不是合法 JSON: {e}") from e
    if not isinstance(m, dict):
        raise IntakeError("清单顶层必须是 JSON 对象")
    batch_id = m.get("batch_id")
    if not isinstance(batch_id, str):
        raise IntakeError("清单缺少批次号字段 batch_id（字符串）")
    batch_id = batch_id.strip()
    if (not 1 <= len(batch_id) <= 80 or batch_id in (".", "..")
            or any(c not in _BATCH_ID_CHARS for c in batch_id)):
        raise IntakeError(f"批次号含非法字符或长度超限: {batch_id!r}")
    out = {"batch_id": batch_id}
    for side in ("r1", "r2"):
        ent = m.get(side)
        if not isinstance(ent, dict):
            raise IntakeError(f"清单缺少 {side} 条目（应为对象）")
        name = ent.get("name")
        if not _valid_name(name):
            raise IntakeError(f"清单 {side}.name 非法（须为单纯文件名）: {name!r}")
        nbytes = ent.get("bytes")
        if isinstance(nbytes, bool) or not isinstance(nbytes, int) or nbytes < 0:
            raise IntakeError(f"清单 {side}.bytes 非法（须为非负整数）: {nbytes!r}")
        sha = ent.get("sha256")
        if (not isinstance(sha, str) or len(sha) != 64
                or any(c not in _HEX for c in sha.lower())):
            raise IntakeError(f"清单 {side}.sha256 须为 64 位十六进制: {sha!r}")
        out[side] = {"name": name, "bytes": nbytes, "sha256": sha.lower()}
    if out["r1"]["name"] == out["r2"]["name"]:
        raise IntakeError("清单中 R1 与 R2 文件名相同")
    return out


def manifest_fingerprint(m):
    """清单语义指纹：同一批次号 + 同样的两端文件名/字节数/SHA-256 即同清单。"""
    canon = json.dumps(m, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canon.encode("ascii")).hexdigest()


def read_manifest(path):
    """读取清单原始字节（带大小保护）。"""
    try:
        with open(path, "rb") as f:
            return f.read(MAX_MANIFEST_BYTES + 1)
    except OSError as e:
        raise IntakeError(f"无法读取清单文件: {e}") from e


def scan_inbox(inbox_dir):
    """只读扫描收件目录（不在其中写任何文件）。

    返回 (candidates, notices)：
      candidates = [(批次目录, 清单原始字节, 解析后的清单), ...]
      notices    = [跳过原因, ...]（无清单目录、清单不可读/不可解析等）
    """
    candidates, notices = [], []
    try:
        names = sorted(os.listdir(inbox_dir))
    except OSError as e:
        raise IntakeError(f"无法读取收件目录 {inbox_dir}: {e}") from e
    for name in names:
        bdir = os.path.join(inbox_dir, name)
        if not os.path.isdir(bdir):
            continue
        mpath = os.path.join(bdir, MANIFEST_NAME)
        if not os.path.isfile(mpath):
            notices.append(
                f"批次目录 {name} 尚无 {MANIFEST_NAME}（交付未完成），已跳过")
            continue
        try:
            raw = read_manifest(mpath)
            manifest = parse_manifest(raw)
        except IntakeError as e:
            notices.append(f"批次目录 {name}: {e}")
            continue
        candidates.append((bdir, raw, manifest))
    return candidates, notices


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def copy_verified(src, dst, expect_bytes, expect_sha, side, delay_ms=0):
    """流式复制 src -> dst 并核验字节数与 SHA-256；失败抛 IntakeError，不留目标文件。

    delay_ms：每复制 1 块后的节流休眠（毫秒），用于慢收件场景与测试。
    """
    if not os.path.isfile(src):
        raise IntakeError(f"{side} 缺件：收件目录中找不到文件 {os.path.basename(src)}")
    tmp = dst + ".tmp"
    h = hashlib.sha256()
    total = 0
    try:
        with open(src, "rb") as fi, open(tmp, "wb") as fo:
            while True:
                chunk = fi.read(COPY_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                fo.write(chunk)
                total += len(chunk)
                if delay_ms:
                    time.sleep(delay_ms / 1000.0)
            fo.flush()
            os.fsync(fo.fileno())
        if total != expect_bytes:
            raise IntakeError(
                f"{side} 字节数与清单不符：清单 {expect_bytes}，实际 {total}")
        if h.hexdigest() != expect_sha:
            raise IntakeError(f"{side} 内容与清单 SHA-256 摘要不符")
        os.replace(tmp, dst)
    except OSError as e:
        raise IntakeError(f"{side} 复制失败: {e}") from e
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def intake_batch(batch_dir, raw_manifest, manifest, stage_dir, final_dir,
                 delay_ms=0):
    """复制核验两端文件并发布到受理库；任何失败抛 IntakeError（不留半成品）。

    batch_dir    收件目录中的批次目录（只读）
    raw_manifest 扫描时读到的清单原始字节（用于复制后复核清单未变）
    manifest     parse_manifest 的结果
    stage_dir    暂存目录（与 final_dir 同卷，保证 rename 原子）
    final_dir    受理库目标目录（<受理库>/<批次号>）
    """
    shutil.rmtree(stage_dir, ignore_errors=True)
    os.makedirs(stage_dir)
    try:
        for side, key in (("R1", "r1"), ("R2", "r2")):
            ent = manifest[key]
            copy_verified(os.path.join(batch_dir, ent["name"]),
                          os.path.join(stage_dir, key + ".fastq.gz"),
                          ent["bytes"], ent["sha256"], side, delay_ms)
        # 复核清单在复制期间未被改写（与扫描时读到的字节逐字节比较）
        try:
            raw2 = read_manifest(os.path.join(batch_dir, MANIFEST_NAME))
        except IntakeError as e:
            raise IntakeError(f"复制完成后重读清单失败: {e}") from e
        if raw2 != raw_manifest:
            raise IntakeError("复制期间清单文件发生变化，已放弃受理，可修正后重扫")
        # 发布到受理库（同一数据卷，rename 原子）。final_dir 若已存在，
        # 只可能是上次失败/中断的残留（已受理批次不会走到这里），先清除。
        shutil.rmtree(final_dir, ignore_errors=True)
        os.makedirs(final_dir)
        for key in ("r1", "r2"):
            os.replace(os.path.join(stage_dir, key + ".fastq.gz"),
                       os.path.join(final_dir, key + ".fastq.gz"))
        _fsync_dir(final_dir)
        _fsync_dir(os.path.dirname(os.path.abspath(final_dir)))
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)
