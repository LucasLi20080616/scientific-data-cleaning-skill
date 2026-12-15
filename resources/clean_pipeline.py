#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
科研数据清洗流水线（配置驱动 · 可复跑 · 不填补缺失）

把「读字典 → 体检 → 标记缺失/异常/重复 → 单位/格式转换 → 质量报告」做成可复跑流水线。
红线：默认只「标记」不「删除/填补」；所有动作写入 audit.jsonl 并保留原始值；
      绝不推断总体统计量，绝不填补缺失/无效源值。

依赖：pandas, numpy（平台 scientific-python 已预装）。

用法：
    python clean_pipeline.py --data input.csv  --rules rules.json --out out/
    python clean_pipeline.py --data input.tsv  --rules rules.json --out out/ --seed 0

输出（out/ 下）：
    cleaned_data.csv   干净表（数值可解析，缺失/低于检出限等用状态列标记）
    audit.jsonl        逐条处理动作审计（行/列、原值、动作、规则、理由）
    quality_report.md  字段级数据质量报告（数字由结果表算出，二者一致）
    rules_snapshot.json 本次实际使用的规则配置（含来源定位与输入版本）
    raw_snapshot.csv   原始数据快照
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

try:
    import numpy as np
    import pandas as pd
except ImportError:
    sys.stderr.write("需要 pandas 与 numpy：pip install pandas numpy\n")
    sys.exit(1)

ENCODINGS = ["utf-8-sig", "utf-8", "gb18030", "gbk", "latin-1"]
DELIMITERS = [",", "\t", ";", "|"]


# --------------------------------------------------------------------------- #
# 读取：编码 / 分隔符 / 表头
# --------------------------------------------------------------------------- #
def detect_encoding(path: Path) -> str:
    raw = path.read_bytes()
    for enc in ENCODINGS:
        try:
            raw.decode(enc)
            return enc
        except (UnicodeDecodeError, LookupError):
            continue
    return "latin-1"  # 兜底：至少能读字节，后续在报告里标记可疑编码


# 常见编码混淆（UTF-8 被 Latin-1/Windows-1252 误读）的典型乱码特征
MOJIBAKE_MARKERS = ["Ã", "Â", "â€", "â€“", "â€”", "Ã©", "Ã¨", "Ã¤", "Ã¼", "Ã¶", "Ã±"]


def detect_mojibake(text: str):
    """检测典型乱码。返回 (是否可疑, 命中的特征)。只检测不修复，修复需人工/工单确认。"""
    hits = [m for m in MOJIBAKE_MARKERS if m in text]
    return (len(hits) > 0, hits)


def parse_number(value):
    """把汇总表转录中常见数值写法解析为 float，失败返回 NaN。

    支持：括号负数 (12.3)、千分位 1,234.5、百分号 12.5%、± 取主值、
          全角转半角、去首尾空格。保留原始字符串由调用方在审计里记录。
    """
    if value is None:
        return np.nan
    t = str(value).strip()
    if t == "":
        return np.nan
    # 全角转半角（常见转录噪声）
    t = (t.replace("－", "-").replace("−", "-").replace("–", "-").replace("—", "-")
          .replace("（", "(").replace("）", ")").replace("，", ",").replace("．", ".")
          .replace("％", "%").replace("＋", "+"))
    # 括号负数
    neg = False
    if t.startswith("(") and t.endswith(")"):
        neg = True
        t = t[1:-1]
    # 百分号
    pct = t.endswith("%")
    if pct:
        t = t[:-1]
    # ± / 范围值：取主值（保留误差项由调用方按工单处理）
    if "±" in t or " " in t:
        t = t.replace("±", " ").split()[0]
    # 千分位逗号：仅当逗号前后都是数字时按千分位去掉
    if "," in t:
        probe = t.replace(",", "").replace(".", "").replace("-", "")
        if probe.isdigit():
            t = t.replace(",", "")
    try:
        v = float(t)
    except (ValueError, TypeError):
        return np.nan
    if pct:
        v = v / 100.0
    return -v if neg else v


def sniff_delimiter(text: str) -> str:
    first_lines = text.splitlines()[:5]
    counts = {d: sum(line.count(d) for line in first_lines) for d in DELIMITERS}
    return max(counts, key=counts.get)


def read_table(path: Path):
    """返回 (DataFrame, meta)。meta 记录编码/分隔符/表头行，供报告引用。"""
    enc = detect_encoding(path)
    text = path.read_text(encoding=enc)
    delim = sniff_delimiter(text)
    mojibake_suspicious, mojibake_hits = detect_mojibake(text)
    df = pd.read_csv(path, sep=delim, encoding=enc, dtype=object, keep_default_na=False)
    meta = {"path": str(path), "encoding": enc, "delimiter": delim,
            "n_rows": int(len(df)), "n_cols": int(len(df.columns)),
            "mojibake_suspicious": mojibake_suspicious, "mojibake_hits": mojibake_hits}
    return df, meta


# --------------------------------------------------------------------------- #
# 规则配置
# --------------------------------------------------------------------------- #
def load_rules(path: Path) -> dict:
    rules = json.loads(path.read_text(encoding="utf-8-sig"))
    if "fields" not in rules:
        raise ValueError("rules.json 缺少 fields")
    return rules


# --------------------------------------------------------------------------- #
# 审计
# --------------------------------------------------------------------------- #
class Audit:
    def __init__(self):
        self.records = []

    def add(self, column, row_index, original, action, rule, reason=""):
        self.records.append({
            "column": column,
            "row_index": int(row_index) if row_index is not None else None,
            "original_value": original,
            "action": action,
            "rule": rule,
            "reason": reason,
        })

    def write(self, out: Path):
        with out.open("w", encoding="utf-8") as f:
            for r in self.records:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")


# --------------------------------------------------------------------------- #
# 缺失值：分类标记，不填补
# --------------------------------------------------------------------------- #
def classify_missing(value, missing_map, zero_valid):
    """返回状态标记。区分：missing / not_detected / below_lod / zero / present。"""
    s = "" if value is None else str(value).strip()
    if s in missing_map:
        return missing_map[s]
    if s == "":
        return "missing"
    try:
        num = float(s)
    except (ValueError, TypeError):
        return "present"  # 无法解析为非空的，交给格式转换步骤，这里先不判缺失
    if num == 0 and zero_valid:
        return "zero"
    return "present"


def apply_missing(df, rules, audit: Audit):
    """为每个字段生成 <col>_status 状态列；数值列保留可解析数值，缺失类置 NaN。"""
    fields = {f["column"]: f for f in rules.get("fields", []) if f.get("column") in df.columns}
    for col, spec in fields.items():
        mmap = spec.get("missing_map", {})
        zero_valid = bool(spec.get("zero_valid", False))
        status = []
        for i, v in enumerate(df[col]):
            st = classify_missing(v, mmap, zero_valid)
            status.append(st)
            if st in ("missing", "not_detected", "below_lod"):
                audit.add(col, i, v, "mark_missing", spec.get("source", "dictionary"),
                          reason=f"缺失类别={st}，不填补")
            elif st == "zero":
                audit.add(col, i, v, "mark_zero", spec.get("source", "dictionary"),
                          reason="识别为真值 0（字段允许 0）")
        df[col + "_status"] = status
        # 仅数值列才数值化：缺失/未检测/低于检出限 -> NaN；文本/主键列保留原字符串。
        # 用 parse_number 兼容汇总表转录噪声（括号负数/千分位/百分号/±/全角）。
        if bool(spec.get("numeric", False)):
            parsed = []
            for i, v in enumerate(df[col]):
                if status[i] in ("missing", "not_detected", "below_lod"):
                    parsed.append(np.nan)
                else:
                    pv = parse_number(v)
                    if np.isnan(pv) and str(v).strip() != "":
                        audit.add(col, i, v, "parse_warn",
                                  spec.get("source", "dictionary"),
                                  reason="数值解析失败置 NaN，保留原始值，请人工确认")
                    parsed.append(pv)
            df[col] = parsed
    return df


# --------------------------------------------------------------------------- #
# 异常值：诊断标记（默认不删除）
# --------------------------------------------------------------------------- #
def flag_outliers(df, rules, audit: Audit):
    for spec in rules.get("fields", []):
        col = spec.get("column")
        if col not in df.columns or not spec.get("numeric", False):
            continue
        lim = spec.get("limits")
        mask = pd.Series(False, index=df.index)
        reason = ""
        if lim:
            if lim.get("min") is not None:
                mask |= df[col] < lim["min"]
            if lim.get("max") is not None:
                mask |= df[col] > lim["max"]
            reason = f"超出物理/QC上下限 {lim}"
        if spec.get("outlier_method") == "iqr" and not mask.any():
            s = df[col].dropna()
            if len(s) > 4:
                q1, q3 = s.quantile(0.25), s.quantile(0.75)
                iqr = q3 - q1
                if iqr > 0:
                    lo, hi = q1 - 1.5 * iqr, q3 + 1.5 * iqr
                    mask |= df[col] < lo
                    mask |= df[col] > hi
                    reason = reason or f"IQR 诊断：[{lo:.6g}, {hi:.6g}] 之外"
        df[col + "_outlier"] = mask.astype(int)
        for i in df.index[mask]:
            audit.add(col, i, None, "flag_outlier", spec.get("source", "dictionary"),
                      reason=reason + "（默认仅标记，不删除）")
    return df


# --------------------------------------------------------------------------- #
# 重复记录：按主键 + 近似重复归一
# --------------------------------------------------------------------------- #
def norm_key(v):
    s = str(v)
    s = s.strip().lower()                       # 大小写 + 首尾空格
    s = s.replace("·", "").replace("-", "")     # 单位/编号写法差异
    return s


def detect_duplicates(df, rules, audit: Audit):
    keys = rules.get("primary_key") or list(df.columns[:1])
    norm = df[keys].astype(str).map(norm_key)
    df["__dup_key__"] = norm.agg("|".join, axis=1)
    dup_mask = df["__dup_key__"].duplicated(keep=False)
    df["duplicate_group"] = df.groupby("__dup_key__").ngroup().where(dup_mask, -1)
    for key, grp in df[dup_mask].groupby("__dup_key__"):
        idxs = list(grp.index)
        audit.add(",".join(keys), idxs[0], key, "duplicate_group",
                  rules.get("source", "workorder"),
                  reason=f"重复组含 {len(idxs)} 行（近似重复已归一），保留规则见 dedup.keep")
    # 默认 keep=first（规则可改为 most_complete / latest）
    keep = rules.get("dedup", {}).get("keep", "first")
    if keep == "first":
        df["__keep__"] = ~df.duplicated("__dup_key__", keep="first")
    else:
        # 简化：most_complete = 非缺失值最多的行
        df["__keep__"] = False
        for key, grp in df.groupby("__dup_key__"):
            best = grp.notna().sum(axis=1).idxmax()
            df.at[best, "__keep__"] = True
    return df


# --------------------------------------------------------------------------- #
# 单位转换：按映射表换算，保留原始单位
# --------------------------------------------------------------------------- #
def convert_units(df, rules, audit: Audit):
    for spec in rules.get("fields", []):
        col = spec.get("column")
        if col not in df.columns or not spec.get("numeric", False):
            continue
        factor = spec.get("unit_factor", 1.0)
        src, dst = spec.get("unit", ""), spec.get("target_unit", "")
        if factor != 1.0 or (src and dst and src != dst):
            df[col] = pd.to_numeric(df[col], errors="coerce") * factor
            audit.add(col, None, None, "unit_convert",
                      spec.get("source", "dictionary"),
                      reason=f"{src} -> {dst}，factor={factor}，可逆，保留映射表")
    return df


# --------------------------------------------------------------------------- #
# 质量报告（数字由结果表算出）
# --------------------------------------------------------------------------- #
def build_report(df, rules, meta, seed) -> str:
    mojibake_line = (f"- 编码乱码可疑：是（命中 {meta['mojibake_hits']}），需人工/工单确认后修复"
                     if meta.get("mojibake_suspicious") else "- 编码乱码可疑：否")
    lines = ["# 数据质量报告（示意）", "", f"- 输入：{meta['path']}", 
             f"- 编码：{meta['encoding']}；分隔符：{meta['delimiter']!r}",
             mojibake_line,
             f"- 行数：{meta['n_rows']}；列数：{meta['n_cols']}",
             f"- 随机种子：{seed}", "", "## 字段级问题清单", "",
             "| 字段 | 缺失率 | 缺失(录入/未检测/低于LOD/真值0) | 异常条数 | 重复组 |",
             "|---|---|---|---|---|"]
    fields = {f["column"]: f for f in rules.get("fields", [])}
    for col in df.columns:
        if col.endswith(("_status", "_outlier")) or col.startswith("__") or col == "duplicate_group":
            continue
        st = df.get(col + "_status")
        if st is not None:
            missing = (st.isin(["missing", "not_detected", "below_lod"])).sum()
            rate = missing / max(len(df), 1)
            detail = f"{int((st=='missing').sum())}/{int((st=='not_detected').sum())}/{int((st=='below_lod').sum())}/{int((st=='zero').sum())}"
        else:
            missing = int(df[col].isna().sum())
            rate = missing / max(len(df), 1)
            detail = f"{missing}/0/0/0"
        out = int(df.get(col + "_outlier", pd.Series(0, index=df.index)).sum())
        dup = int(df["duplicate_group"].ne(-1).sum()) if "duplicate_group" in df else 0
        lines.append(f"| {col} | {rate:.2%} | {detail} | {out} | {dup} |")
    lines += ["", "> 以上数字均由 cleaned_data.csv 统计得到，可与结果表逐字段核对。",
              "> 本报告为模板示意，实际运行时数字以真实输入为准。"]
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------- #
# 主流程
# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--rules", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()

    np.random.seed(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    df, meta = read_table(Path(args.data))
    rules = load_rules(Path(args.rules))
    audit = Audit()

    df.to_csv(out / "raw_snapshot.csv", index=False, encoding="utf-8-sig")

    df = apply_missing(df, rules, audit)
    df = flag_outliers(df, rules, audit)
    df = detect_duplicates(df, rules, audit)
    df = convert_units(df, rules, audit)

    # 去掉内部临时列
    keep_cols = [c for c in df.columns if not c.startswith("__")]
    df[keep_cols].to_csv(out / "cleaned_data.csv", index=False, encoding="utf-8-sig")

    audit.write(out / "audit.jsonl")
    rules["input_sha256"] = hashlib.sha256(Path(args.data).read_bytes()).hexdigest()
    rules["seed"] = args.seed
    (out / "rules_snapshot.json").write_text(
        json.dumps(rules, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "quality_report.md").write_text(
        build_report(df, rules, meta, args.seed), encoding="utf-8")

    print(json.dumps({"status": "ok", "out": str(out),
                      "n_rows": meta["n_rows"], "audit_records": len(audit.records)},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
