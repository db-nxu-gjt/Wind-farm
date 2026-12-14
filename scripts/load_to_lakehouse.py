# -*- coding: utf-8 -*-
"""SR1 数据入库脚本：解压数据 → Parquet 湖仓布局 (data/lakehouse/)

用法: python load_to_lakehouse.py kelmarsh|penmanshiel|care|l2rpn_wcci|tep

约定:
- Greenbyte 导出 CSV: 表头行以 "# Date and time" 开头, 数据紧随其后
- CARE 等普通 CSV: 首行即表头
- 输出镜像源目录结构; catalog 追加写入 data/lakehouse/_catalog.csv
"""
import os
import sys
import glob
import hashlib
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data"
EXTRACT = os.path.join(BASE, "extracted")
LAKE = os.path.join(BASE, "lakehouse")
CATALOG = os.path.join(LAKE, "_catalog.csv")
CHUNK = 200_000
TS_PAT = ("date and time", "timestamp", "time")


def md5_of(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for blk in iter(lambda: f.read(1 << 20), b""):
            h.update(blk)
    return h.hexdigest()


def dedupe(cols):
    seen = {}
    out = []
    for c in cols:
        c = c.strip()
        k = c.lower()
        if k in seen:
            seen[k] += 1
            out.append(f"{c}.{seen[k]}")
        else:
            seen[k] = 0
            out.append(c)
    return out


def find_header_skip(path):
    """返回 (header_cols, skip_rows, use_names)

    Greenbyte 两种形态:
    1. 表头行以 '#' 开头且含 'Date and time' 与逗号 → names 模式, 数据在表头下一行
    2. 注释块后跟普通表头行 → skiprows=注释行数
    普通CSV(首行即表头) → skiprows=0
    """
    prev_hash = None  # (index, line)
    with open(path, "r", encoding="utf-8-sig", errors="replace") as f:
        for i, line in enumerate(f):
            if i > 80:
                break
            if line.startswith("#"):
                prev_hash = (i, line)
                continue
            # 首个非#行: 判断其前一个#行是否为表头
            if prev_hash is not None:
                j, hline = prev_hash
                low = hline.lstrip("#").strip().lower()
                if any(p in low for p in TS_PAT) and "," in hline:
                    cols = [c.strip() for c in hline.lstrip("#").strip().split(",")]
                    return dedupe(cols), j + 1, True
                # 注释块结束, 当前行为表头
                return None, i, False
            return None, 0, False  # 无注释, 首行即表头
    return None, 0, False


def ts_col(cols):
    for c in cols:
        if any(p in c.lower() for p in TS_PAT):
            return c
    return None


def sniff_sep(path):
    """按首行 , 与 ; 计数探测分隔符 (CARE 导出为分号, Greenbyte 为逗号)"""
    with open(path, "r", encoding="utf-8-sig", errors="replace") as f:
        line = f.readline()
    return ";" if line.count(";") > line.count(",") else ","


def csv_to_parquet(src, dst):
    cols, skip, use_names = find_header_skip(src)
    sep = sniff_sep(src) if not use_names else ","
    if use_names:
        reader = pd.read_csv(src, skiprows=skip, header=None, names=cols,
                             chunksize=CHUNK, encoding="utf-8-sig")
    else:
        head = pd.read_csv(src, skiprows=skip, nrows=5, encoding="utf-8-sig", sep=sep)
        cols = list(head.columns)
        reader = pd.read_csv(src, skiprows=skip, chunksize=CHUNK, encoding="utf-8-sig", sep=sep)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tsc = ts_col(cols)
    writer = None
    rows = 0
    dtypes = None
    try:
        for chunk in reader:
            if dtypes is None:
                dtypes = chunk.dtypes.to_dict()
                if tsc:
                    dtypes.pop(tsc, None)
            elif dtypes:
                chunk = chunk.astype(dtypes)
            if tsc:
                chunk[tsc] = pd.to_datetime(chunk[tsc], errors="coerce")
            table = pa.Table.from_pandas(chunk, preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(dst, table.schema, compression="snappy")
            writer.write_table(table)
            rows += len(chunk)
    finally:
        if writer is not None:
            writer.close()
    return rows, len(cols)


def cat_add(ds, rel_src, dst, rows, cols, note=""):
    rec = pd.DataFrame([{"dataset": ds, "source": rel_src, "parquet": os.path.relpath(dst, LAKE),
                         "rows": rows, "cols": cols, "note": note}])
    rec.to_csv(CATALOG, mode="a", header=not os.path.exists(CATALOG), index=False)


def conv_one(ds, src):
    rel = os.path.relpath(src, EXTRACT)
    stem = os.path.splitext(os.path.basename(src))[0]
    sub = os.path.dirname(os.path.relpath(src, os.path.join(EXTRACT, ds)))
    dst = os.path.join(LAKE, ds, sub, stem + ".parquet")
    try:
        rows, ncols = csv_to_parquet(src, dst)
        cat_add(ds, rel, dst, rows, ncols)
        print(f"OK {ds}/{rel} rows={rows} cols={ncols}", flush=True)
        return True
    except Exception as e:
        cat_add(ds, rel, dst or "", 0, 0, f"ERROR: {e}")
        print(f"ERR {ds}/{rel}: {e}", flush=True)
        return False


def conv_dataset(ds):
    srcs = sorted(glob.glob(os.path.join(EXTRACT, ds, "**", "*.csv"), recursive=True))
    n = sum(1 for src in srcs if conv_one(ds, src))
    print(f"{ds}: {n}/{len(srcs)} csv converted", flush=True)


def retry_errors(ds):
    """仅重试 catalog 中标记 ERROR 的文件, 并清除对应错误记录"""
    if not os.path.exists(CATALOG):
        print("no catalog")
        return
    cat = pd.read_csv(CATALOG)
    notes = cat["note"].fillna("") if "note" in cat.columns else pd.Series([""] * len(cat))
    errs = cat[(cat["dataset"] == ds) & notes.str.startswith("ERROR")]
    if errs.empty:
        print(f"{ds}: no errors")
        return
    keep = cat[~((cat["dataset"] == ds) & notes.str.startswith("ERROR"))]
    keep.to_csv(CATALOG, index=False)
    n = 0
    for _, r in errs.iterrows():
        src = os.path.join(EXTRACT, str(r["source"]))
        if os.path.exists(src) and conv_one(ds, src):
            n += 1
    print(f"{ds}: retry fixed {n}/{len(errs)}", flush=True)


def conv_l2rpn():
    out_dir = os.path.join(LAKE, "l2rpn_wcci")
    os.makedirs(out_dir, exist_ok=True)
    for npz in sorted(glob.glob(os.path.join(EXTRACT, "l2rpn_wcci", "*.npz"))):
        split = os.path.splitext(os.path.basename(npz))[0].replace("full_obs_data_", "")
        z = np.load(npz, allow_pickle=True)
        for env in z.files:
            arr = z[env].astype(np.float32)
            df = pd.DataFrame(arr, columns=[f"f{i:04d}" for i in range(arr.shape[1])])
            df.insert(0, "row_id", np.arange(arr.shape[0], dtype=np.int64))
            dst = os.path.join(out_dir, f"{split}_{env}.parquet")
            df.to_parquet(dst, compression="snappy")
            cat_add("l2rpn_wcci", os.path.basename(npz) + ":" + env, dst, arr.shape[0], arr.shape[1] + 1)
            print(f"OK l2rpn {split}/{env} rows={arr.shape[0]} cols={arr.shape[1]}", flush=True)
            del df, arr
    print("l2rpn_wcci: npz converted", flush=True)


def conv_tep():
    import pyreadr
    out_dir = os.path.join(LAKE, "tep")
    os.makedirs(out_dir, exist_ok=True)
    for rdata in sorted(glob.glob(os.path.join(BASE, "tep", "*.RData"))):
        name = os.path.splitext(os.path.basename(rdata))[0]
        res = pyreadr.read_r(rdata)
        for obj, df in res.items():
            dst = os.path.join(out_dir, f"{obj}.parquet")
            df.to_parquet(dst, compression="snappy")
            cat_add("tep", os.path.basename(rdata) + ":" + obj, dst, len(df), df.shape[1])
            print(f"OK tep {obj} rows={len(df)} cols={df.shape[1]}", flush=True)
    print("tep: RData converted", flush=True)


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(LAKE, exist_ok=True)
    if target.startswith("retry:"):
        retry_errors(target.split(":", 1)[1])
    elif target in ("kelmarsh", "penmanshiel", "care"):
        conv_dataset(target)
    elif target == "l2rpn_wcci":
        conv_l2rpn()
    elif target == "tep":
        conv_tep()
    else:
        print("usage: load_to_lakehouse.py kelmarsh|penmanshiel|care|l2rpn_wcci|tep")
        sys.exit(1)
    print(f"{target} DONE", flush=True)
