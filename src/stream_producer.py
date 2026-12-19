import argparse
import csv
import os
import shutil
import time

import common as C


def load_holdout():
    with open(C.RAW_CSV, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        di = header.index("Order Date")
        rows = [r for r in reader if r[di] >= C.SPLIT_DATE]
    rows.sort(key=lambda r: r[di])
    return header, rows, di


def run(interval=3.0, days_per_file=3, clear=False, log=print):
    if clear:
        for d in (C.STREAM_INPUT, C.STREAM_TMP):
            shutil.rmtree(d, ignore_errors=True)
    C.STREAM_INPUT.mkdir(parents=True, exist_ok=True)
    C.STREAM_TMP.mkdir(parents=True, exist_ok=True)

    header, rows, di = load_holdout()
    days = sorted({r[di] for r in rows})
    groups = [days[i:i + days_per_file] for i in range(0, len(days), days_per_file)]
    log(f"[producer] {len(rows)} orders over {len(days)} days -> {len(groups)} files, one every {interval}s")

    for i, group in enumerate(groups):
        chunk = [r for r in rows if r[di] in set(group)]
        name = f"orders_{i:03d}_{group[0]}_{group[-1]}.csv"
        tmp, final = C.STREAM_TMP / name, C.STREAM_INPUT / name
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(chunk)
        os.replace(tmp, final)
        log(f"[producer] sent {name} ({len(chunk)} orders)")
        time.sleep(interval)
    log("[producer] all files sent")
    return len(groups)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=3.0, help="seconds between files")
    ap.add_argument("--days-per-file", type=int, default=3)
    ap.add_argument("--clear", action="store_true", help="empty the input folder first")
    a = ap.parse_args()
    run(a.interval, a.days_per_file, a.clear)
