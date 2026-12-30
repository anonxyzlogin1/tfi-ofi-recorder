"""Merge the per-shift CSVs in data/ into one file for bt_flow.py.

Shifts overlap by ~10 minutes, so some minutes appear in two files. For each
minute, the row kept is the most complete one: not partial, then TFI complete,
then OFI valid, then aligned. Ties keep the earlier shift's row.

    python merge_csv.py                 # writes data/merged.csv
    python merge_csv.py out.csv
"""
import csv
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def score(row: dict) -> tuple:
    t = lambda k: row.get(k, "") == "True"
    return (not t("partial"), t("tfi_complete"), t("ofi_valid"), t("aligned"))


def main() -> None:
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "data", "merged.csv")
    files = sorted(glob.glob(os.path.join(HERE, "data", "btc_tfi_ofi_*.csv")))
    if not files:
        raise SystemExit("no data/btc_tfi_ofi_*.csv files yet")
    header, best, dupes = None, {}, 0
    for path in files:
        with open(path, newline="") as f:
            r = csv.DictReader(f)
            if header is None:
                header = r.fieldnames
            elif r.fieldnames != header:
                raise SystemExit(f"{path} has different columns")
            for row in r:
                ts = row["timestamp"]
                if ts in best:
                    dupes += 1
                    if score(row) <= score(best[ts]):
                        continue
                best[ts] = row
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=header)
        w.writeheader()
        for ts in sorted(best):
            w.writerow(best[ts])
    print(f"{len(files)} shift files, {len(best)} minutes, {dupes} overlapping rows resolved -> {out}")


if __name__ == "__main__":
    main()
