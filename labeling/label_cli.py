"""Label investigator incidents one at a time in the terminal (resumable).

  python labeling/label_cli.py --name rudra            # writes labeling/labels_rudra.csv
Shows only the evidence (no investigator answer). Type a number, s = skip, q = quit and save.
"""
import argparse, csv, json, os
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--name", required=True)
ap.add_argument("--incidents", default="labeling/incidents.json")
ap.add_argument("--limit", type=int, default=0, help="stop after this many labels in this session (0 = all)")
a = ap.parse_args()
data = json.loads(Path(a.incidents).read_text())
labels = data["labels_allowed"]
out = Path(a.incidents).parent / f"labels_{a.name}.csv"
done = {}
if out.exists():
    with open(out) as f:
        done = {r["incident_id"]: r["label"] for r in csv.DictReader(f)}

def fmt(v):
    return "-" if v is None else (f"{v:.4g}" if isinstance(v, float) else str(v))

def save():
    with open(out, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["incident_id", "label"])
        for k in sorted(done): w.writerow([k, done[k]])

todo = [r for r in data["incidents"] if r["incident_id"] not in done]
print(f"{len(done)} already labeled, {len(todo)} to go -> {out}")
n = 0
for r in todo:
    os.system("clear")
    print(f"{r['incident_id']}   ({len(done)}/{len(data['incidents'])} labeled)")
    print(f"Q: {data['question']}\n")
    print(f"{'metric':32} {'unit':6} {'before':>10} {'after':>10} {'%chg':>8} sig   after_max  before_max")
    for e in r["evidence"]:
        print(f"{fmt(e.get('metric')):32} {fmt(e.get('unit')):6} {fmt(e.get('before')):>10} {fmt(e.get('after')):>10} "
              f"{fmt(e.get('pct_change')):>8} {fmt(e.get('significant')):5} {fmt(e.get('after_max')):>10} {fmt(e.get('before_max')):>10}")
    if r.get("deployment_notes"):
        print("\ndeployment notes:"); [print("  -", x) for x in r["deployment_notes"]]
    if r.get("partition_lag"):
        print("\npartition lag:", r["partition_lag"])
    print()
    for i, l in enumerate(labels):
        print(f"  {i:2d} {l}")
    while True:
        c = input("\nlabel # (s skip, q quit): ").strip().lower()
        if c == "q":
            save(); print(f"saved {len(done)} labels -> {out}"); raise SystemExit
        if c == "s":
            break
        if c.isdigit() and int(c) < len(labels):
            done[r["incident_id"]] = labels[int(c)]; save(); n += 1
            break
    if a.limit and n >= a.limit:
        break
save(); print(f"saved {len(done)} labels -> {out}")
