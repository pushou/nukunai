"""Compte les 10 familles via kunai_py.engine sur les fixtures (compare a ref_counts.nushell)."""
import polars as pl
from kunai_py.engine import build_base, report_families, detect_family

FILES = [
    "logs/ngsoti/15e67237cfda7a9b6cd6d27af76b315c79ad65daeec127f84128904b8c7757dd/kunai.jsonl.parquet",
    "logs/ngsoti/17d8569d683f39d71f051cc0d2d33a662e549635cd74460c72ba1e49224bc35c/kunai.jsonl.parquet",
    "logs/eventsreg.log.parquet",
]

rows = []
for f in FILES:
    base = build_base(f, 200000)
    counts = {fam: len(detect_family(base, fam)) for fam in report_families()}
    label = f.split("/")[1][:8] if f.startswith("logs/") else f
    rows.append((f, counts))

REF = {
    "15e67237": {"execve": 1, "file_create": 0, "connect": 28, "send_data": 9286, "dns_query": 2, "kill": 0, "bpf_prog_load": 0, "mmap_exec": 0, "prctl": 0, "ioc": 0},
    "17d8569d": {"execve": 3, "file_create": 0, "connect": 10, "send_data": 6, "dns_query": 2, "kill": 0, "bpf_prog_load": 0, "mmap_exec": 0, "prctl": 0, "ioc": 0},
    "eventsreg": {"execve": 0, "file_create": 0, "connect": 1, "send_data": 25, "dns_query": 0, "kill": 0, "bpf_prog_load": 0, "mmap_exec": 0, "prctl": 0, "ioc": 0},
}

ok = True
for f, counts in rows:
    label = next(k for k in REF if k in f)
    for fam, exp in REF[label].items():
        got = counts[fam]
        if got != exp:
            ok = False
            print(f"DIVERGENCE {f} {fam}: python={got} nu={exp}")
print("ALL 30 COUNTS CONVERGE with nushell reference" if ok else "DIVERGENCES FOUND")