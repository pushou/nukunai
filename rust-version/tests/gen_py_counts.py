#!/usr/bin/env python3
"""Contre-verifications INDEPENDANTES des references de convergence.

Ce script n'est pas appele par les tests Rust : c'est l'outil qui prouve que la
fixture `tests/py_all_refs.json` (les 180 compteurs de
`tests/convergence_test.rs`) n'est pas auto-realisee. Il rejoue `kunai_py`
(la verite terrain d'origine) sur chaque source et compare aux compteurs stockes.

Sortie : 0 si les references sont confirmees (0 divergence), 1 sinon.

Pre-requis : les sources locales (gitignorees) doivent exister :
  - events.log.parquet a la racine du depot,
  - logs/eventsreg.log.parquet,
  - logs/ngsoti/<hash>/kunai.jsonl.parquet.

Usage :
    python3 tests/gen_py_counts.py            # depuis rust-version/
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

# racine du depot parent (ce fichier vit dans rust-version/tests/)
ROOT = Path(__file__).resolve().parents[2]
REFS = ROOT / "rust-version" / "tests" / "py_all_refs.json"

sys.path.insert(0, str(ROOT))

from kunai_py import engine  # noqa: E402


def sortie_temporaire() -> Path:
    """Ecriture hors du depot : la regeneration ne doit jamais versionner."""
    out = Path(tempfile.gettempdir()) / "kunai_py_refs_regen.json"
    out.write_text(json.dumps({}, indent=2))
    return out


def source_path(key: str) -> Path | None:
    if key == "events.log":
        p = ROOT / "events.log.parquet"
        return p if p.exists() else None
    if key == "eventsreg":
        p = ROOT / "logs" / "eventsreg.log.parquet"
        return p if p.exists() else None
    d = ROOT / "logs" / "ngsoti"
    if not d.is_dir():
        return None
    for entry in sorted(d.iterdir()):
        if entry.name.startswith(key):
            p = entry / "kunai.jsonl.parquet"
            if p.exists():
                return p
    return None


def main() -> int:
    refs = json.loads(REFS.read_text())
    regen: dict[str, dict[str, int]] = {}
    divergences: list[str] = []

    for key in refs:
        path = source_path(key)
        if path is None:
            divergences.append(f"{key}: source introuvable")
            continue
        base = engine.build_base(str(path))
        counts = {fam: engine.detect_family(base, fam).height for fam in engine.report_families()}
        regen[key] = counts
        if counts != refs[key]:
            divergences.append(f"{key}: regen={counts} stocke={refs[key]}")

    out = sortie_temporaire()
    out.write_text(json.dumps(regen, indent=2, sort_keys=True))
    print(f"sources={len(regen)} familles={len(engine.report_families())} "
          f"(sortie: {out}, hors depot)")
    if divergences:
        print("DIVERGENCES:")
        for d in divergences:
            print("  " + d)
        return 1
    print("REFERENCES PYTHON CONFIRMEES: 0 divergence")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
