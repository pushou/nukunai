#!/usr/bin/env python3
"""Verite terrain Python des DataFrames COMPLETS de detection (18 sources x 10 familles).

Pour chaque source de la reference `py_all_refs.json` (les memes 18 cles que le
test de convergence), on rejoue la chaine authentique :

    base = engine.build_base(chemin)
    df   = engine.detect_family(base, fam)   # pour chaque engine.report_families()

Puis on ecrit, dans `rust-version/tests/py_rows/` (fixture GENeree, jamais
versionnee, comme logs/) :

  - `<cle>/<fam>.parquet` pour chaque (source, famille) NON VIDE : le DataFrame
    complet, ordre des lignes conserve tel quel (le tri fait partie de la
    fidelite, on ne trie JAMAIS) ;
  - `manifest.json` : cle -> famille -> {"rows", "cols", "dtypes"} avec les
    colonnes dans l'ordre et les dtypes via str(dtype). Les familles VIDES sont
    aussi enumeratees (rows=0 + cols + dtypes) : le vide se compare lui aussi
    (colonnes et dtypes, pas seulement la hauteur).

Idempotent : le repertoire de sortie est purge avant regeneration.

Usage :  python3 tests/gen_py_rows.py        (depuis rust-version/, ou pas)
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

# Racine du depot (le script vit dans rust-version/tests/).
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
TESTS = HERE
OUT = TESTS / "py_rows"

sys.path.insert(0, str(ROOT))

from kunai_py import engine  # noqa: E402


def source_path(key: str) -> Path | None:
    """Meme resolution que source_path() de tests/convergence_test.rs."""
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
    # Les 18 cles canoniques : la reference versionnee de la convergence.
    refs = json.loads((TESTS / "py_all_refs.json").read_text())
    keys = sorted(refs)
    families = engine.report_families()

    # Idempotence : on repart d'un repertoire propre.
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)

    manifest: dict[str, dict[str, dict]] = {}
    n_parquets = 0
    total_rows = 0
    manquantes: list[str] = []

    for key in keys:
        path = source_path(key)
        if path is None:
            manquantes.append(key)
            print(f"!! source absente pour la cle {key}", file=sys.stderr)
            continue
        base = engine.build_base(str(path))
        per_fam: dict[str, dict] = {}
        for fam in families:
            df = engine.detect_family(base, fam)
            rows = df.height
            total_rows += rows
            if rows > 0:
                d = OUT / key
                d.mkdir(exist_ok=True)
                # Ordre des lignes conserve tel quel (pas de tri : le tri fait
                # partie de la fidelite).
                df.write_parquet(d / f"{fam}.parquet")
                n_parquets += 1
            per_fam[fam] = {
                "rows": rows,
                "cols": df.columns,
                "dtypes": [str(df.schema[fam_col]) for fam_col in df.columns],
            }
        manifest[key] = per_fam
        print(f"ok {key}: {sum(v['rows'] for v in per_fam.values())} lignes")

    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    print()
    print(f"sources      : {len(manifest)}")
    print(f"familles     : {len(families)}")
    print(f"parquets      : {n_parquets}")
    print(f"total lignes : {total_rows}")
    if manquantes:
        print(f"sources manquantes : {manquantes}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
