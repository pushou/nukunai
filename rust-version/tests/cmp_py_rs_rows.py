#!/usr/bin/env python3
"""Comparaison INDEPENDANTE des DataFrames de detection : parquets Python
(`tests/py_rows`) contre parquets Rust (`py_rows_rs`, produits par
`examples/dump_rows.rs`).

Ce script ne passe PAS par `tests/rows_test.rs` : c'est une seconde mesure,
ecrite independamment, du meme contrat. Les deux doivent dire la meme chose.

Usage :
    KUNAI_DUMP_OUT=$TMPDIR/py_rows_rs cargo run --release --quiet --example dump_rows
    python3 tests/cmp_py_rs_rows.py $TMPDIR/py_rows_rs

Il charge les deux cadres cote Python (polars) et compare, pour chaque
(source, famille) du manifest :
  1. l'ensemble des paires (source, famille) couvertes de part et d'autre ;
  2. la liste et l'ordre des colonnes ;
  3. les dtypes (normalises par equivalences declarees explicitement) ;
  4. le nombre de lignes ;
  5. l'egalite des valeurs, ligne par ligne, dans l'ordre (equals strict),
     avec impression de la premiere cellule divergente.

Aucun tri, aucune normalisation de valeur : ce script ne "repare" rien.
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import polars as pl

# racine du depot parent (ce fichier vit dans rust-version/tests/)
ROOT = Path(__file__).resolve().parents[2]
PY = ROOT / "rust-version/tests/py_rows"
RS = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.gettempdir()) / "py_rows_rs"

manifest = json.loads((PY / "manifest.json").read_text())

# Equivalences de dtype declarees, pas appliquees aux valeurs : le parquet peut
# rendre Int32 d'un cote et Int64 de l'autre sans changer la valeur.
DTYPE_OK = {
    ("Int32", "Int64"), ("Int64", "Int32"),
    ("Float32", "Float64"), ("Float64", "Float32"),
    ("Boolean", "Boolean"),
}


def dtype_pair_ok(a: str, b: str) -> bool:
    return a == b or (a, b) in DTYPE_OK


def main() -> int:
    ecarts: list[str] = []
    dtypes_vus: dict[tuple[str, str], int] = {}
    n_paires = 0
    total_lignes = 0

    for src, fams in manifest.items():
        for fam, info in fams.items():
            n_paires += 1
            p_py = PY / src / f"{fam}.parquet"
            p_rs = RS / src / f"{fam}.parquet"
            # Le generateur Python n'ecrit un parquet que pour les paires NON
            # vides (le manifest documente cols+dtypes des paires vides). Le
            # cote Rust, lui, ecrit TOUTES les paires : on exige donc le Rust
            # partout, et le Python seulement quand rows > 0.
            if info["rows"] > 0 and not p_py.exists():
                ecarts.append(f"{src}/{fam}: parquet PYTHON absent (rows={info['rows']})")
                continue
            if not p_rs.exists():
                ecarts.append(f"{src}/{fam}: parquet RUST absent")
                continue
            if info["rows"] == 0:
                # paire vide : le Rust doit avoir 0 ligne et les bonnes
                # colonnes/dtypes du manifest.
                drs = pl.read_parquet(p_rs)
                if drs.height != 0:
                    ecarts.append(f"{src}/{fam}: attendu 0 ligne, rust={drs.height}")
                if drs.columns != info["cols"]:
                    ecarts.append(f"{src}/{fam}: colonnes vide py={info['cols']} rs={drs.columns}")
                if [str(d) for d in drs.dtypes] != info["dtypes"]:
                    ecarts.append(f"{src}/{fam}: dtypes vide py={info['dtypes']} rs={[str(d) for d in drs.dtypes]}")
                continue
            dpy = pl.read_parquet(p_py)
            drs = pl.read_parquet(p_rs)
            key = (src, fam)

            # colonnes et ordre
            if dpy.columns != drs.columns:
                ecarts.append(f"{src}/{fam}: colonnes differentes py={dpy.columns} rs={drs.columns}")
                continue
            # dtypes
            for c, (a, b) in enumerate(zip(dpy.dtypes, drs.dtypes)):
                a, b = str(a), str(b)
                if a != b:
                    dtypes_vus[(a, b)] = dtypes_vus.get((a, b), 0) + 1
                if not dtype_pair_ok(a, b):
                    ecarts.append(f"{src}/{fam}: dtype colonne {c} ({dpy.columns[c]}) py={a} rs={b}")
            # hauteurs
            if dpy.height != info["rows"]:
                ecarts.append(f"{src}/{fam}: manifest rows={info['rows']} mais parquet py={dpy.height}")
            if drs.height != info["rows"]:
                ecarts.append(f"{src}/{fam}: attendu {info['rows']} lignes, rust={drs.height}")
                continue
            total_lignes += dpy.height
            # valeurs, ordre conserve
            if dpy.height > 0 and not dpy.equals(drs):
                # premiere cellule divergente
                found = None
                for i in range(min(dpy.height, drs.height)):
                    for c in dpy.columns:
                        va = dpy[c][i]
                        vb = drs[c][i]
                        if str(va) != str(vb):
                            found = (i, c, repr(va), repr(vb))
                            break
                    if found:
                        break
                ecarts.append(f"{src}/{fam}: DIVERGENCE DE VALEURS ligne/ordre -> index={found}")

    print(f"paires comparees : {n_paires}")
    print(f"lignes totales verifiees : {total_lignes}")
    if dtypes_vus:
        print("paires de dtypes differentes (valeurs equivalentes) :")
        for (a, b), n in sorted(dtypes_vus.items()):
            print(f"   py={a} rs={b}  x{n}")
    print(f"ECARTS : {len(ecarts)}")
    for e in ecarts[:40]:
        print("  -", e)
    return 1 if ecarts else 0


if __name__ == "__main__":
    sys.exit(main())
