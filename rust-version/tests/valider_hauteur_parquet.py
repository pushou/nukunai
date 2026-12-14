#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Valide le decodeur `hauteur_parquet` consigne dans check_parite_rust_nu.py
contre polars, sur tous les .parquet presents dans le depot. Ce script est
une preuve hors contrat : il ne touche aucun fichier."""
import importlib.util
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent.parent
spec = importlib.util.spec_from_file_location(
    'chk', str(BASE / 'rust-version/tests/check_parite_rust_nu.py'))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

import polars as pl

fichiers = sorted(BASE.rglob('*.parquet'))
egaux = 0
declares = 0
faux = []
non_lisibles = []
for f in fichiers:
    moi = m.hauteur_parquet(f)
    try:
        vraie = pl.read_parquet(f).height
    except Exception as e:
        non_lisibles.append((str(f), repr(e)[:90]))
        continue
    if moi is None:
        declares += 1
    elif moi == vraie:
        egaux += 1
    else:
        faux.append((str(f), moi, vraie))

print(f"fichiers trouves = {len(fichiers)}")
print(f"hauteurs egales a polars = {egaux}")
print(f"hauteurs declarees absentes (None) = {declares}")
print(f"hauteurs FAUSSES = {len(faux)}")
print(f"non lisibles par polars = {len(non_lisibles)}")
for x in faux[:15]:
    print("  FAUX:", x)
for x in non_lisibles[:5]:
    print("  polars:", x)
