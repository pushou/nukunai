#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Le lecteur Parquet SANS DEPENDANCE est croise avec PyArrow.

`lecture_parquet.py` est le seul instrument par lequel `gen_manifeste_preuves.py`
et `check_manifeste_preuves.py` peuvent annoncer la HAUTEUR et le SCHEMA d'un
Parquet du contrat. Ces deux programmes lisent donc un fichier sans relire le
Protocole Parquet eux-memes : si leur lecteur est faux, les faits du manifeste
sont faux, et rien dans le depot ne le dira — un hash vert ne dit rien de la
hauteur d'une table.

Ce script ferme ce trou en confrontant le lecteur independent a PyArrow, qui
implemente le format depuis son propre code C++ :

  * la HAUTEUR annoncee par le pied de page = `ParquetFile(f).metadata.num_rows` ;
  * la somme des hauteurs de groupes = cette hauteur ;
  * le nombre de colonnes feuilles, leur chemin qualifie, leur repetition ;
  * la SIGNATURE `chemin:physique:logique` colonne par colonne.

La comparaison porte sur le schema PARQUET, pas sur le schema Arrow. PyArrow
expose `ParquetSchema.column(j)` avec `physical_type`, `max_definition_level`,
`max_repetition_level` et `logical_type.to_json()` : ce sont exactement les
champs qu'il a decodes du pied de page. Reconstruire la signature depuis le type
Arrow d'un champ comparerait deux abstraction du meme type au lieu de comparer
DEUX LECTURES des memes octets.

Les fichiers joues sont ce que le CONTRAT declare, et rien d'autre : chaque
ligne `fixture ... parquet` de `preuve_manifest.tsv`. Un Parquet du depot hors
contrat n'est pas teste : il n'engage aucune preuve.

En plus des fixtures du contrat, des Parquet de CONTROLE sont ecrits a la volee
avec des types que le depot ne contient pas encore — entiers 8 bits, timestamps
en millisecondes/microsecondes/nanosecondes, UTC ou local, DECIMAL parametre,
colonne toutes nulles, FLOAT16, schema imbrique, multi-groupes. Sans eux, la
moitie de la table des types logiques ne serait jamais jouee et un lecteur faux
sur ces types passerait inapercu.

La branche heritee (fichier sans LogicalType, uniquement ConvertedType) ne peut
pas etre ecrite par PyArrow : elle est jouee a part, en appelant directement la
fonction de decision sur des elements de schema synthetiques.

Sortie : 0 si tout concorde ; 1 sinon, avec la liste des divergences.

Usage : python3 rust-version/tests/test_lecture_parquet.py
"""

from __future__ import annotations

import datetime
import decimal
import json
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ICI = Path(__file__).resolve().parent
sys.path.insert(0, str(ICI))

from lecture_parquet import (  # noqa: E402
    ErreurParquet,
    lire_meta_parquet,
    niveaux_schema,
    signature_schema,
    type_logique,
)

DEPOT = ICI.parent.parent

# `logical_type.to_json()` de PyArrow rend le NOM de la structure d'union
# (String, Int, Timestamp...). Le lecteur independent, lui, nomme le membre
# depuis le NUMERO de champ de l'union. Ce dictionnaire ne fait que traduire
# l'etiquette ; la chaine canonique comparee, elle, vient de la spec.
NOMS_UNION = {
    "String": "STRING", "Map": "MAP", "List": "LIST", "Enum": "ENUM",
    "Decimal": "DECIMAL", "Date": "DATE", "Time": "TIME",
    "Timestamp": "TIMESTAMP", "Int": "INTEGER", "Null": "NULL",
    "Json": "JSON", "Bson": "BSON", "UUID": "UUID", "Float16": "FLOAT16",
    "Variant": "VARIANT", "Geometry": "GEOMETRY", "Geography": "GEOGRAPHY",
    "File": "FILE", "FiniteVector": "FINITE_VECTOR",
}

UNITES = {"milliseconds": "MILLIS", "microseconds": "MICROS",
          "nanoseconds": "NANOS"}


def logique_pyarrow(champ) -> str:
    """Type logique canonique d'une colonne feuille, tel que PyArrow le lit."""
    brut = json.loads(champ.logical_type.to_json())
    cle = brut.get("Type")
    if cle in (None, "None"):
        # Aucun LogicalType : PyArrow laisse le type physique nu, et notre
        # lecteur doit dire la meme chose.
        return "AUCUN"
    nom = NOMS_UNION.get(cle)
    if nom is None:
        raise RuntimeError(f"membre d'union PyArrow meconnu : {cle}")
    if nom == "DECIMAL":
        return (f"DECIMAL(precision={brut['precision']},"
                f"echelle={brut['scale']})")
    if nom in ("TIME", "TIMESTAMP"):
        fuseau = "UTC" if brut["isAdjustedToUTC"] else "LOCAL"
        return f"{nom}({fuseau},unites={UNITES[brut['timeUnit']]})"
    if nom == "INTEGER":
        signe = "signe" if brut["isSigned"] else "non_signe"
        return f"INTEGER(bits={brut['bitWidth']},{signe})"
    return nom


def signature_pyarrow(chemin: Path) -> str:
    """Signature du schema Parquet telle que PyArrow le lit, sous notre forme."""
    schema = pq.ParquetFile(str(chemin)).schema
    parties = []
    for indice in range(len(schema.names)):
        champ = schema.column(indice)
        parties.append(
            f"{champ.path}:{champ.physical_type}:{logique_pyarrow(champ)}"
        )
    return ";".join(parties)


def chemins_pyarrow(chemin: Path) -> list[tuple[str, int, int]]:
    """Chemin qualifie + niveaux de definition/repetition, lus par PyArrow."""
    schema = pq.ParquetFile(str(chemin)).schema
    return [(schema.column(j).path, schema.column(j).max_definition_level,
             schema.column(j).max_repetition_level)
            for j in range(len(schema.names))]

def controles_niveau(colonnes: list[dict], attendu: list[tuple[str, int, int]]) \
        -> list[str]:
    """Niveaux de definition/repetition : notre aplatissement contre PyArrow.

    PyArrow annonce ces niveaux par colonne ; le lecteur independent, lui, les
    cumule le long du chemin. Un desaccord signe un aplatissement imbrique
    faux — le genre d'erreur qui laisse passer une colonne liste mal lue.
    """
    griefs = []
    for (nom, def_, rep), colonne in zip(attendu, colonnes):
        if colonne["nom"] != nom:
            griefs.append(f"chemin feuille {colonne['nom']!r} != {nom!r}")
            continue
        if colonne["definition"] != def_:
            griefs.append(f"{nom} : definition annoncee "
                          f"{colonne['definition']}, PyArrow {def_}")
        if colonne["repetition_niveau"] != rep:
            griefs.append(f"{nom} : repetition annoncee "
                          f"{colonne['repetition_niveau']}, PyArrow {rep}")
    return griefs


def ecrire_controles(repertoire: Path) -> list[tuple[str, Path]]:
    """Parquet de controle : les types que le depot ne joue pas.

    Chaque nom de cas est un identifiant de preuve : il parait dans les
    griefs, donc une divergence se localise sans rouverte le fichier.
    """
    ecrits: list[tuple[str, Path]] = []

    def ecrire(cas: str, tableaux: list[pa.Table], **options) -> None:
        chemin = repertoire / f"{cas}.parquet"
        table = tableaux[0]
        for suite in tableaux[1:]:
            table = pa.concat_tables([table, suite])
        pq.write_table(table, str(chemin), **options)
        ecrits.append((cas, chemin))

    horodat = 1_700_000_000_000_000_000
    # Deux lignes par colonne : une valeur pleine, une borne (nulle ou
    # extreme), pour que la page et le dictionnaire ne soient pas triviaux.
    ecrire("types_scalaires", [pa.Table.from_arrays([
        pa.array([1, -2], pa.int8()),
        pa.array([300, -300], pa.int16()),
        pa.array([70000, 0], pa.int32()),
        pa.array([2**40, 0], pa.int64()),
        pa.array([1, 255], pa.uint8()),
        pa.array([1, 65535], pa.uint16()),
        pa.array([1, 2**32 - 1], pa.uint32()),
        pa.array([2**63, 0], pa.uint64()),
        pa.array([True, False], pa.bool_()),
        pa.array([1.5, -1.5], pa.float32()),
        pa.array([2.5, None], pa.float64()),
        pa.array([1, None], pa.float16()),
        pa.array(["texte", None], pa.large_string()),
        pa.array([b"octets", b""], pa.large_binary()),
        pa.array([b"ab", b"xy"], pa.binary(2)),
        pa.array([None, None], pa.null()),
        pa.array([decimal.Decimal("1.20"), decimal.Decimal("-0.01")],
                 pa.decimal128(5, 2)),
        pa.array([datetime.date(2020, 1, 1), None], pa.date32()),
        pa.array([datetime.time(12, 30), None], pa.time32("ms")),
        pa.array([1, 0], pa.time64("us")),
        pa.array([horodat, 0], pa.timestamp("ms")),
        pa.array([horodat // 1000, None], pa.timestamp("us", tz="UTC")),
        pa.array([horodat, 0], pa.timestamp("ns")),
    ], schema=pa.schema([
        ("i8", pa.int8()), ("i16", pa.int16()), ("i32", pa.int32()),
        ("i64", pa.int64()), ("u8", pa.uint8()), ("u16", pa.uint16()),
        ("u32", pa.uint32()), ("u64", pa.uint64()), ("booleen", pa.bool_()),
        ("flottant", pa.float32()), ("double", pa.float64()),
        ("demi", pa.float16()), ("chaine", pa.large_string()),
        ("octets", pa.large_binary()), ("fige", pa.binary(2)),
        ("nul", pa.null()), ("decimal", pa.decimal128(5, 2)),
        ("jour", pa.date32()), ("heure_ms", pa.time32("ms")),
        ("heure_us", pa.time64("us")), ("instant_ms", pa.timestamp("ms")),
        ("instant_us", pa.timestamp("us", tz="UTC")),
        ("instant_ns", pa.timestamp("ns")),
    ]))], version="2.6")

    ecrire("imbrique", [pa.Table.from_arrays([
        pa.array([["a", "b"], None, []], pa.list_(pa.string())),
        pa.array([["x"], None, []], pa.list_(pa.large_string())),
        pa.array([{"x": 1, "y": "s"}, None, {"x": None, "y": None}],
                 pa.struct([("x", pa.int32()), ("y", pa.string())])),
        pa.array([[{"z": 3}], None, [{"z": None}]],
                 pa.list_(pa.struct([("z", pa.int64())]))),
    ], schema=pa.schema([
        ("liste", pa.list_(pa.string())),
        ("liste_large", pa.list_(pa.large_string())),
        ("noeud", pa.struct([("x", pa.int32()), ("y", pa.string())])),
        ("liste_noeud", pa.list_(pa.struct([("z", pa.int64())]))),
    ]))], version="2.6")

    # Multi-groupes : la somme des hauteurs de groupes doit rendre la hauteur.
    ecrire("multi_groupes", [
        pa.table({"g": pa.array([1, 2, 3], pa.int32())}),
        pa.table({"g": pa.array([4], pa.int32())}),
        pa.table({"g": pa.array([5, 6], pa.int32())}),
    ], row_group_size=3, version="2.6")

    # Compression differente : la signature de schema ne doit pas bouger, la
    # hauteur non plus. Zstd exerce le codec, pas le schema.
    ecrire("codec", [pa.table({"t": pa.array(["a" * 40] * 64)})],
           compression="zstd", version="2.6")
    return ecrits


def controler(chemin: Path, etiquette: str) -> list[str]:
    """Un fichier, toutes les contradictions recherchees."""
    griefs: list[str] = []
    try:
        meta = lire_meta_parquet(str(chemin))
    except ErreurParquet as erreur:
        return [f"{etiquette} : lecteur independent en echec : {erreur}"]

    entete = pq.ParquetFile(str(chemin))
    hauteur_py = entete.metadata.num_rows
    if meta["hauteur"] != hauteur_py:
        griefs.append(f"{etiquette} : hauteur lue {meta['hauteur']}, "
                      f"PyArrow {hauteur_py}")
    groupes = [g["hauteur"] for g in meta["groupes"]]
    if sum(groupes) != hauteur_py:
        griefs.append(f"{etiquette} : somme des groupes {groupes} != "
                      f"hauteur PyArrow {hauteur_py}")
    if len(groupes) != entete.metadata.num_row_groups:
        griefs.append(f"{etiquette} : {len(groupes)} groupes lus, "
                      f"PyArrow {entete.metadata.num_row_groups}")
    # Le nombre de groupes annonce par PyArrow doit egaler celui du pied lu,
    # et chaque groupe doit porter autant de chunks que de feuilles.
    attendu = chemins_pyarrow(chemin)
    feuilles_py = len(attendu)
    if len(meta["colonnes"]) != feuilles_py:
        griefs.append(f"{etiquette} : {len(meta['colonnes'])} colonnes feuilles "
                      f"lues, PyArrow {feuilles_py}")
    else:
        griefs += controles_niveau(meta["colonnes"], attendu)
        # Re-passer par l'accesseur publique : elle doit dire la meme chose que
        # la structure interne, sinon le manifeste enregistrerait un fait que
        # plus personne ne lit.
        if niveaux_schema(str(chemin)) != attendu:
            griefs.append(f"{etiquette} : niveaux_schema() contredit la "
                          f"lecture directe du pied ou PyArrow")
    for groupe, chunk in zip(meta["groupes"],
                             [entete.metadata.row_group(i)
                              for i in range(entete.metadata.num_row_groups)]):
        if groupe["nb_colonnes"] != chunk.num_columns:
            griefs.append(f"{etiquette} : groupe annonce {groupe['nb_colonnes']} "
                          f"colonnes, PyArrow {chunk.num_columns}")
        if groupe["hauteur"] != chunk.num_rows:
            griefs.append(f"{etiquette} : groupe annonce {groupe['hauteur']} "
                          f"lignes, PyArrow {chunk.num_rows}")

    voulu = signature_pyarrow(chemin)
    obtenu = signature_schema(str(chemin))
    if voulu != obtenu:
        griefs.append(f"{etiquette} : schema divergent\n"
                      f"      PyArrow         : {voulu}\n"
                      f"      lecteur         : {obtenu}")
    return griefs


def heritage_pyarrow() -> list[str]:
    """La branche ConvertedType seul, que PyArrow n'ecrit plus.

    PyArrow 24 ecrit toujours un LogicalType. La table de repli du lecteur est
    donc jouee ici, en alimentant directement la fonction de decision avec des
    elements de schema tels qu'un lecteur de fichier ancien les rencontrerait.
    Un faux eqivalence dans cette table rendrait la signature d'un Parquet
    herite fausse, et donc le manifeste menteur.
    """
    griefs = []

    def feuille(converti: int, logique=None, echelle=None, precision=None):
        return {"type": 1, "repetition": 1, "nom": "c", "nb_enfants": None,
                "converti": converti, "logique": logique,
                "echelle": echelle, "precision": precision,
                "taille_type": None}

    # (ConvertedType, logique attendue) — table de la spec, colonne INT32.
    attendus = [
        (0, "STRING"), (1, "MAP"), (2, "MAP_KEY_VALUE"), (3, "LIST"),
        (4, "ENUM"), (6, "DATE"), (7, "TIME(LOCAL,unites=MILLIS)"),
        (8, "TIME(LOCAL,unites=MICROS)"),
        (9, "TIMESTAMP(LOCAL,unites=MILLIS)"),
        (10, "TIMESTAMP(LOCAL,unites=MICROS)"), (11, "INTEGER(bits=8,non_signe)"),
        (12, "INTEGER(bits=16,non_signe)"), (13, "INTEGER(bits=32,non_signe)"),
        (14, "INTEGER(bits=64,non_signe)"), (15, "INTEGER(bits=8,signe)"),
        (16, "INTEGER(bits=16,signe)"), (17, "INTEGER(bits=32,signe)"),
        (18, "INTEGER(bits=64,signe)"), (19, "JSON"), (20, "BSON"),
        (21, "INTERVAL"),
    ]
    for converti, voulu in attendus:
        obtenu = type_logique(feuille(converti), "heritage")
        if obtenu != voulu:
            griefs.append(f"heritage : ConvertedType {converti} rendu "
                          f"{obtenu!r}, attendu {voulu!r}")
    # DECIMAL herite : les parametres sont hors LogicalType.
    obtenu = type_logique(feuille(5, echelle=2, precision=5), "heritage")
    if obtenu != "DECIMAL(precision=5,echelle=2)":
        griefs.append(f"heritage : DECIMAL rendu {obtenu!r}")
    # LogicalType prime sur ConvertedType, et DECIMAL y porte ses parametres.
    obtenu = type_logique(
        feuille(5, logique=("DECIMAL", {"echelle": 3, "precision": 9}),
                echelle=2, precision=5), "heritage")
    if obtenu != "DECIMAL(precision=9,echelle=3)":
        griefs.append(f"heritage : LogicalType DECIMAL ignore, rendu {obtenu!r}")
    obtenu = type_logique(
        feuille(15, logique=("INTEGER", {"bits": 8, "signe": True})), "heritage")
    if obtenu != "INTEGER(bits=8,signe)":
        griefs.append(f"heritage : LogicalType INTEGER ignore, rendu {obtenu!r}")
    # Aucun balisage : type physique nu.
    obtenu = type_logique(feuille(None), "heritage")
    if obtenu != "AUCUN":
        griefs.append(f"heritage : absence de balisage rendue {obtenu!r}")
    # ConvertedType inconnu : echec bruyant, pas une signature silencieuse.
    try:
        rendu = type_logique(feuille(99), "heritage")
        griefs.append(f"heritage : ConvertedType 99 accepte {rendu!r}")
    except ErreurParquet:
        pass
    return griefs


def jouer() -> list[str]:
    griefs: list[str] = []
    joues = 0

    # 1) L'inventaire vient du CONTRAT, pas d'un glob du depot : ce sont les
    #    octets que le manifeste engage qui doivent etre lisibles.
    lignes = [l.split("\t")
              for l in (ICI / "preuve_manifest.tsv")
              .read_text(encoding="utf-8").splitlines()
              if l and not l.startswith("#")]
    entete = lignes[0]
    lignes = lignes[1:]
    if "role" in entete:
        cle_role = entete.index("role")
    else:
        cle_role = 0
    for ligne in lignes:
        if len(ligne) < 3 or ligne[cle_role] != "fixture":
            continue
        if not ligne[1].endswith(".parquet"):
            continue
        chemin = DEPOT / ligne[2]
        joues += 1
        if not chemin.is_file():
            griefs.append(f"{ligne[1]} : `{ligne[2]}` absent du disque")
            continue
        griefs += controler(chemin, f"contrat {ligne[1]}")
    if joues == 0:
        griefs.append("AUCUN Parquet de contrat teste : le manifeste ne "
                      "declare aucune fixture `.parquet`, la preuve de "
                      "lecture ne prouve rien")
    contrat = joues

    # 2) Controles synthetiques : les types que le contrat ne joue pas encore.
    with tempfile.TemporaryDirectory(prefix="lecture_parquet_") as temporaires:
        repertoire = Path(temporaires)
        for etiquette, chemin in ecrire_controles(repertoire):
            joues += 1
            griefs += controler(chemin, f"controle {etiquette}")

    # 3) Branche heritee, injouable par PyArrow.
    griefs += heritage_pyarrow()

    print(f"Fichiers croises : {joues} ({contrat} fixtures du contrat, "
          f"{joues - contrat} controles synthetiques)")
    return griefs


def principale() -> int:
    griefs = jouer()
    if griefs:
        print(f"ECHEC : lecteur Parquet contredit en {len(griefs)} point(s)")
        for grief in griefs:
            print(f"  - {grief}")
        return 1
    print("OK : hauteurs, groupes, niveaux et schemas identiques entre "
          "lecture_parquet.py (Thrift compact ecrit ici) et PyArrow")
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
