#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Generateur du fixture `capture_json_digest.json` — projection de la capture.

ROLE
----
La capture de rapport (`tests/readme_gt_sources/scanresult<TS>/`) est la sortie
officielle du pipeline de reference : un `.md`, un `.json`, et un
`detections_<famille>.parquet` par famille non vide. Ce fichier en tire une
PROJECTION DE FAITS, versionnee et lisible par un test Rust sans relire 300 Ko
de rapport : hachatiere des fichiers, nom du rapport, hauteurs et signatures de
schema Parquet, digestes de lignes, convergence JSON/Parquet, lien vers la
source du contrat.

POURQUOI UNE PROJECTION ET PAS UN HASH DES PARQUETS
---------------------------------------------------
Les octets d'un Parquet ne sont pas stables d'une reexecution a l'autre
(ordre des blocs, dictionnaire de compression, meta-donnees d'ecriture,
`created_by`). Hacher ces octets produirait une preuve fausse a la
reproduction. Les faits retenus sont LOGIQUES : nombre de lignes, signature de
schema, digeste du contenu des lignes. Ils sont invariants quand le contenu est
invariant, etils bougent des qu'une ligne, une colonne ou un type change.

CONVENTION DE DIGESTE DE LIGNES (partagee avec Rust et avec le verificateur)
---------------------------------------------------------------------------
Une ligne (dictionnaire `colonne -> valeur`) devient une chaine canonique :

  * les colonnes sont triees par NOM ;
  * chaque colonne s'ecrit `<nom>\x1e<jeton>`, les colonnes sont jointes par
    `\x1f`, la ligne est encodee en UTF-8 ;
  * le jeton depend du type de la valeur :
        chaine   -> `s` + le texte, sans transformation
        booleen  -> `b0` / `b1`            (teste AVANT l'entier : bool est un int)
        entier   -> `i` + decimal signe
        flottant -> `f` + 8 octets IEEE754 little-endian en hex lowercase
        absent   -> `n`
  * les lignes canoniques sont triees lexicographiquement (octets UTF-8),
    jointes par `\n`, le tout encode en UTF-8 ; le sha256 porte sur ces octets.

Le jeton de flottant est l'ENCODAGE BINAIRE du double, pas son impression :
Python imprime `1e-05` la ou Rust imprime `0.00001`, ce qui rendrait le digeste
dependant du langage. L'hexadecimal des octets est identique partout pour un
même double, donc le digeste est un fait sur les DONNEES, pas sur une
bibliotheque de formatage. Le tri des lignes est necessaire : l'ordre des
lignes dans un Parquet depend de l'ecriture, pas de la detection.

CONVENTION DE DIGESTE DU `.json` DE RAPPORT
-------------------------------------------
Identique a celle de `gen_json_digest.py` (rapport de l'echantillon ab12cd3) :
les trois champs dependants de l'horloge ou du chemin sont remplaces par des
marqueurs, et EUX SEULS — `generated_at`, `scan_ts` (racine) et `sample.file`.
Le document est ensuite serialise comme `kunai_py/engine.py`
(`json.dumps(indent=1, ensure_ascii=False, default=str)`) SANS saut de ligne
final, encode en UTF-8. `octets_bruts` et `scan_ts` ne sont pas des faits
contractuels : la taille du rapport depend de la longueur du chemin absolu au
moment du scan, donc d'un repertoire de travail, pas du depot.

LIEN CAPTURE -> SOURCE (mesure, pas saisi)
------------------------------------------
`sample.hash` du `.json` designe le dossier de l'echantillon ; `sample.short_hash`
doit valoir `sample.hash[:7]` ; le nom du fichier de rapport doit valoir la
regle du pipeline (`report_basename` de `kunai_py/engine.py`) recalculee ici :
`<7 premiers caracteres du hash>_<fam><compte>_<fam><compte>...` pour les
familles non vides dans l'ordre du rapport, `no_alert` si aucune. Si
`sample.file` ne designe pas exactement le miroir declare par le contrat pour
cette cle, la capture n'a aucune provenance et ce generateur echoue.

Usage
-----
    python3 rust-version/tests/gen_capture_digest.py [--ecrire <chemin>]
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import re
import struct
import sys
from pathlib import Path

ICI = Path(__file__).resolve().parent
BASE = ICI.parent.parent                     # depot (nukunai)
TESTS = ICI
REP_CAPTURES = TESTS / "readme_gt_sources"
SORTIE = TESTS / "capture_json_digest.json"
REFS = TESTS / "py_all_refs.json"

SCHEMA_VERSION = 1
MOTIF_REP = re.compile(r"^scanresult\d{8}_\d{6}$")
MOTIF_FICHIER = re.compile(r"^detections_(?P<fam>[a-z_]+)\.parquet$")
MOTIF_SHA = re.compile(r"^[0-9a-f]{64}$")
MARQUEUR_GEN = "<generated_at>"
MARQUEUR_TS = "<scan_ts>"
MARQUEUR_FICHIER = "<file>"
# Digeste des lignes quand une famille n'a aucune ligne : sha256 du flux canonique
# vide. Valeur ecrite ici pour qu'un test puisse l'asserter sans chaine magique.
DIGESTE_VIDE = hashlib.sha256(b"").hexdigest()

CONVENTION = {
    "digeste_lignes": (
        "colonnes triees par nom, ecrites `<nom>\\x1e<jeton>` et jointes par "
        "`\\x1f` ; jeton = `s`+texte | `b0`/`b1` | `i`+decimal | "
        "`f`+8 octets IEEE754 little-endian en hex | `n` si absent ; lignes "
        "triees lexicographiquement, jointes par `\\n`, encodees UTF-8, sha256"
    ),
    "digeste_json": (
        "champs `generated_at`, `scan_ts` (racine) et `sample.file` remplaces "
        "par des marqueurs, puis `json.dumps(indent=1, ensure_ascii=False, "
        "default=str)` sans saut de ligne final, encode UTF-8, sha256"
    ),
    "nom_rapport": (
        "`<hash[:7]>_` + `_`.join(f`{fam}{n}` pour les familles non vides dans "
        "l'ordre du rapport), `no_alert` si aucune famille non vide "
        "(reimplmentation de `report_basename` de kunai_py/engine.py)"
    ),
    "signature_parquet": (
        "`nom:physique:logique` par colonne de feuille, separes par `;` "
        "(lecture du pied de page Thrift compact par `lecture_parquet.py`)"
    ),
    "digeste_vide": DIGESTE_VIDE,
}


class ErreurCapture(Exception):
    """La capture est incomplete, incoherente ou sans provenance."""


def sha256_octets(octets: bytes) -> str:
    return hashlib.sha256(octets).hexdigest()


def lire_json(chemin: Path):
    return json.loads(chemin.read_text(encoding="utf-8"))


def jeton_canonique(valeur) -> str:
    """Jeton d'une valeur de cellule, independant du langage d'impression."""
    if valeur is None:
        return "n"
    # bool avant int : en Python `True` est un int, et il faut `b1`, pas `i1`.
    if isinstance(valeur, bool):
        return "b1" if valeur else "b0"
    if isinstance(valeur, int):
        return f"i{valeur}"
    if isinstance(valeur, float):
        if math.isnan(valeur) or math.isinf(valeur):
            raise ErreurCapture(
                f"valeur flottante non finie {valeur!r} : pas d'encodage "
                "IEEE754 canonique comparable entre langages")
        return "f" + struct.pack("<d", valeur).hex()
    if isinstance(valeur, str):
        return "s" + valeur
    raise ErreurCapture(
        f"type de cellule non canonique : {type(valeur).__name__} {valeur!r}")


def ligne_canonique(ligne: dict) -> bytes:
    parties = []
    for nom in sorted(ligne):
        if not isinstance(nom, str):
            raise ErreurCapture(f"nom de colonne non textuel : {nom!r}")
        if "\x1e" in nom or "\x1f" in nom or "\n" in nom:
            raise ErreurCapture(f"nom de colonne contenant un separateur : {nom!r}")
        parties.append(f"{nom}\x1e{jeton_canonique(ligne[nom])}")
    return "\x1f".join(parties).encode("utf-8")


def digeste_lignes(lignes: list[dict]) -> str:
    canoniques = sorted(ligne_canonique(l) for l in lignes)
    return sha256_octets(b"\n".join(canoniques))


def nom_rapport_attendu(hash_: str, fam_counts: dict[str, int]) -> str:
    """Reimplmentation independente de `report_basename` (kunai_py/engine.py)."""
    sig = "_".join(f"{fam}{n}" for fam, n in fam_counts.items() if n > 0)
    return f"{hash_[:7]}_{sig if sig else 'no_alert'}"


def normaliser_json(donnees: dict) -> dict:
    """Copie avec les trois champs horloge/chemin remplaces par des marqueurs."""
    for cle in ("generated_at", "scan_ts"):
        if cle not in donnees:
            raise ErreurCapture(f"champ racine absent du rapport : `{cle}`")
    echantillon = donnees.get("sample")
    if not isinstance(echantillon, dict) or "file" not in echantillon:
        raise ErreurCapture("champ `sample.file` absent du rapport")
    copie = dict(donnees)
    copie["generated_at"] = MARQUEUR_GEN
    copie["scan_ts"] = MARQUEUR_TS
    copie["sample"] = dict(echantillon, file=MARQUEUR_FICHIER)
    return copie


def serialiser_normalise(donnees: dict) -> bytes:
    return json.dumps(donnees, indent=1, ensure_ascii=False,
                      default=str).encode("utf-8")


def lire_parquet(chemin: Path) -> tuple[int, str, list[dict]]:
    """Hauteur, signature de schema et lignes, par le lecteur Thrift autonome.

    Le lecteur de pied de page `lecture_parquet.py` ne lit PAS les blocs de
    donnees : il donne la hauteur (fait structurel) et la signature. Les lignes
    viennent de la bibliotheque Parquet de reference du depot (pyarrow), qui
    sert de SECOND chemin de lecture : le verificateur, lui, comparera les deux.
    Ici on s'appuie sur pyarrow pour les valeurs, et sur la hauteur du pied de
    page pour le controle croise immediate.
    """
    import lecture_parquet as lp
    import pyarrow.parquet as pq

    hauteur_pied = lp.hauteur_parquet(str(chemin))
    signature = lp.signature_schema(str(chemin))
    table = pq.read_table(str(chemin))
    colonnes = table.column_names
    lignes = []
    for indice in range(table.num_rows):
        lignes.append({
            nom: table[nom][indice].as_py() for nom in colonnes
        })
    if table.num_rows != hauteur_pied:
        raise ErreurCapture(
            f"{chemin.name} : le pied de page annonce {hauteur_pied} ligne(s), "
            f"la table en contient {table.num_rows}")
    return hauteur_pied, signature, lignes


def examiner_capture(dossier: Path, cle_contraite: dict[str, str]) -> dict:
    """Tous les faits d'une capture, sans rien faire confiance d'un autre fichier.

    `cle_contraite` mappe l'identifiant de source (hash complet) vers la cle du
    contrat, pour exiger que la capture porte une provenance declaree.
    """
    if not MOTIF_REP.match(dossier.name):
        raise ErreurCapture(f"dossier de capture au nom hors forme : {dossier.name}")

    jsons = sorted(p for p in dossier.iterdir() if p.suffix == ".json")
    mds = sorted(p for p in dossier.iterdir() if p.suffix == ".md")
    parquets = sorted(p for p in dossier.iterdir() if p.suffix == ".parquet")
    autres = sorted(p for p in dossier.iterdir()
                    if p.suffix not in (".json", ".md", ".parquet"))
    if autres:
        raise ErreurCapture(
            f"{dossier.name} : fichier(s) etranger(s) a une capture : "
            + ", ".join(p.name for p in autres))
    if len(jsons) != 1:
        raise ErreurCapture(
            f"{dossier.name} : {len(jsons)} rapport(s) `.json`, forme attendue : 1")
    if len(mds) != 1:
        raise ErreurCapture(
            f"{dossier.name} : {len(mds)} rapport(s) `.md`, forme attendue : 1")

    chemin_json = jsons[0]
    chemin_md = mds[0]
    rapport = lire_json(chemin_json)
    for cle_obligatoire in ("schema_version", "generated_at", "scan_ts",
                            "sample", "fam_counts", "families", "bilan"):
        if cle_obligatoire not in rapport:
            raise ErreurCapture(
                f"{chemin_json.name} : cle racine absente `{cle_obligatoire}`")

    echantillon = rapport["sample"]
    hash_ = echantillon.get("hash")
    court = echantillon.get("short_hash")
    if not isinstance(hash_, str) or not MOTIF_SHA.match(hash_):
        raise ErreurCapture(
            f"{chemin_json.name} : `sample.hash` n'est pas un sha256 hex : {hash_!r}")
    if court != hash_[:7]:
        raise ErreurCapture(
            f"{chemin_json.name} : `sample.short_hash` = {court!r}, "
            f"attendu {hash_[:7]!r} (7 premiers caracteres du hash)")
    if scan_ts := rapport.get("scan_ts"):
        if dossier.name != f"scanresult{scan_ts}":
            raise ErreurCapture(
                f"{dossier.name} : `scan_ts` = {scan_ts!r} ne correspond pas au "
                "nom du dossier")

    # Le nom du fichier n'est pas libre : il est DERIVE du hash et des comptes.
    attendu = nom_rapport_attendu(hash_, rapport["fam_counts"])
    if chemin_json.stem != attendu or chemin_md.stem != attendu:
        raise ErreurCapture(
            f"{dossier.name} : nom du rapport = {chemin_json.stem!r}, "
            f"la regle du pipeline donne {attendu!r}")

    # fam_counts / families : deux comptages du meme objet.
    familles = rapport["families"]
    comptes = rapport["fam_counts"]
    if list(familles) != list(comptes):
        raise ErreurCapture(
            f"{chemin_json.name} : `families` et `fam_counts` n'ont pas les memes "
            f"cles ({len(familles)} contre {len(comptes)})")
    ecarts = [f"{fam}: json {len(familles[fam])} vs compte {comptes[fam]}"
              for fam in familles if len(familles[fam]) != comptes[fam]]
    if ecarts:
        raise ErreurCapture(
            f"{chemin_json.name} : `fam_counts` contredit par les lignes JSON : "
            + "; ".join(ecarts))

    # Le lien capture -> miroir doit etre celui que le contrat declare.
    fichier_source = Path(str(echantillon.get("file", "")))
    if fichier_source.parent.name != hash_:
        raise ErreurCapture(
            f"{chemin_json.name} : `sample.file` ne porte pas le hash de la "
            f"source dans son dossier : {fichier_source}")
    if hash_ not in cle_contraite:
        raise ErreurCapture(
            f"{dossier.name} : la source {hash_} n'est la cle d'aucun contrat "
            "(py_all_refs.json) : capture sans provenance declaree")
    miroir = cle_contraite[hash_]
    if fichier_source.name != Path(miroir).name:
        raise ErreurCapture(
            f"{dossier.name} : `sample.file` = {fichier_source.name}, alors que "
            f"le contrat declare le miroir {Path(miroir).name} pour {hash_[:7]}")
    if not Path(miroir).is_file():
        raise ErreurCapture(
            f"{dossier.name} : le miroir declare {miroir} est absent du depot")

    # Parquets : un par famille non vide, et seulement pour celles-la.
    parquets_par_fam = {}
    for chemin in parquets:
        m = MOTIF_FICHIER.match(chemin.name)
        if not m:
            raise ErreurCapture(
                f"{dossier.name} : Parquet hors forme : {chemin.name}")
        parquets_par_fam[m.group("fam")] = chemin
    vides = {fam for fam, n in comptes.items() if n == 0}
    pour_vides = sorted(set(parquets_par_fam) & vides)
    if pour_vides:
        raise ErreurCapture(
            f"{dossier.name} : Parquet(s) pour une famille a zero ligne : "
            + ", ".join(pour_vides))
    manquants = sorted(fam for fam, n in comptes.items()
                       if n > 0 and fam not in parquets_par_fam)
    if manquants:
        raise ErreurCapture(
            f"{dossier.name} : famille(s) non vide(s) sans Parquet : "
            + ", ".join(manquants))

    faits_familles: dict[str, dict] = {}
    for fam in familles:
        compte = comptes[fam]
        lignes_json = familles[fam]
        digeste_json = digeste_lignes(lignes_json)
        if fam in parquets_par_fam:
            chemin = parquets_par_fam[fam]
            hauteur, signature, lignes_pq = lire_parquet(chemin)
            digeste_pq = digeste_lignes(lignes_pq)
            if hauteur != compte:
                raise ErreurCapture(
                    f"{dossier.name}/{chemin.name} : {hauteur} ligne(s), "
                    f"`fam_counts` annonce {compte}")
            colonnes_pq = sorted(lignes_pq[0]) if lignes_pq else []
            colonnes_json = sorted(lignes_json[0]) if lignes_json else []
            if colonnes_pq != colonnes_json:
                raise ErreurCapture(
                    f"{dossier.name}/{chemin.name} : colonnes differentes du JSON : "
                    f"Parquet {colonnes_pq} / JSON {colonnes_json}")
            if digeste_pq != digeste_json:
                raise ErreurCapture(
                    f"{dossier.name}/{chemin.name} : le contenu des lignes du "
                    "Parquet ne vaut pas celui du JSON (digestes differents)")
            fait = {
                "attendu": compte,
                "lignes_json": len(lignes_json),
                "lignes_parquet": hauteur,
                "fichier_parquet": chemin.name,
                "octets_parquet": chemin.stat().st_size,
                "sha256_parquet": sha256_octets(chemin.read_bytes()),
                "signature_parquet": signature,
                "digeste_lignes": digeste_pq,
                "convergence": "identique",
            }
        else:
            if lignes_json:
                raise ErreurCapture(
                    f"{dossier.name} : famille {fam} vide mais avec des lignes")
            fait = {
                "attendu": 0,
                "lignes_json": 0,
                "lignes_parquet": 0,
                "fichier_parquet": None,
                "octets_parquet": None,
                "sha256_parquet": None,
                "signature_parquet": None,
                "digeste_lignes": DIGESTE_VIDE,
                "convergence": "aucun parquet",
            }
        faits_familles[fam] = fait

    octets_json = chemin_json.read_bytes()
    normalise = serialiser_normalise(normaliser_json(rapport))
    rubriques = rubriques_md(chemin_md)
    ecarts_md = [f"{fam}: md {rubriques[fam]} vs json {comptes[fam]}"
                 for fam in rubriques if fam not in comptes
                 or rubriques[fam] != comptes[fam]]
    if ecarts_md:
        raise ErreurCapture(
            f"{dossier.name} : les rubriques du `.md` contredisent le JSON : "
            + "; ".join(ecarts_md))

    return {
        "dossier": dossier.name,
        "identifiant": hash_,
        "cle_contrat": hash_[:7],
        "nom_rapport": attendu,
        "fichiers": {
            "md": chemin_md.name,
            "json": chemin_json.name,
            "parquet": [chemin.name for _, chemin in sorted(parquets_par_fam.items())],
        },
        "octets_json_bruts": len(octets_json),
        "octets_md_bruts": chemin_md.stat().st_size,
        "schema_version": rapport["schema_version"],
        "octets_json_normalise": len(normalise),
        "sha256_json_normalise": sha256_octets(normalise),
        "sha256_md": sha256_octets(chemin_md.read_bytes()),
        "miroir_source": miroir,
        "familles": faits_familles,
        "rubriques_md": rubriques,
        "cles_racine": sorted(rapport),
        "cles_bilan": sorted(rapport["bilan"])
        if isinstance(rapport["bilan"], dict) else [],
        "bilan_totaux": {
            cle: len(val) if isinstance(val, list) else 0
            for cle, val in (rapport["bilan"].items()
                             if isinstance(rapport["bilan"], dict) else [])
        },
    }


def rubriques_md(chemin: Path) -> dict[str, int]:
    """Comptes annonces par les rubriques `## <fam> — <n> alerts` du rapport.

    Le `.md` borne les lignes AFFICHEES a 25 par famille (max_rows du rendu) :
    ses tableaux ne sont donc pas le contenu integral. Ses RUBRIQUES, elles,
    annoncent le compte reel de chaque famille, y compris les familles vides :
    c'est le fait exploitable, et il doit coller au JSON.
    """
    rubriques: dict[str, int] = {}
    for ligne in chemin.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^## ([a-z_]+) — (\d+) alerts?$", ligne)
        if m:
            if m.group(1) in rubriques:
                raise ErreurCapture(
                    f"{chemin.name} : rubrique `## {m.group(1)}` en double")
            rubriques[m.group(1)] = int(m.group(2))
    if not rubriques:
        raise ErreurCapture(
            f"{chemin.name} : aucune rubrique de famille ; le rapport n'est pas "
            "de la forme attendue")
    return rubriques


def miroirs_des_sources() -> dict[str, str]:
    """identifiant de source -> chemin du miroir declare par py_all_refs.json.

    `py_all_refs.json` ne stocke que des compteurs par cle courte ; le lien vers
    l'exemplaire est porteur du nom de dossier (hash complet). On retrouve ce
    dossier sous `readme_gt_sources/` ou `sources_preuves/`, par le nom du
    miroir attendu.
    """
    refs = lire_json(REFS)
    miroirs = {}
    for cle in sorted(refs):
        candidats = []
        for racine in (REP_CAPTURES, TESTS / "sources_preuves",
                       BASE / "logs" / "ngsoti"):
            if not racine.is_dir():
                continue
            for dossier in sorted(racine.iterdir()):
                if not dossier.is_dir():
                    continue
                if dossier.name != cle and not dossier.name.startswith(cle):
                    continue
                if MOTIF_REP.match(dossier.name):
                    continue      # un dossier de capture n'est pas un miroir
                for nom in ("kunai.jsonl.gz", "kunai.parquet.gz"):
                    if (dossier / nom).is_file():
                        candidats.append((dossier / nom).relative_to(BASE).as_posix())
        if candidats:
            miroirs[dossier_identifiant(candidats[0])] = candidats[0]
    return miroirs


def dossier_identifiant(relatif: str) -> str:
    nom = Path(relatif).parent.name.split("@@")[0]
    return nom if MOTIF_SHA.match(nom) else nom


def principale() -> int:
    argparse.ArgumentParser(description=__doc__).parse_args()
    if not REP_CAPTURES.is_dir():
        print(f"ECHEC : aucun dossier de capture sous "
              f"{REP_CAPTURES.relative_to(BASE)}")
        return 1
    captures = sorted(d for d in REP_CAPTURES.iterdir()
                      if d.is_dir() and MOTIF_REP.match(d.name))
    if not captures:
        print(f"ECHEC : {REP_CAPTURES.relative_to(BASE)} ne contient aucun dossier "
              "de capture de la forme `scanresult<AAAAMMJJ>_<HHMMSS>`")
        return 1

    # Provenance : seules des sources connues du contrat. La liste est etablie
    # par les dossiers de miroirs, pas par ce que la capture pretend.
    provenances: dict[str, str] = {}
    for relatif in miroirs_des_sources().values():
        identifiant = Path(relatif).parent.name.split("@@")[0]
        provenances[identifiant] = relatif

    projets, erreurs = [], []
    for dossier in captures:
        try:
            projets.append(examiner_capture(dossier, provenances))
        except ErreurCapture as exc:
            erreurs.append(str(exc))
    if erreurs:
        print("ECHEC : capture(s) de rapport non conformes :")
        for e in erreurs:
            print(f"  {e}")
        return 1

    projection = {
        "schema_version": SCHEMA_VERSION,
        "convention": CONVENTION,
        "nb_captures": len(projets),
        "captures": projets,
    }
    texte = json.dumps(projection, indent=1, ensure_ascii=False,
                       sort_keys=True) + "\n"
    SORTIE.write_text(texte, encoding="utf-8")
    print(f"ecrit {SORTIE.relative_to(BASE)} : {len(projets)} capture(s), "
          f"{sum(len(c['familles']) for c in projets)} famille(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
