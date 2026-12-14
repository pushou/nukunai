#!/usr/bin/env python3
"""Generateur du fixture `rust-version/tests/report_json_digest.json`.

ROLE
-----
Produire, depuis un rapport JSON de detection kunai, exactement la structure du
fixture de verite terrain `tests/report_json_digest.json`.

SOURCE DE LA VERITE TERRAIN
---------------------------
Le fixture est regenere depuis le rapport JSON produit par le PIPELINE PYTHON de
reference, c'est-a-dire `kunai_py/engine.py` (fonction `write_report`, qui
serialise via `json.dump(report_json(...), fh, indent=1, ensure_ascii=False,
default=str)` — engine.py:1192) applique a l'echantillon :

    ~/Nextcloud/dev/dev_nushell/kunai_py_truth/ab12cd3_sample/events.log.parquet
    scan_ts = 20261212_184302
    -> ~/Nextcloud/dev/dev_nushell/kunai_py_truth/scanresult20261212_184302/
       ab12cd3_connect1_send_data1427.json

C'est CE fichier `.json` Python qui sert d'entree a ce generateur. Le portage
Rust (crate `nukunai_rust`, example `gen_report.rs`) produit un `.json` dont le
contenu est prouve identique hors les 3 champs normalises ci-dessous ; le test
`tests/report_truth_test.rs` recalcule le meme sha256_normalise cote Rust avec
cette meme convention.

CONVENTION DE NORMALISATION (deterministe, figee ici)
-----------------------------------------------------
Seuls les 3 champs dependants de l'horloge ou du chemin sont remplaces par des
marqueurs, et CEUX-SEULS :

    - `generated_at` (racine)  -> marqueur '<generated_at>'
    - `scan_ts`     (racine)   -> marqueur '<scan_ts>'
    - `sample.file`            -> marqueur '<file>'

Tout le reste du document reste INTEGRAL : valeurs, types, et ordre des cles
(dict Python preserve l'ordre ; `json.loads` sans `object_pairs_hook` garde
l'ordre d'origine).

Le sha256 est calcule sur le document normalise serialise avec
`json.dumps(indent=1, ensure_ascii=False, default=str)` (mirror exact de
engine.py:1192), SANS newline final, encodé en UTF-8.

ROLE D'`octets_bruts`
---------------------
`octets_bruts` = taille EN OCTETS du fichier `.json` source AVANT normalisation.
Il documente la taille reelle du rapport Python de verite terrain (551447 octets
pour l'echantillon ab12cd3), et sert de garde anti-drift grossiere. Il
n'intervient PAS dans le calcul du sha256_normalise (qui porte sur le document
normalise, pas sur le brut).

PIEGE DE LA TAILLE BRUTE (a ne pas corriger par un assert)
----------------------------------------------------------
`octets_bruts` n'est PAS comparable a la taille du `.json` produit par le Rust :
le champ `sample.file` porte le chemin de la source, et ce chemin n'a pas la meme
longueur selon l'endroit ou la source est poseee. Exemple, echantillon ab12cd3 :

    Python  : sample.file = 88 caracteres, fichier = 551447 octets
    Rust    : sample.file = 78 caracteres, fichier = 551437 octets  (delta = 10)

La taille brute du cote Rust depend donc du repertoire de travail : l'asserter
reviendrait a tester le nom d'un repertoire temporaire. Ce qui est robuste, et
verrouille quand meme la forme, c'est `octets_normalise` : taille du document
APRES normalisation des 3 champs horloge/chemin, donc identique des deux cotes
(551349 octets pour ab12cd3). Le test l'asserte en plus du sha.

NOTE HISTORIQUE
---------------
Le sha256_normalise present dans le fixture d'origine (613b93a0..., ecrit le
2026-12-12 18:43) etait d'usage unique : sa convention de normalisation n'a
jamais ete versionnee et n'est reproductible par AUCUNE convention testee
(brute-force ~200 conventions, voir journal du coordinateur). Ce fixture est
donc REGENERE par ce generateur avec la convention explicite ci-dessus. Les
champs d'INTEGRITE (octets_bruts, cles_racine, cles_bilan, schema_version,
fam_counts, nb_lignes_par_famille, bilan_totaux) sont inchanges par la
regeneration ; seul sha256_normalise change.

Usage
-----
    python3 gen_json_digest.py <rapport.json> [--ecrire <fixture.json>]
"""
import argparse
import copy
import hashlib
import json
import sys

# Marqueurs de normalisation (convention explicite et figee).
# Construits via chr(60)/chr(62) pour que le code source ne contienne jamais de
# literal complet "<mot>" : les marqueurs sont ainsi impossibles a corrompre.
_O = chr(60)
_C = chr(62)
MARQUEUR_GENERATED_AT = _O + "generated_at" + _C
MARQUEUR_SCAN_TS = _O + "scan_ts" + _C
MARQUEUR_FILE = _O + "file" + _C


def normalise(doc):
    """Retourne une copie de `doc` ou les 3 champs horloge/chemin sont des marqueurs."""
    d = copy.deepcopy(doc)
    d["generated_at"] = MARQUEUR_GENERATED_AT
    d["scan_ts"] = MARQUEUR_SCAN_TS
    d["sample"]["file"] = MARQUEUR_FILE
    return d


def sha256_normalise(doc_normalise):
    """sha256 du document normalise, serialise comme engine.py:1192, sans newline final."""
    s = json.dumps(doc_normalise, indent=1, ensure_ascii=False, default=str)
    return s


def digest_normalise(doc_normalise):
    """(sha256, taille en octets) du document normalise serialise comme engine.py:1192."""
    s = sha256_normalise(doc_normalise)
    return hashlib.sha256(s.encode("utf-8")).hexdigest(), len(s.encode("utf-8"))


def generer(chemin_json):
    """Construit le digest complet a partir d'un fichier rapport JSON."""
    with open(chemin_json, "rb") as f:
        brut = f.read()
    octets_bruts = len(brut)
    doc = json.loads(brut.decode("utf-8"))
    normalise_doc = normalise(doc)
    sha_normalise, octets_normalise = digest_normalise(normalise_doc)
    return {
        "note": (
            "condense de la verite terrain du rapport JSON (kunai_py engine.write_report, "
            "engine.py:1192), regenerate par gen_json_digest.py (convention de normalisation "
            "documentee dans ce script). Les 3 champs dependants de l'horloge ou du chemin "
            "(generated_at, scan_ts, sample.file) sont remplaces par des marqueurs "
            "<generated_at>/<scan_ts>/<file> ; tout le reste est integral. "
            "sha256_normalise = sha256 du document normalise, json.dumps "
            "(indent=1, ensure_ascii=False, default=str), SANS newline final, UTF-8. "
            "octets_bruts = taille du .json source AVANT normalisation. "
            "Ne pas editer a la main."
        ),
        "sha256_normalise": sha_normalise,
        "octets_normalise": octets_normalise,
        "octets_bruts": octets_bruts,
        "cles_racine": list(doc.keys()),
        "cles_bilan": list(doc["bilan"].keys()),
        "schema_version": doc["schema_version"],
        "fam_counts": doc["fam_counts"],
        "nb_lignes_par_famille": {k: len(v) for k, v in doc["families"].items()},
        "bilan_totaux": {k: len(v) for k, v in doc["bilan"].items()},
    }


def main():
    ap = argparse.ArgumentParser(
        description="Generateur du fixture report_json_digest.json.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("json_rapport", help="fichier rapport .json (Python ou Rust)")
    ap.add_argument("--ecrire", metavar="FIXTURE",
                    help="ecrire le digest dans ce fixture (sinon: stdout)")
    args = ap.parse_args()
    digest = generer(args.json_rapport)
    sortie = json.dumps(digest, indent=1, ensure_ascii=False)
    if args.ecrire:
        with open(args.ecrire, "w", encoding="utf-8") as f:
            f.write(sortie + "\n")
        print(f"Fixture ecrit : {args.ecrire}", file=sys.stderr)
    else:
        print(sortie)


if __name__ == "__main__":
    main()
