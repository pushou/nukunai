#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Manifeste des preuves — GENERATEUR.

`preuve_manifest.tsv` est le seul endroit où un test d'intégration Rust a le
droit de chercher une entrée de preuve. Il n'est pas saisi à la main : chaque
ligne est dérivée de faits du dépôt (contenu des contrats, octets des miroirs,
`git ls-files`, littéraux des sources Rust), et `check_manifeste_preuves.py` est
un SECOND programme qui recalcule les mêmes faits par un chemin indépendant et
peut donc CONTREDIRE celui-ci. Aucun rôle, aucun hash, aucun total n'est choisi
par un humain.

Dix colonnes, séparateur tab, en-tête sur la ligne qui suit les commentaires :

  type     `source` (entrée lue par les moteurs) | `fixture` (contrat ou
           fixture de lignes lu tel quel) | `attente` (total numérique)
  cle      clé logique : clé de source, chemin de fixture relatif à tests/, ou
           nom d'attente
  fichier  chemin relatif au dépôt, ou `-` pour une attente
  format   jsonl.gz | parquet.gz | json | tsv | md | script | parquet | -
  octets   taille des octets du fichier listé dans `fichier`
  sha256   sha256 de CES OCTETS-là
  contenu  sha256 des octets DECOMPRESSÉS d'un miroir, sinon `-`
  suivi    `oui` si git versionne ce chemin, `non` sinon (mesuré, pas déclaré)
  roles    programmes obliges de trouver cette ligne. Un role est la preuve
           qu'UN PROGRAMME cite ce fichier dans son code : `cli`, `report`,
           `truth`, `convergence`, `bruit`, `lignes`, `regles`, `config`,
           `chargement` pour les tests Rust ; `parite`, `parite_contredit`,
           `gt_manifeste`, `gt_audit`, `gt_comparaison` pour les verificateurs
           Python. Un fichier que personne ne lit est une fixture morte : le
           generateur sort en code 1. Pour une ligne `source`, voir la REGLE
           DES ROLES plus bas : une cle de contrat n'a aucun role litteral
           possible, donc ses roles viennent de son adhesion a des contrats
           eux-memes cites par les programmes.
  source   pour une fixture fabriquée : la clé de la source dont elle derive,
           sinon `-`

Règles que ce générateur s'interdit d'enfreindre :

  * une source référencée par un contrat sans exemplaire suivi par git n'est
    jamais avalée silencieusement : le générateur sort en code 1 et l'attente
    `nb_sources_avec_entree` reste en dessous de `nb_sources_attendues` ;
  * un miroir n'est recevable que sous un répertoire nommé par le sha complet de
    la source et sous un nom de fichier imposé : un fichier homonyme posé
    n'importe où ne prouverait rien ;
  * `suivi` vient de `git ls-files`, jamais d'une convention : une fixture non
    versionnée est signalée comme telle, donc non garantie sur un clone propre.

CAPTURE DE RAPPORT VERSIONNEE (`scanresult<TS>/`)
-------------------------------------------------
La sortie officielle du pipeline de reference — le dossier que l'outil depose a
cote de l'echantillon qu'il a analyse — est une preuve de premier plan, pas un
sous-produit que chaque test irait chercher a sa main. Elle est donc declaree
fichier par fichier :

  * `fixture <cle>/rapport/<nom>` pour le `.md`, le `.json` et chaque
    `detections_<famille>.parquet` du dossier `scanresult<TS>/` ;
  * `fixture <cle>/rapport/digeste.json` : projection normalisee du `.json` de
    rapport, pour qu'un test de rapport compare des faits sans re-empreinter
    551 Ko a chaque execution ;
  * attentes `nb_captures_versionnees`, `nb_fichiers_capture`,
    `nb_sources_avec_capture`.

Le LIEN capture -> source n'est pas saisi : il est mesure dans le `.json` de la
capture (`sample.hash` = nom du dossier de l'echantillon = dossier du miroir
declare par le contrat). Une capture dont `sample.hash` ne designe aucune cle de
contrat est refusee par le generateur : elle serait un objet sans provenance.

Convention de normalisation du `.json` de rapport (partagee avec
`check_manifeste_preuves.py`, qui la REIMPLEMENT a sa facon) : les trois champs
dependants de l'horloge ou du chemin (`generated_at`, `scan_ts`, `sample.file`)
sont remplaces par des marqueurs, puis le document est serialise comme le fait
`kunai_py/engine.py` (`json.dumps(indent=1, ensure_ascii=False)`) SANS saut de
ligne final, encode en UTF-8 ; le sha256 porte sur ces octets. `octets_bruts`
et `scan_ts` sont ABSENTS du digest de capture : la taille brute depend de la
longueur du chemin absolu au moment du scan, donc n'est pas reproductible depuis
un clone propre, et l'horodatage n'est pas un fait sur lequel on peut statuer.

Usage : python3 rust-version/tests/gen_manifeste_preuves.py
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import re
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent.parent
TESTS = BASE / "rust-version" / "tests"
OUT = TESTS / "preuve_manifest.tsv"

REFS = TESTS / "py_all_refs.json"
BRUIT = TESTS / "noise_refs.json"
BRUIT_BASELINE = TESTS / "noise_baseline.json"
GT = TESTS / "readme_gt.json"
REGISTRE = TESTS / "readme_gt_sources.tsv"
REGLES = TESTS / "regles_conversion.tsv"
HARNESS = TESTS / "gen_readme_gt.sh"
PARITE = TESTS / "parite_rust_nu.tsv"
CFG_REFS = TESTS / "cfg_profiles_refs.json"
MD_REF = TESTS / "report_md_ref.md"
JSON_DIGEST = TESTS / "report_json_digest.json"
ROWS = TESTS / "py_rows"
ROWS_MANIFEST = ROWS / "manifest.json"

# Dossier des captures de rapport versionnees, et forme imposee du nom de leur
# dossier : `scanresult<AAAAMMJJ>_HHMMSS`, l'horodatage de la campagne de scan.
CAPTURE_REP = TESTS / "readme_gt_sources"
MOTIF_REP_CAPTURE = re.compile(r"^scanresult\d{8}_\d{6}$")
# Le digest n'est pas un produit du pipeline : c'est une projection DERIVEE du
# `.json` de rapport, regeneree ici, versionnee, et recalculee independamment
# par le verificateur. Son nom de fichier est donc impose, pas libre.
DIGEST_CAPTURE = TESTS / "capture_json_digest.json"
MOTIF_FAMILLE_CAPTURE = re.compile(r"^detections_(?P<fam>[a-z_]+)\.parquet$")
# Une capture n'est pas un dossier au contenu libre : exactement un `.md`, un
# `.json`, et un Parquet par famille NON vide. Le nom des deux rapports n'est
# pas choisi par l'operateur mais DERIVE du hash et des comptes de familles,
# regle que `kunai_py/engine.py` appelle `report_basename`.
MOTIF_RUBRIQUE_MD = re.compile(r"^## ([a-z_]+) \u2014 (\d+) alerts?$")
CLE_FIXTURE_CAPTURE = "rapport"
MOTIF_SHA_CAPTURE = re.compile(r"^[0-9a-f]{64}$")

ENTETES = ["type", "cle", "fichier", "format", "octets", "sha256", "contenu",
           "suivi", "roles", "source"]

# Nom imposé d'un miroir, et emplacements où il a le droit de vivre. Un miroir
# n'est pas « un fichier qui ressemble à la source » : c'est un blob git dont le
# répertoire porte le sha complet de la source et dont le nom est fixé ici.
MIROIRS = {
    "jsonl.gz": "kunai.jsonl.gz",
    "parquet.gz": "kunai.parquet.gz",
}
REP_MIROIRS = [TESTS / "readme_gt_sources", TESTS / "sources_preuves",
               BASE / "logs" / "ngsoti"]

# Rôle porté par chaque source de test Rust. Fait : le rôle n'est attribué à un
# fichier que si le test l'écrit littéralement dans son code (voir usage_rust).
ROLE_TEST = {"cli_test.rs": "cli", "report_test.rs": "report",
             "report_truth_test.rs": "truth", "convergence_test.rs": "convergence",
             "rows_test.rs": "lignes", "rules_test.rs": "regles",
             "cfg_parity_test.rs": "config", "load_test.rs": "chargement"}

# Verificateurs Python du dépôt. Leur rôle compte aussi : `readme_gt.json`
# n'est lu par AUCUN test Rust, seulement par l'auditerie Python. Laisser un
# contrat sans lecteur passer inapercu est la porte d'entrée des fixtures
# mortes, donc le role est mesure sur les deux langages.
ROLE_PY = {"gen_parite_rust_nu.py": "parite", "check_parite_rust_nu.py": "parite",
           "test_verificateur_contredit.py": "parite_contredit",
           "gen_readme_gt_manifest.py": "gt_manifeste",
           "audit_readme_gt.py": "gt_audit", "cmp_readme_gt.py": "gt_comparaison",
           "gen_readme_gt.sh": "gt_capture",
           # Le lecteur qui fabrique la projection des faits logiques de capture :
           # il cite `capture_json_digest.json` en clair, donc en est le lecteur
           # identifie (avec le verificateur, qui le relit a son tour).
           "gen_capture_digest.py": "capture"}

# REGLE DES ROLES D'UNE LIGNE `source` (mesurée, pas déclarée).
#
# Une cle de contrat n'est ecrite en clair dans AUCUN test : `15e6723` n'a donc
# aucun role litteral possible. Lui preter `cli,report,truth` sous pretexte
# qu'un repertoire du depot porte son sha serait une affirmation creuse, et
# c'est exactement ce que le verificateur independent rejetait. Le role d'une source
# vient de son ADHESION A UN CONTRAT, adhesion qui n'est credible que si le
# programme cense charger la source cite lui-meme le contrat qui la designe :
#
#   convergence  cle designee par py_all_refs.json      ET convergence_test.rs cite ce contrat
#   lignes       cle designee par py_rows/manifest.json ET rows_test.rs cite ce contrat
#   bruit        cle designee par noise_refs.json       ET convergence_test.rs cite ce contrat
#   cli/report/truth  identifiant de la source couvert par des cas README ET le
#                     test cite le manifeste lui-meme : sans cette citation le
#                     test ne peut charger aucune source, donc le role est
#                     RETIRE, pas claim.
#   capture           une capture de rapport versionnee est DECLAREE pour cette
#                     cle (lien `sample.hash` -> ligne `source`) ET le test de
#                     capture cite le manifeste : un dossier de capture que
#                     personne ne confronte au contrat n'est qu'un encombrant.
#
# `check_manifeste_preuves.py` re-derive la meme regle avec ses propres
# analyseurs et sa propre lecture de HEAD : une divergence rougit.
ROLE_CONTRAT = {"convergence": ("py_all_refs.json", "convergence_test.rs"),
                "lignes": ("py_rows/manifest.json", "rows_test.rs"),
                "bruit": ("noise_refs.json", "convergence_test.rs")}
ROLE_README = {"cli": "cli_test.rs", "report": "report_test.rs",
               "truth": "report_truth_test.rs"}
# Role de capture : le test Rust qui materialise une capture depuis le contrat et
# confronte ses faits logiques aux attentes. Comme cli/report/truth, il exige la
# citation litterale du manifeste ; sans elle, le role est RETIRE.
ROLE_CAPTURE = "capture_test.rs"
MANIFESTE_NOM = "preuve_manifest.tsv"
# Ordre canonique : generateur et verificateur ecrivent la meme chaine sans que
# l'un recopie l'autre.
ORDRE_ROLES_SOURCE = ["convergence", "lignes", "bruit", "capture",
                      "cli", "report", "truth"]

EXTENSIONS = ("json", "tsv", "md", "parquet", "gz", "sh", "jsonl", "log")
# `$REPO/rust-version/tests/readme_gt_sources.tsv` est une citation authentique
# de gen_readme_gt.sh : le motif doit accepter `$` et `{}` dans le chemin, sinon
# le generateur sous-compte un role que le verificateur, lui, voit.
MOTIF_FICHIER = re.compile(
    r'["\x27]([A-Za-z0-9_.{}/$-]+\.(?:' + "|".join(EXTENSIONS) + r'))["\x27]')


def sha256_octets(octets: bytes) -> str:
    return hashlib.sha256(octets).hexdigest()


def lire_json(chemin: Path):
    return json.loads(chemin.read_text(encoding="utf-8"))


def suivi_par_git(relatif: str) -> bool:
    """Fait git : ce chemin est-il dans l'index ? (jamais déduit d'un .gitignore)"""
    r = subprocess.run(["git", "-C", str(BASE), "ls-files", "--error-unmatch", relatif],
                       capture_output=True)
    return r.returncode == 0


def cas_readme() -> dict:
    """Les cas de `readme_gt.json`, sans ses cinq cles de metadonnees.

    Le fichier melange cas et meta (`_entrees`, `_sources`, `_provenance`,
    `_edition`, `_regles`) : compter les cles brutes annoncerait 219 cas pour
    214 reels.
    """
    donnees = lire_json(GT)
    return {k: v for k, v in donnees.items() if not k.startswith("_")}


def cles_sources_readme() -> set[str]:
    """Identifiants de source reels des cas README (2e champ de la cle @@).

    Seule la deuxieme composante d'une cle a au moins deux champs est un
    identifiant de source ; les cas d'aide ou d'erreur n'en ont pas.
    """
    ids = set()
    for cle in cas_readme():
        champs = cle.split("@@")
        if len(champs) >= 2 and len(champs[1]) == 64:
            ids.add(champs[1])
    return ids


def nb_cas_readme() -> int:
    return len(cas_readme())


# =====================================================================
# ---- CAPTURE DE RAPPORT VERSIONNEE : forme, lien, faits logiques ----
# =====================================================================

def nom_rapport_derive(identifiant: str, comptes: dict[str, int]) -> str:
    """Nom ATTENDU des deux rapports d'une capture : la regle du pipeline de
    reference (`report_basename` de kunai_py/engine.py), reimplementee ici.

    Le nom n'est pas un choix d'operateur : il est fonction du hash de la
    source et des comptes de familles. Un fichier renomme a la main casse donc
    la provenance, et le generateur le refuse.
    """
    sig = "_".join(f"{fam}{n}" for fam, n in comptes.items() if n > 0)
    return f"{identifiant[:7]}_{sig if sig else 'no_alert'}"


def rubriques_md(chemin: Path) -> dict[str, int]:
    """Comptes annonces par les rubriques `## <fam> — <n> alerts` du `.md`.

    Le rapport markdown borne les lignes AFFICHEES a 25 par famille : ses
    tableaux ne sont pas le contenu integral. Ses rubriques, elles, annoncent
    le compte reel de CHAQUE famille, y compris les vides : c'est le seul fait
    du `.md` comparable au JSON, et il doit coller.
    """
    rubriques: dict[str, int] = {}
    for ligne in chemin.read_text(encoding="utf-8").splitlines():
        m = MOTIF_RUBRIQUE_MD.match(ligne)
        if not m:
            continue
        if m.group(1) in rubriques:
            raise ValueError(f"{chemin.name} : rubrique `{m.group(1)}` en double")
        rubriques[m.group(1)] = int(m.group(2))
    if not rubriques:
        raise ValueError(
            f"{chemin.name} : aucune rubrique de famille ; le rapport n'est pas "
            "de la forme `## <famille> — <compte> alerts`")
    return rubriques


def inventaire_capture(dossier: Path):
    """Forme imposee d'un dossier de capture : 1 `.json`, 1 `.md`, des Parquet.

    Rend (rapport JSON, chemin `.md`, Parquet indexes par famille). Tout fichier
    etranger a ces trois formes, tout rapport en double, tout Parquet hors forme
    est une ERREUR : un objet que le contrat ne peut pas nommer ne peut pas
    etre prouve.
    """
    if not MOTIF_REP_CAPTURE.match(dossier.name):
        raise ValueError(f"dossier de capture au nom hors forme : {dossier.name}")
    jsons = sorted(p for p in dossier.iterdir() if p.suffix == ".json")
    mds = sorted(p for p in dossier.iterdir() if p.suffix == ".md")
    parquets: dict[str, Path] = {}
    etrangers = []
    for chemin in sorted(dossier.iterdir()):
        if not chemin.is_file() or chemin.suffix in (".json", ".md"):
            continue
        m = MOTIF_FAMILLE_CAPTURE.match(chemin.name)
        if m:
            parquets[m.group("fam")] = chemin
        else:
            etrangers.append(chemin)
    if etrangers:
        raise ValueError(
            f"{dossier.name} : fichier(s) etranger(s) a une capture de rapport : "
            + ", ".join(p.name for p in etrangers))
    if len(jsons) != 1:
        raise ValueError(
            f"{dossier.name} : {len(jsons)} rapport(s) `.json` ; une capture "
            "comporte exactement un rapport JSON")
    if len(mds) != 1:
        raise ValueError(
            f"{dossier.name} : {len(mds)} rapport(s) `.md` ; une capture "
            "comporte exactement un rapport markdown")
    return jsons[0], mds[0], parquets


def dossiers_de_capture() -> list[Path]:
    if not CAPTURE_REP.is_dir():
        return []
    return [d for d in sorted(CAPTURE_REP.iterdir())
            if d.is_dir() and MOTIF_REP_CAPTURE.match(d.name)]


def projection_de_capture() -> dict[str, dict]:
    """Les faits LOGIQUES de capture, lus dans `capture_json_digest.json`.

    Ce fixture est regenere par `gen_capture_digest.py` (lecture du pied de page
    Thrift par `lecture_parquet.py` + bibliotheque Parquet de reference). Le
    generateur de manifeste n'invente pas ces faits : il les lit, et exige qu'ils
    existent. Sans projection, une capture n'a ni hauteur, ni signature de
    schema, ni digeste de lignes : il ne reste que des octets, et des octets de
    Parquet ne sont pas reproductibles a la reexecution.
    """
    if not DIGEST_CAPTURE.is_file():
        raise ValueError(
            f"{DIGEST_CAPTURE.relative_to(BASE)} absent : lancer `python3 "
            "rust-version/tests/gen_capture_digest.py` avant le manifeste ; les "
            "faits logiques de capture n'ont pas d'autre source")
    return {c["identifiant"]: c for c in lire_json(DIGEST_CAPTURE).get("captures", [])}


def lien_capture(chemin_json: Path, dossier: Path) -> tuple[str, dict, list[str]]:
    """Provenance MESUREE d'une capture : qui a produit ce rapport, et de quels
    octets ?

    `sample.hash` est l'identifiant de la source ; `sample.short_hash` doit valoir
    ses 7 premiers caracteres ; `sample.file` doit designer le dossier de cette
    source. Rend (identifiant, echanteillon, griefs). Un identifiant inexistant
    ou un lien incoherent est un grief : la capture n'a pas de provenance.
    """
    rapport = lire_json(chemin_json)
    echantillon = rapport.get("sample") or {}
    identifiant = str(echantillon.get("hash", ""))
    griefs = []
    if not MOTIF_SHA_CAPTURE.match(identifiant):
        griefs.append(f"{dossier.name} : `sample.hash` n'est pas un sha256 "
                      f"complet : {identifiant!r}")
        return identifiant, echantillon, griefs
    if echantillon.get("short_hash") != identifiant[:7]:
        griefs.append(
            f"{dossier.name} : `sample.short_hash` = "
            f"{echantillon.get('short_hash')!r}, attendu {identifiant[:7]!r}")
    if Path(str(echantillon.get("file", ""))).parent.name != identifiant:
        griefs.append(
            f"{dossier.name} : `sample.file` = {echantillon.get('file')!r} ne "
            f"porte pas l'identifiant de la source dans son dossier")
    if rapport.get("scan_ts") and dossier.name != f"scanresult{rapport['scan_ts']}":
        griefs.append(
            f"{dossier.name} : `scan_ts` = {rapport['scan_ts']!r} ne correspond "
            "pas au nom du dossier de capture")
    return identifiant, echantillon, griefs


def captures_declarees(sources_par_identifiant: dict[str, str], role_capture: str):
    """Declara les fichiers d'une capture et ses faits logiques, par source.

    Le LIEN capture -> source est MESURE, jamais saisi : `sample.hash` du rapport
    JSON doit designer une source que le contrat possede, et `sample.file` doit
    nommer le miroir que le contrat declare pour elle. Une capture qui ne designe
    aucune source est ORPHELINE : rien ne dit de quels octets elle vient, donc
    elle ne peut pas prouver un rapport.

    Rend (lignes `fixture`, paires d'attentes, griefs, identifiants valides).
    """
    lignes, attentes, griefs, valides = [], [], [], set()
    projections = projection_de_capture()
    vus: dict[str, str] = {}
    for dossier in dossiers_de_capture():
        try:
            chemin_json, chemin_md, parquets = inventaire_capture(dossier)
        except ValueError as exc:
            griefs.append(str(exc))
            continue
        identifiant, echantillon, griefs_lien = lien_capture(chemin_json, dossier)
        griefs += griefs_lien
        if not MOTIF_SHA_CAPTURE.match(identifiant):
            continue
        if identifiant in vus:
            griefs.append(
                f"{dossier.name} : DEUXIEME capture pour la source "
                f"{identifiant[:7]} (declaree par `{vus[identifiant]}`) ; le "
                "contrat ne peut pas designer deux sorties pour une source")
            continue
        if identifiant not in sources_par_identifiant:
            griefs.append(
                f"{dossier.name} : capture ORPHELINE — `sample.hash` "
                f"{identifiant[:7]} n'est la cle d'aucune ligne `source` du "
                "contrat : rien ne prouve de quels octets ce rapport sort")
            continue
        declare = Path(sources_par_identifiant[identifiant])
        if Path(str(echantillon.get("file", ""))).name != declare.name:
            griefs.append(
                f"{dossier.name} : `sample.file` = {echantillon.get('file')!r} "
                f"alors que le contrat declare le miroir `{declare}` pour "
                f"{identifiant[:7]}")
            continue
        vus[identifiant] = dossier.name

        rapport = lire_json(chemin_json)
        comptes = rapport.get("fam_counts") or {}
        familles = rapport.get("families") or {}
        for cle_racine in ("fam_counts", "families", "bilan", "schema_version",
                           "generated_at", "scan_ts"):
            if cle_racine not in rapport:
                griefs.append(f"{chemin_json.name} : cle racine absente "
                              f"`{cle_racine}`")
        if list(familles) != list(comptes):
            griefs.append(
                f"{chemin_json.name} : `families` et `fam_counts` n'ont pas les "
                "memes cles ; le rapport est incoherent des son origine")
            continue
        for fam, n in comptes.items():
            if len(familles[fam]) != n:
                griefs.append(
                    f"{chemin_json.name} : famille {fam} annoncee {n} ligne(s), "
                    f"`families` en contient {len(familles[fam])}")

        # Le nom des rapports est DERIVE du hash et des comptes, pas libre.
        attendu = nom_rapport_derive(identifiant, comptes)
        for chemin in (chemin_json, chemin_md):
            if chemin.stem != attendu:
                griefs.append(
                    f"{chemin.name} : nom de rapport hors regle ; le pipeline "
                    f"donne `{attendu}` + extension")

        # Quatrieme comptage : les rubriques du markdown.
        try:
            rubriques = rubriques_md(chemin_md)
        except ValueError as exc:
            griefs.append(str(exc))
            rubriques = {}
        for fam, n in rubriques.items():
            if comptes.get(fam) != n:
                griefs.append(
                    f"{chemin_md.name} : rubrique `{fam}` annonce {n}, le JSON "
                    f"annonce {comptes.get(fam)}")
        oubliees = sorted(set(comptes) - set(rubriques))
        if oubliees:
            griefs.append(f"{chemin_md.name} : famille(s) sans rubrique : "
                          + ", ".join(oubliees))

        # Un Parquet par famille non vide, et seulement pour celles-la.
        vides = {fam for fam, n in comptes.items() if n == 0}
        pour_vides = sorted(set(parquets) & vides)
        if pour_vides:
            griefs.append(
                f"{dossier.name} : Parquet(s) pour une famille a zero ligne : "
                + ", ".join(pour_vides))
        sans_parquet = sorted(fam for fam, n in comptes.items()
                              if n > 0 and fam not in parquets)
        if sans_parquet:
            griefs.append(
                f"{dossier.name} : famille(s) non vide(s) sans Parquet : "
                + ", ".join(sans_parquet))
        hors_json = sorted(set(parquets) - set(comptes))
        if hors_json:
            griefs.append(
                f"{dossier.name} : Parquet(s) pour une famille inconnue du "
                "rapport : " + ", ".join(hors_json))

        # Faits logiques : la projection doit decrire ces octets, pas d'autres.
        faits = projections.get(identifiant)
        if faits is None:
            griefs.append(
                f"{dossier.name} : aucune projection de faits pour cette capture "
                f"dans {DIGEST_CAPTURE.relative_to(BASE)} ; lancer "
                "`python3 rust-version/tests/gen_capture_digest.py`")
            continue
        valides.add(identifiant)
        if faits.get("dossier") != dossier.name:
            griefs.append(
                f"{dossier.name} : la projection nomme le dossier "
                f"{faits.get('dossier')!r}")
        if faits.get("nom_rapport") != attendu:
            griefs.append(
                f"{dossier.name} : la projection annonce le nom de rapport "
                f"{faits.get('nom_rapport')!r}, la regle du pipeline donne "
                f"`{attendu}`")
        if set(faits.get("familles", {})) != set(comptes):
            griefs.append(
                f"{dossier.name} : la projection ne couvre pas les memes "
                "familles que le rapport JSON")
        octets_md = chemin_md.read_bytes()
        if faits.get("sha256_md") != sha256_octets(octets_md):
            griefs.append(
                f"{chemin_md.name} : le sha256 sur disque ne vaut pas celui de la "
                "projection : le markdown a change depuis la projection")
        if faits.get("octets_json_bruts") != len(chemin_json.read_bytes()):
            griefs.append(
                f"{chemin_json.name} : {len(chemin_json.read_bytes())} octets "
                f"sur disque, la projection annonce {faits.get('octets_json_bruts')}")
        for fam, fait in faits.get("familles", {}).items():
            if fait["attendu"] != comptes.get(fam):
                griefs.append(
                    f"{dossier.name} : projection {fait['attendu']} ligne(s) "
                    f"pour {fam}, le rapport JSON en compte {comptes.get(fam)}")
            chemin = parquets.get(fam)
            if chemin is None:
                if fait["fichier_parquet"] is not None:
                    griefs.append(
                        f"{dossier.name} : la projection declare "
                        f"`{fait['fichier_parquet']}` pour la famille vide {fam}")
                continue
            octets = chemin.read_bytes()
            if fait["fichier_parquet"] != chemin.name:
                griefs.append(
                    f"{dossier.name} : la projection nomme "
                    f"{fait['fichier_parquet']!r} pour la famille {fam}")
            if fait["octets_parquet"] != len(octets):
                griefs.append(
                    f"{chemin.name} : {len(octets)} octets sur disque, la "
                    f"projection annonce {fait['octets_parquet']}")
            if fait["sha256_parquet"] != sha256_octets(octets):
                griefs.append(
                    f"{chemin.name} : le sha256 sur disque ne vaut pas celui de "
                    "la projection : le Parquet a change depuis la projection")

        # DECLARATION, fichier par fichier, rattachree a la cle de contrat.
        cle = identifiant[:7]
        for chemin in [chemin_md, chemin_json] + [parquets[f] for f in sorted(parquets)]:
            relatif = chemin.relative_to(BASE).as_posix()
            octets = chemin.read_bytes()
            lignes.append([
                "fixture", f"{cle}/{CLE_FIXTURE_CAPTURE}/{chemin.name}", relatif,
                chemin.suffix.lstrip(".") or "parquet", len(octets),
                sha256_octets(octets), "-",
                "oui" if suivi_par_git(relatif) else "non", role_capture, cle,
            ])
        # FAITS LOGIQUES en lignes `attente` : un test les exige par leur nom,
        # sans re-empreinter le rapport ni ouvrir un Parquet.
        attentes.append((f"capture_nom_rapport/{cle}", attendu))
        attentes.append((f"capture_sha256_json_normalise/{cle}",
                         faits["sha256_json_normalise"]))
        attentes.append((f"capture_octets_json_normalise/{cle}",
                         faits["octets_json_normalise"]))
        for fam, fait in sorted(faits.get("familles", {}).items()):
            attentes.append((f"hauteur_capture/{cle}/{fam}", fait["attendu"]))
            attentes.append((f"signature_capture/{cle}/{fam}",
                             fait["signature_parquet"] or "-"))
            attentes.append((f"digeste_lignes_capture/{cle}/{fam}",
                             fait["digeste_lignes"]))
    return lignes, attentes, griefs, valides


def miroir_par_identifiant(refs: dict[str, str]) -> dict[str, str]:
    """identifiant de source -> miroir declare, pour resoudre le lien capture."""
    cartes = {}
    for cle in sorted(refs):
        exemplaire = entree_de(cle)
        if exemplaire is None:
            continue
        identifiant = exemplaire[0].parent.name.split("@@")[0]
        cartes[identifiant] = exemplaire[0].relative_to(BASE).as_posix()
    return cartes


def entree_de(cle: str) -> tuple[Path, str] | None:
    """L'exemplaire de preuve d'une clé de contrat, ou None.

    Une clé de contrat n'est pas un identifiant de source : `py_all_refs.json`
    ne stocke que des compteurs. L'identité de la source est donc portee par le
    NOM DU REPERTOIRE de l'exemplaire (sha complet, ou nom de source pour les
    deux sources hors ngsoti). Le nom du fichier est impose par `MIROIRS`.
    Deux exemplaires d'une meme cle dans des emplacements differents sont une
    ambiguite : on la signale, on ne choisit pas.
    """
    trouvailles = []
    for rep in REP_MIROIRS:
        if not rep.is_dir():
            continue
        for dossier in sorted(rep.iterdir()):
            if not dossier.is_dir() or dossier.name != cle and not dossier.name.startswith(cle):
                continue
            for format_, nom in MIROIRS.items():
                candidat = dossier / nom
                if candidat.is_file():
                    trouvailles.append((candidat, format_))
    if not trouvailles:
        return None
    if len(trouvailles) > 1:
        raise ValueError(
            f"cle {cle} : {len(trouvailles)} exemplaires de preuve, provenance ambigue : "
            + " ".join(str(t[0].relative_to(BASE)) for t in trouvailles))
    return trouvailles[0]


def usage_programmes() -> dict[str, set[str]]:
    """nom de fichier -> rôles des programmes qui le citent littéralement.

    La mention litterale est un fait verificable, pas une declaration : un role
    n'est attribue que si le programme ecrit le nom du fichier dans son code.
    `check_manifeste_preuves.py` refait la meme deduction avec son propre
    analyseur et peut contredire une attribution.
    """
    usage: dict[str, set[str]] = {}
    for table in (ROLE_TEST, ROLE_PY):
        for nom_source, role in table.items():
            chemin = TESTS / nom_source
            if not chemin.is_file():
                continue
            for litt in MOTIF_FICHIER.findall(
                    chemin.read_text(encoding="utf-8", errors="replace")):
                usage.setdefault(litt.rsplit("/", 1)[-1], set()).add(role)
    return usage


def justifications(usage: dict[str, set[str]]) -> dict[str, str]:
    """role de source -> justification, ou `RETIRE : ...` si le fait manque.

    Un role de source exige DEUX faits : un contrat qui designe la cle, et un
    programme qui cite ce contrat (le manifeste lui-meme pour les roles README).
    a la defaillance du second, le role n'est qu'une intention : il est retire
    et la raison est ecrite dans l'en-tete du manifeste.
    """
    etat: dict[str, str] = {}
    for role, (contrat, programme) in ROLE_CONTRAT.items():
        role_attendu = ROLE_TEST.get(programme, "?")
        if role_attendu in usage.get(contrat.rsplit("/", 1)[-1], set()):
            etat[role] = f"{programme} cite {contrat}"
        else:
            etat[role] = f"RETIRE : {programme} ne cite pas {contrat}"
    for role, programme in ROLE_README.items():
        if ROLE_TEST.get(programme, "?") in usage.get(MANIFESTE_NOM, set()):
            etat[role] = f"{programme} cite {MANIFESTE_NOM}"
        else:
            etat[role] = (f"RETIRE : {programme} ne cite pas {MANIFESTE_NOM}, "
                          "donc ne charge aucune source du manifeste")
    # Role de capture : meme regle, mais le contrat qui designe la cle est le
    # manifeste lui-meme (la ligne `<cle>/rapport/...`), et le lecteur est le
    # test de capture. Sans citation, les fichiers de capture sont declares sans
    # jamais etre confrontes au code : le role est RETIRE, pas affirme.
    if ROLE_TEST.get(ROLE_CAPTURE, "?") in usage.get(MANIFESTE_NOM, set()):
        etat["capture"] = f"{ROLE_CAPTURE} cite {MANIFESTE_NOM}"
    else:
        etat["capture"] = (f"RETIRE : {ROLE_CAPTURE} ne cite pas {MANIFESTE_NOM} "
                           "(ou n'existe pas), donc aucune capture n'est confrontee "
                           "au contrat")
    return etat


def roles_de_source(cle: str, identifiant: str, corpus: dict, cles_bruit: set[str],
                    ids_readme: set[str], justifie: dict[str, str],
                    ids_capture: set[str]) -> list[str]:
    """Roles d'une source : adhesion aux contrats, et seulement s'ils sont justifies."""
    roles = []
    for role in ORDRE_ROLES_SOURCE:
        if justifie[role].startswith("RETIRE"):
            continue
        if role == "convergence":
            roles.append(role)  # la cle vient de py_all_refs.json, par construction
        elif role == "lignes" and cle in corpus:
            roles.append(role)
        elif role == "bruit" and cle in cles_bruit:
            roles.append(role)
        elif role == "capture" and identifiant in ids_capture:
            roles.append(role)
        elif role in ROLE_README and identifiant in ids_readme:
            roles.append(role)
    return roles


def lignes_sources(roles_par_nom: dict[str, set[str]], justifie: dict[str, str],
                   ids_capture: set[str]):
    """Une ligne par source de contrat dont l'exemplaire est suivi par git."""
    refs = lire_json(REFS)
    corpus = lire_json(ROWS_MANIFEST) if ROWS_MANIFEST.is_file() else {}
    ids_readme = cles_sources_readme()
    cles_bruit = set(lire_json(BRUIT))
    lignes, manquantes = [], []
    for cle in sorted(refs):
        exemplaire = entree_de(cle)
        # Le nom du repertoire d'exemplaire peut porter un suffixe de capture
        # (`<sha>@@<horodatage>` pour ngsoti) : l'identifiant de source est la
        # premiere composante, et c'est elle que les cas README utilisent.
        identifiant = exemplaire[0].parent.name.split("@@")[0] if exemplaire else "?"
        roles = roles_de_source(cle, identifiant, corpus, cles_bruit, ids_readme,
                                justifie, ids_capture)
        if exemplaire is None:
            manquantes.append(f"{cle} (aucun exemplaire nomme par son sha complet)")
            continue
        chemin, format_ = exemplaire
        octets = chemin.read_bytes()
        relatif = chemin.relative_to(BASE).as_posix()
        lignes.append([
            "source", cle, relatif, format_, len(octets), sha256_octets(octets),
            sha256_octets(gzip.decompress(octets)), "oui" if suivi_par_git(relatif) else "non",
            ",".join(roles), chemin.parent.name,
        ])
    return lignes, manquantes


def lignes_fixtures(roles_par_nom: dict[str, set[str]], justifie: dict[str, str]):
    """Contrats lus tels quels + fixtures de lignes fabriquées par source.

    Une fixture de lignes ne porte le role `lignes` que si ce role est
    justifie ; sinon elle n'est lue par personne et tombe en fixture morte.
    """
    refs = lire_json(REFS)
    lignes, manquantes = [], []
    for chemin in [GT, REGISTRE, REGLES, HARNESS, REFS, BRUIT, BRUIT_BASELINE,
                   CFG_REFS, MD_REF, JSON_DIGEST, PARITE, ROWS_MANIFEST,
                   DIGEST_CAPTURE]:
        if not chemin.is_file():
            manquantes.append(chemin.relative_to(BASE).as_posix())
            continue
        roles = sorted(roles_par_nom.get(chemin.name, set()))
        relatif = chemin.relative_to(BASE).as_posix()
        lignes.append([
            "fixture", chemin.relative_to(TESTS).as_posix(), relatif,
            chemin.suffix.lstrip("."), len(chemin.read_bytes()),
            sha256_octets(chemin.read_bytes()), "-",
            "oui" if suivi_par_git(relatif) else "non",
            ",".join(roles) if roles else "AUCUN", "-",
        ])

    role_lignes = ["lignes"] if not justifie["lignes"].startswith("RETIRE") else []
    nb_fichiers = 0
    for cle in sorted(refs):
        dossier = ROWS / cle
        if not dossier.is_dir():
            manquantes.append(f"py_rows/{cle} (aucun fichier de lignes)")
            continue
        for chemin in sorted(dossier.glob("*.parquet")):
            relatif = chemin.relative_to(BASE).as_posix()
            octets = chemin.read_bytes()
            lignes.append([
                "fixture", f"py_rows/{cle}/{chemin.name}", relatif, "parquet",
                len(octets), sha256_octets(octets), "-",
                "oui" if suivi_par_git(relatif) else "non",
                ",".join(role_lignes), cle,
            ])
            nb_fichiers += 1
    return lignes, manquantes, nb_fichiers


def principale() -> int:
    refs = lire_json(REFS)
    roles_par_nom = usage_programmes()
    justifie = justifications(roles_par_nom)
    # Les captures sont rattachees aux sources : il faut d'abord savoir quel
    # miroir le contrat declare pour chaque identifiant.
    fix_capture, attente_capture, griefs_capture, ids_capture = captures_declarees(
        miroir_par_identifiant(refs),
        "AUCUN" if justifie["capture"].startswith("RETIRE") else "capture")
    src, manquantes = lignes_sources(roles_par_nom, justifie, ids_capture)
    fix, manquantes_fix, nb_fichiers = lignes_fixtures(roles_par_nom, justifie)
    manquantes += manquantes_fix
    fix += fix_capture

    corpus = lire_json(ROWS_MANIFEST) if ROWS_MANIFEST.is_file() else {}
    nb_paires = sum(min(len(familles), len(corpus.get(cle, {})))
                    for cle, familles in ((c, r) for c, r in refs.items()))
    nb_familles = max((len(r) for r in refs.values()), default=0)
    nb_non_suivis = sum(1 for l in src + fix if l[7] == "non")
    # Une fixture que AUCUN programme ne cite est morte : elle occupe le contrat
    # sans jamais etre confrontee au code, et son hash peut rester vert alors
    # qu'elle ne prouve plus rien. Le filet est tendu ici, pas a la relecture.
    mortes = [l[1] for l in fix if l[8] == "AUCUN"]
    tous_roles = sorted(set().union(*(set(l[8].split(",")) for l in src + fix))
                        - {"AUCUN"})

    attentes = [
        ("nb_sources_attendues", len(refs), "convergence,lignes", "cles de py_all_refs.json"),
        ("nb_sources_avec_entree", len(src), "convergence,lignes",
         "miroirs nommes par le sha complet de la source" if not manquantes else
         "MANQUANT : " + "; ".join(manquantes)),
        ("nb_cas_readme", nb_cas_readme(), "cli,report,truth", "cas de readme_gt.json"),
        ("nb_sources_readme", len(cles_sources_readme()), "cli,report,truth",
         "identifiants de source des cas README"),
        ("nb_sources_bruit", len(lire_json(BRUIT)), "bruit", "cles de noise_refs.json"),
        ("nb_familles_agregats", nb_familles, "convergence,lignes",
         "familles d'agregats par source"),
        ("nb_fichiers_lignes", nb_fichiers, "lignes", "fichiers de py_rows/"),
        ("nb_paires_testees_lignes", nb_paires, "lignes",
         "paires Rust/Python de lignes de detection"),
        ("nb_entrees_non_suivies", nb_non_suivis, ",".join(tous_roles),
         "entrees absentes d'un clone propre" if not nb_non_suivis else
         "MANQUANT : " + "; ".join(l[2] for l in src + fix if l[7] == "non")),
        ("nb_fixtures_mortes", len(mortes), ",".join(tous_roles),
         "toute fixture a un lecteur identifie" if not mortes else
         "MANQUANT : " + "; ".join(mortes)),
        # Une capture n'est pas une option : le contrat en declare, et un test
        # doit la materialiser. Zero capture verifiable est une REGRESSION, pas
        # un etat neutre : elle signale une capture orpheline, un lien casse ou
        # une projection absente.
        ("nb_captures_versionnees", len(ids_capture), "capture",
         "captures rattachees a une source du contrat" if ids_capture else
         "MANQUANT : " + ("; ".join(griefs_capture) or "aucun dossier de capture")),
        ("nb_griefs_capture", len(griefs_capture), "capture",
         "captures conformes (forme, nom derive, lien, projection)" if not griefs_capture else
         "MANQUANT : " + "; ".join(griefs_capture)),
    ]
    attente_lignes = [["attente", cle, "-", "-", "-", valeur, "-", "oui", role, note]
                      for cle, valeur, role, note in attentes]
    # Les faits logiques de capture sont des attentes CONTRACTUELLES : un test
    # les reclame par leur nom. La valeur vient de la projection, pas d'un
    # compte fait a la volce dans le test.
    attente_lignes += [["attente", cle, "-", "-", "-", valeur, "-", "oui",
                        "capture", "fait logique d'une capture versionnee"]
                       for cle, valeur in attente_capture]

    corps = "\n".join("\t".join(str(c) for c in ligne)
                      for ligne in src + fix + attente_lignes)
    entete = [
        "# manifeste des preuves — GENERE, ne pas editer a la main",
        "# regene   : python3 rust-version/tests/gen_manifeste_preuves.py",
        "# verifie  : python3 rust-version/tests/check_manifeste_preuves.py "
        "(chemin INDEPENDANT, peut contredire)",
        "# demoli   : python3 rust-version/tests/test_manifeste_contredit.py "
        "(injections : le verificateur doit rougir)",
        "# consomme : rust-version/tests/preuve.rs ; un test obligatoire qui ne "
        "trouve pas une de ses lignes ECHOUE en francais au lieu de passer",
        f"# genere le {dt.datetime.now().isoformat(timespec='seconds')}",
        f"# sources  : {len(src)}/{len(refs)} avec miroir ; {len(manquantes)} manquante(s)",
        f"# fixtures : {len(fix)} fichiers dont {nb_fichiers} de lignes et "
        f"{len(fix_capture)} de capture ; {nb_paires} paires Rust/Python",
        f"# suivi    : {nb_non_suivis} entree(s) NON versionnee(s) par git "
        f"(invisible sur un clone propre)",
        f"# captures : {len(ids_capture)} capture(s) rattachee(s) ; "
        f"{len(griefs_capture)} grief(s) ; {len(attente_capture)} fait(s) logique(s)",
        "# roles    : " + " | ".join(f"{r}={justifie[r]}" for r in ORDRE_ROLES_SOURCE),
        "\t".join(ENTETES),
    ]
    OUT.write_text("\n".join(entete) + "\n" + corps + "\n", encoding="utf-8")
    print(f"ecrit {OUT.relative_to(BASE)} : {len(src)} sources, {len(fix)} fixtures, "
          f"{len(attente_lignes)} attentes")
    if manquantes:
        print("ECHEC : des entrees obligatoires n'ont aucun exemplaire suivi :")
        for m in manquantes:
            print(f"  {m}")
        return 1
    if nb_non_suivis:
        print(f"ECHEC : {nb_non_suivis} entree(s) contractuelle(s) ne sont pas "
              "versionnees par git :")
        for ligne in src + fix:
            if ligne[7] == "non":
                print(f"  {ligne[2]}")
        return 1
    if mortes:
        print(f"ECHEC : {len(mortes)} fixture(s) ne sont citees par aucun programme "
              "(fixture morte, hash vert qui ne prouve rien) :")
        for m in mortes:
            print(f"  {m}")
        return 1
    if griefs_capture:
        print(f"ECHEC : {len(griefs_capture)} grief(s) sur les captures de rapport "
              "versionnees :")
        for g in griefs_capture:
            print(f"  {g}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
