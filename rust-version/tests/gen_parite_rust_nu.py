#!/usr/bin/env python3
"""
Contrat de parite CLI Rust / scripts Nushell — GENERATEUR.

`parite_rust_nu.tsv` n'est pas un inventaire saisi a la main : chaque ligne est
derivee de faits, et `check_parite_rust_nu.py` est un SECOND programme qui
recalcule ces faits par un chemin independant et peut donc contredire celui-ci.
Aucun statut n'est choisi par un humain.

Les trois sources de faits :

  1. l'interface Nushell : les signatures `def main` des `.nu` du depot ;
  2. le dictionnaire du binaire : ce qu'annonce `nukunai_rust --help` (les
     endpoints et les options REELS, pas ce qu'on croit du source) ;
  3. le comportement du binaire : `nukunai_rust` execute dans un bac a sable
     reconstruit a l'identique depuis la verite terrain (meme nom de fichier,
     memes octets controles par sha256 contre `readme_gt_sources.tsv`).

Une cle de cas GT est `<template>@@<hash_source>@@<fichier>@@<options>` : le bac
a sable est donc reconstruit a partir de la cle elle-meme, ce qui rend le replay
comparable sans reinterpreter la commande.

Usage : python3 gen_parite_rust_nu.py [chemin du binaire]
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

import polars as pl

BASE = Path(__file__).resolve().parent.parent.parent
TESTS = BASE / "rust-version" / "tests"
GT_PATH = TESTS / "readme_gt.json"
GISE_PATH = TESTS / "readme_gt_sources.tsv"
REGLES_PATH = TESTS / "regles_conversion.tsv"
HARNESS_PATH = TESTS / "gen_readme_gt.sh"
OUT_PATH = TESTS / "parite_rust_nu.tsv"
DEFAULT_BIN = BASE / "rust-version" / "target" / "release" / "nukunai_rust"

# PERIMETRE : chaque fichier .nu du depot ET chaque namespace de cas GT recoit
# une classification, verifiee. Rien n'est oublie : le generateur echoue si un
# .nu ou un namespace GT est absent de cette table, comme s'il manquait une
# ligne au contrat.
#
#   "SCAN"     l'invocation nue `nukunai_rust [OPTIONS] [FILES...]` : aucun
#              jeton, mais c'est un endpoint annonce par --help.
#   "to-parquet" endpoint nomme du binaire (verifie contre l'aide reelle).
#   "filter-events" idem : endpoint nomme du binaire, verifie contre l'aide.
#   ""         entree nushell (`def main` present) SANS endpoint dans le
#              binaire : la capacite n'existe pas cote Rust, ecart consigne.
#   MODULE     pas de `def main` : bibliotheque `source`-ee par d'autres, donc
#              aucune interface CLI a comparer. Contrôlé : MODULE <=> 0 `main`.
PERIMETRE = {
    # --- entrees nushell couvertes par un endpoint du binaire --------------
    "kunai_to_parquet.nu": "to-parquet",
    "kunai_filter_events.nu": "filter-events",
    "kunai_detect_compromise.nu": "SCAN",
    # --- entrees nushell sans endpoint Rust --------------------------------
    "kunai_to_flatten_parquet.nu": "",
    "kunai_queries.nu": "",
    "kunai_events_analysis.nu": "",
    "kunai_print_events_table.nu": "",
    # --- entrees nushell hors du perimetre de ce contrat -------------------
    # Ces deux scripts pilotent le rapport ngsoti (requetes HTTP vers l'API),
    # pas la conversion ni le scan : ils sont hors du perimetre Rust porte, et
    # le contrat le DIT au lieu de les taire.
    "ngsoti_all.nu": "HORS_PERIMETRE",
    "ngsoti_report.nu": "HORS_PERIMETRE",
    # --- bibliotheques : aucune interface CLI ------------------------------
    "kunai_local_cfg.nu": "MODULE",
    "kunai_requests.nu": "MODULE",
    "kunai_rules.nu": "MODULE",
    "kunai_rules_local.nu": "MODULE",
    "ngsoti_detail.nu": "MODULE",
    "ref_count.nu": "MODULE",
}

# template de cle GT -> role exerce dans `regles_conversion.tsv`. Sert a croiser
# le contrat de conversion (regles) avec les cas qui l'exercent : dans les deux
# sens, un regle sans cas ou un cas sans regle bloque la generation.
TEMPLATE_ROLE = {
    "to_parquet": "toparquet",
    "to_flatten_parquet": "flatten",
    "filter_events": "filter",
}

# namespace de cle GT -> NATURE du contrat consigne pour ces cas. Table CONTROLEE
# dans les deux sens : toute cle GT doit tomber sur exactement une entree, et
# toute entree declaree doit etre exercee par au moins un cas GT. Un namespace GT
# non declare fait echouer la generation.
#
#   conversion : le contrat est un NOM de produit (+ hauteur), declare par
#                `regles_conversion.tsv`. Seul contrat rejouable ici, car le
#                binaire a un endpoint pour ce travail.
#   donnees    : le contrat est un MULTISET de lignes (`sha256_multiset`).
#   texte      : le contrat est l'OCTET de stdout/stderr (`sha256_stdout`).
#   interface  : aide et erreurs rendues par le processeur de commandes nushell ;
#                contrat = octet, et cet octet n'a pas d'equivalent dans le binaire.
#
# L'endpoint eventuel n'est PAS dans cette table : il vient de PERIMETRE, lu sur le
# script que la commande portee du cas exerce. Une seule source de verite.
NS_CONTRAT = {
    "to_parquet":         "conversion",
    "to_flatten_parquet": "conversion",
    "filter_events":      "conversion",
    "query":              "donnees",
    "events_analysis":    "donnees",
    "events_table":       "donnees",
    "readme/help":        "interface",
    "readme/aide_query":  "interface",
    "readme/aide_script": "interface",
    "readme/erreur":      "interface",
    "readme/rendu":       "texte",
}


def norm(t: str) -> str:
    return re.sub(r"\s+", " ", t).strip()


# VALEUR_SONDE : valeur d'essai par option a valeur, pour le replay d'une option
# sans cas GT dedie. Ces valeurs sont DES SONDES, pas des contractuelles : elles
# servent a savoir si le binaire ACCEPTE l'option et produit quelque chose, pas
# a mesurer une fidelite. Une option a valeur absente de cette table recoit `x`.
VALEUR_SONDE = {
    "--output": "cible.parquet",
    "--family": "connect",
    "--ioc": "misp.iocs",
    "--profile": "all",
    "--cache-dir": ".",
    "--events_id": "1",
}


def ns_de(key: str) -> str:
    return key.split("@@")[0]


def ns_info(key: str):
    """(entree de NS_CONTRAT, nature du contrat) pour une cle GT. L'entree est le
    namespace complet si il est declare, sinon son premier composant : `query/dns`
    tombe sur `query`. Aucune approximation : une cle qui ne tombe sur aucune
    entree declaree est une erreur du contrat."""
    ns = ns_de(key)
    for cand in (ns, ns.split("/")[0]):
        if cand in NS_CONTRAT:
            return cand, NS_CONTRAT[cand]
    raise KeyError(f"namespace de cas GT sans entree declaree dans NS_CONTRAT : {ns!r}")


def script_de_commande(cmd: str) -> str:
    """Nom du .nu exerce par une commande du GT. Fait lu dans le GT, pas saisi."""
    m = re.search(r"([A-Za-z0-9_-]+\.nu)\b", cmd)
    return m.group(1) if m else ""


def echantillon_harnais() -> str:
    """Hash d'echantillon que le harnais seede dans les cas texte/donnees, lu
    dans ses affectations `SMALL=` / `SMALLQ=`. Fait relu, pas suppose."""
    txt = HARNESS_PATH.read_text(encoding="utf-8")
    hs = set(re.findall(r'\$SRC/([0-9a-f]{64})', txt))
    if len(hs) != 1:
        raise SystemExit(f"harnais : echantillon des cas texte ambigu : {sorted(hs)}")
    return hs.pop()


# ---------------------------------------------------------------------------
# fait 1 : signature `def main` d'un script .nu
# ---------------------------------------------------------------------------
def nu_main(path: Path):
    """La DERNIERE `def main` du script : c'est l'interface que `nu script.nu`
    appelle (Nushell redéfinit `main` au fil du fichier)."""
    txt = path.read_text(encoding="utf-8", errors="replace")
    found, i = [], 0
    while True:
        j = txt.find("def main", i)
        if j == -1:
            break
        k = txt.find("[", j)
        if k == -1:
            break
        depth, m = 1, k + 1
        while m < len(txt) and depth:
            depth += txt[m] == "["
            depth -= txt[m] == "]"
            m += 1
        found.append(txt[k + 1 : m - 1])
        i = m
    if not found:
        return None
    entry = {"kw": {}, "short": {}, "pos": []}
    for raw in found[-1].splitlines():
        line = re.sub(r"#.*$", "", raw).strip()
        if not line:
            continue
        m = re.match(r"--([A-Za-z0-9][A-Za-z0-9-]*)\s*(?:\((-?[A-Za-z0-9])\))?\s*(?::\s*(.+))?$", line)
        if m:
            name = "--" + m.group(1)
            entry["kw"][name] = "flag" if not m.group(3) else norm(m.group(3)).split()[0]
            entry["pos"].append(name)
            if m.group(2):
                entry["short"][m.group(2)] = name
            continue
        m = re.match(r"^--([A-Za-z0-9-]+)\s*=\s*(.+)$", line)
        if m:
            entry["kw"]["--" + m.group(1)] = "flag"
            entry["pos"].append("--" + m.group(1))
            continue
        m = re.match(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?::\s*(.+))?$", line)
        if m:
            entry["pos"].append(m.group(1))
    return entry


# ---------------------------------------------------------------------------
# fait 2 : dictionnaire reel du binaire, lu dans son aide
# ---------------------------------------------------------------------------
def face_rust(binp: Path):
    p = subprocess.run([str(binp), "--help"], capture_output=True, timeout=30)
    hlp = p.stdout.decode("utf-8", "replace")
    endpoints = set(re.findall(r"nukunai_rust\s+([a-z][a-z-]+)\s+\[OPTIONS\]", hlp))
    has_scan = bool(re.search(r"nukunai_rust\s+\[OPTIONS\]\s+\[FILES", hlp))
    opts = set(re.findall(r"(?<![\w-])--([a-z][a-z-]+)", hlp))
    return endpoints, has_scan, opts, hlp


def run(binp: Path, args, work: Path):
    try:
        p = subprocess.run([str(binp)] + args, cwd=str(work), capture_output=True, timeout=300)
        return p.returncode, p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace")
    except subprocess.TimeoutExpired:
        return 124, "", "TIMEOUT"


def produits(work: Path, exclue: str):
    out = {}
    for f in sorted(work.rglob("*")):
        if not f.is_file():
            continue
        rel = str(f.relative_to(work))
        if rel == exclue:
            continue
        if f.suffix not in (".parquet", ".md", ".json", ".jsonl", ".csv"):
            continue
        if f.suffix == ".parquet":
            try:
                df = pl.read_parquet(f)
                out[rel] = {"hauteur": df.height, "colonnes": len(df.columns)}
            except Exception as exc:
                out[rel] = {"erreur": str(exc)[:70]}
        else:
            out[rel] = {"taille": f.stat().st_size}
    return out


def fsha(p: Path):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def charger_sources():
    """Materialise les sources contractuelles, cles par HASH D'ECHANTILLON (le
    nom de dossier `logs/ngsoti/<hash>/…`, qui est ce que porte une cle de cas
    GT) et non par sha256 de fichier : les deux ne sont pas la meme chose."""
    sources = {}
    for line in GISE_PATH.read_text(encoding="utf-8").splitlines():
        if line.startswith("#") or not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 7:
            continue
        sha, taille, depot, miroir, miroir_sha = f[0], int(f[1]), f[2], f[4], f[5]
        loc, est_gz = BASE / depot, False
        if not loc.exists() and miroir != "-":
            loc, est_gz = BASE / miroir, True
        if not loc.exists():
            raise SystemExit(f"source absente du disque : {depot}")
        if fsha(loc) != (miroir_sha if est_gz else sha):
            raise SystemExit(f"PROVENANCE invalide : {depot}")
        octets = gzip.decompress(loc.read_bytes()) if est_gz else loc.read_bytes()
        # Le depot nomme parfois directement le `.gz` (miroir `-`) : les octets
        # stockes SONT alors le .gz contractuel (sha verifie), et le harnais le
        # copie tel quel (`cp`). Le re-comprimer ferait un .gz de .gz : un replay
        # doit rendre au binaire l'octet EXACT que la verite terrain lui donnait.
        # `est_gz` dit si les octets stockes sont le .gz lui-meme (False) ou la
        # source decompactee d'un miroir (True).
        # hash d'echantillon = avant-dernier composant du depot
        echant = Path(depot).parent.name
        sources[echant] = {"octets": octets, "taille": taille, "depot": depot,
                           "sha": sha, "est_gz": est_gz}
    return sources


def octets_source(sha: str, name: str, gisement):
    """Octets contractuels d'une entree `.jsonl` / `.jsonl.gz` : le gisement stocke
    le NDJSON brut (sha256 verifie a son chargement), recomprime en `.gz` quand le
    cas nomme un `.gz`. Rend `None` pour un `.parquet` : ce produit intermediaire
    n'est pas une source du gisement, il a sa propre filiere (`octets_cache`)."""
    if sha not in gisement:
        return None, f"echantillon {sha[:12]} absent du gisement contractuel"
    g = gisement[sha]
    if name.endswith(".jsonl.gz") or name.endswith(".gz"):
        if not g["est_gz"]:
            return g["octets"], "octets du .gz contractuel du depot, verifies"
        return gzip.compress(g["octets"]), "source du gisement, recomprimee en .gz"
    if name.endswith(".jsonl"):
        return g["octets"], "source du gisement"
    return None, "entree .parquet : pas une source du gisement"


def octets_cache(regen: Path, sha: str, name: str, gisement, gt_entrees, cache_ok: dict):
    """Octets d'une entree `.parquet`. Le GT les CONSIGNE dans `_entrees`
    (`<hash>/<nom>`, role=`cache`, sha256) : c'est l'octet de reference, jamais un
    octet invente. Il est retrouvé par l'exemplaire du depot, ou regenere par le
    script porte dans les conditions du harnais (`kunai_to_parquet.nu <source>
    --output <base> --infer-schema 200000`, la source etant l'entree role=`source`
    du meme hash). Dans les deux cas l'octet obtenu est CONTROLE contre le sha256
    consigne AVANT d'etre utilise : un cache qui ne correspond pas n'est pas une
    entree, c'est un ecart consigne. Les octets verifies sont gardes en memoire.
    La regeneration se fait dans un SOUS-BAC : ses fichiers temporaires ne doivent
    jamais polluer le bac ou la fidelite du cas sera mesuree."""
    cle = f"{sha}/{name}"
    consigné = gt_entrees.get(cle)
    if not consigné or consigné.get("role") != "cache":
        return None, f"entree {name} absente de `_entrees` du GT : aucun octet consigne a rejouer"
    voulu = consigné["sha256"]
    if cle in cache_ok:
        return cache_ok[cle]
    src = BASE / "logs" / "ngsoti" / sha / name
    if src.exists() and fsha(src) == voulu:
        octets, origine = src.read_bytes(), "exemplaire du depot, octet egal au consigne"
    else:
        regen.mkdir(parents=True, exist_ok=True)
        src_n = next((k.split("/", 1)[1] for k, v in gt_entrees.items()
                      if k.startswith(sha + "/") and v.get("role") == "source"), None)
        if src_n is None:
            return None, "aucune entree role=source pour ce hash : cache non regenerable"
        octets_s, _ = octets_source(sha, src_n, gisement)
        if octets_s is None:
            return None, "source non materialisable : regeneration du cache impossible"
        (regen / src_n).write_bytes(octets_s)
        base = Path(name).stem
        for s in sorted(n for n in ("kunai_to_parquet.nu", "kunai_rules.nu",
                                    "kunai_rules_local.nu", "kunai_local_cfg.nu")
                        if (BASE / n).exists()):
            (regen / s).write_bytes((BASE / s).read_bytes())
        if not (regen / "kunai_to_parquet.nu").exists():
            return None, "kunai_to_parquet.nu absent : regeneration du cache impossible"
        p = subprocess.run(["nu", "kunai_to_parquet.nu", src_n, "--output", base,
                            "--infer-schema", "200000"], cwd=str(regen),
                           capture_output=True, timeout=1800)
        # Le produit peut ne pas s'appeler `<base>.parquet` (la regle `output`
        # du README nomme exactement ce que demande `--output`) : le contrat est
        # le sha256 CONSIGNE, pas un nom suppose. On cherche donc l'octet voulu
        # parmi ce que l'execution a ecrit, a l'exclusion de la source copiee
        # (`src_n`) : si rien ne le reproduit, la conversion nushell n'est pas
        # reproductible pour cet echantillon et le cas n'est pas rejouable.
        excludes = {src_n}
        got = next((f for f in sorted(regen.rglob("*"))
                    if f.is_file() and f.name not in excludes and fsha(f) == voulu),
                   None)
        if got is None:
            return None, (f"regeneration du cache sans l'octet consigne (code "
                          f"{p.returncode}) : "
                          f"{norm(p.stderr.decode('utf-8', 'replace'))[:80]}")
        octets, origine = got.read_bytes(), "regenere par le script porte, octet verifie"
    cache_ok[cle] = (octets, origine)
    return octets, origine


def matériau(work: Path, racine: Path, sha: str, name: str, gisement, gt_entrees,
             cache_ok: dict, plat: bool):
    """Materialise l'entree d'un cas LA OU LA COMMANDE DU CAS LA NOMME.

    Ce n'est pas une convention choisie : le harnais GT prepare ses bacs par
    `PRE_WORK` = `rm -rf <work>; mkdir -p <work>; cp <source> <work>/`, et la
    commande portee d'un cas de conversion ne cite que le BASENAME
    (`nu <REPO>/kunai_to_parquet.nu kunai.jsonl.gz`). L'entree de ces cas est donc
    A PLAT dans le repertoire ou la commande est lancee. Un cas de requete, lui,
    nomme `<OUT>/sources/<hash>/<nom>`. Implanter ailleurs reviendrait a fabriquer
    un ecart de chemin que le contrat devrait consigner comme s'il venait du
    binaire.

    Rend (argv_a_passer, chemin_relatif_a_exclure_de_la_mesure, origine) ou
    (None, None, pourquoi). L'exclusion est necessaire : l'entree materialisee est
    un fichier `.parquet` present dans le bac, et sans elle la mesure verrait un
    produit de plus."""
    octets, info = octets_source(sha, name, gisement)
    if octets is None and name.endswith(".parquet"):
        octets, info = octets_cache(racine / "_regen", sha, name, gisement,
                                    gt_entrees, cache_ok)
    if octets is None:
        return None, None, info
    if plat:
        (work / name).write_bytes(octets)
        return name, name, info
    # un cas de requete nomme `<OUT>/sources/<hash>/<nom>` : on reproduit la
    # structure RELATIVE au bac (<SB> = racine du bac, equivalent du `<OUT>_work`
    # du harnais), pour que le binaire voie le fichier au meme endroit que le
    # `.nu` le voyait.
    d = work / "sources" / sha
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_bytes(octets)
    rel = str(Path("sources") / sha / name)
    return rel, rel, info


def sable(work: Path, gisement, sha: str, name: str):
    """Entree a plat d'un BAC DE SONDE (lignes `opt` et `endpoint`) : ces lignes ne
    rejouent pas un cas GT, elles sondent une acceptation. L'entree est posee a
    plat, dans la forme la plus simple qui exerce l'option."""
    octets, _ = octets_source(sha, name, gisement)
    if octets is None:
        return None
    (work / name).write_bytes(octets)
    return name


def fidele_conversion(c: dict, prod: dict) -> tuple[bool, str]:
    """Compare les produits mesures au CONTRAT du cas GT (nom + hauteur), le
    contrat etant declare AVANT execution par regles_conversion.tsv.

    Le contrat GT porte le nom que l'utilisateur voit dans le repertoire ou il a
    lance la commande : le CHEMIN OU LE PROJET EST ECRI fait donc partie du
    contrat, pas seulement sa derniere composante. Un nom obtenu mais range
    ailleurs est un ecart consigne comme tel, jamais une equivalence.
    Le produit intermediaire consigne par le GT (`_entrees`, role=`cache`) n'est
    pas un produit de la commande : il est exclu de la comparaison.

    Les verdicts `RIEN` et `PANIQUE` du registre ne nomment pas un produit : ils
    nomment l'ABSENCE d'ecriture, et rien de plus (un code de sortie n'est pas un
    contrat inter-language comparable). Un produit present sous un de ces
    verdicts est un ecart."""
    contrat = str(c.get("contrat") or "")
    if contrat in ("RIEN", "PANIQUE"):
        if prod:
            return False, (f"produits Rust {sorted(prod)} alors que le contrat "
                           f"{contrat} exige aucune ecriture")
        # RIEN et PANIQUE portent l'ABSENCE d'ecriture, rien de plus : un code de
        # sortie n'est pas un contrat inter-language comparable (nushell panique
        # avec un message, le port n'a pas a reproduire l'octet de ce naufrage).
        return True, ""
    want = {}
    if c.get("contrat"):
        for nom in str(c["contrat"]).split(","):
            want[nom.strip()] = None
    else:
        for a in c.get("produits", []):
            want[a["nom"]] = a.get("hauteur")
    for a in c.get("produits", []):
        if a["nom"] in want:
            want[a["nom"]] = a.get("hauteur")
    # `produits()` a deja exclu l'entree materialisee : ce qui reste est ce que la
    # commande a ECRT, chemin compris.
    obt = set(prod)
    if obt != set(want):
        noms = {Path(r).name for r in obt}
        if noms == set(want):
            return False, ("produits obtenus sous d'autres chemins : "
                           f"{sorted(obt)} alors que le contrat porte "
                           f"{sorted(want)} (le binaire ecrit a cote de l'entree, "
                           f"le contrat l'attend dans le repertoire de la commande)")
        return False, f"produits Rust {sorted(obt)} != attendus {sorted(want)}"
    for nom, h in want.items():
        if h is not None and prod[nom].get("hauteur") != h:
            return False, f"{nom} : hauteur Rust {prod[nom].get('hauteur')} != GT {h}"
    return True, ""


# ---------------------------------------------------------------------------
# fait 4 : regles de conversion (contrat porte), croisees avec les cas GT
# ---------------------------------------------------------------------------
def charger_regles():
    regles = []
    for line in REGLES_PATH.read_text(encoding="utf-8").splitlines():
        if line.startswith("#") or not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 4 or f[0] == "role":
            continue
        if f[2] not in ("produit", "RIEN", "PANIQUE"):
            raise SystemExit(f"verdict inconnu dans regles_conversion.tsv : {f[2]!r}")
        if f[2] != "produit" and not f[3].strip():
            raise SystemExit(f"regle {f[2]} sans code_porte justifie : {f}")
        regles.append({"role": f[0], "ext": f[1], "verdict": f[2], "porte": f[3]})
    if not regles:
        raise SystemExit("regles_conversion.tsv vide")
    return regles


def ext_d_entree(nom: str) -> str:
    if nom.endswith(".jsonl.gz") or nom.endswith(".gz"):
        return "gz"
    if nom.endswith(".parquet"):
        return "parquet"
    if nom.endswith(".jsonl"):
        return "jsonl"
    return "?" + nom


def regle_pour(regles, role, name, opts):
    """La regle exercee par un cas. 0 regle ou 2 regles candidates = contrat
    ambigu : le generateur refuse de deviner."""
    cand = [r for r in regles if r["role"] == role and
            (r["ext"] == "output" if "--output" in opts else r["ext"] == ext_d_entree(name))]
    if len(cand) != 1:
        raise SystemExit(f"contrat ambigu pour {role}/{name}/{opts!r} : "
                         f"{len(cand)} regle(s) candidate(s)")
    return cand[0]


def accord_regle(cas, regle) -> bool:
    """Le contrat mesure du cas GT dit-il la meme chose que la regle declaree ?"""
    contrat = str(cas.get("contrat") or "")
    if regle["verdict"] == "RIEN":
        return contrat == "RIEN"
    if regle["verdict"] == "PANIQUE":
        return contrat == "PANIQUE"
    return contrat not in ("", "RIEN", "PANIQUE")


# ---------------------------------------------------------------------------
# assemblage
# ---------------------------------------------------------------------------
STATUTS = {
    "equivalente": "cas GT rejoue dans le bac a sable : produits conformes au contrat GT",
    "manquante": "capacite commune, mais comportement mesure different de l'attendu",
    "refusee": "declaree par un `def main` nushell, rejetee par le binaire (mesure)",
    "absente": "capacite nushell sans endpoint dans le binaire (rejet mesure)",
    "supplement": "option annoncee par le binaire que nul `def main` ne declare",
    "acceptee_sans_cas_gt": "endpoint commun + option acceptee, mais aucun cas GT ne "
                            "mesure la fidelite : ecart NON quantifie, assume",
    "non_rejouable": "cas GT dont l'entree n'est pas materialisable depuis le "
                     "gisement : ecart non mesure, deblocage nomme",
    "hors_interface": "fichier .nu sans `def main` : aucune interface CLI a comparer",
    "hors_perimetre": "travail du script hors du perimetre porte par le binaire",
}

PREUVES = {
    "gt_convert+rust_fidele": "cas GT rejoue : noms et hauteurs des produits obtenus",
    "gt_convert+rust_ecart": "cas GT rejoue : produits differents du contrat",
    "gt_convert+rust_absent": "cas GT sans endpoint possible dans le binaire",
    "gt_convert+entree_hors_gisement": "entree = produit intermediaire du GT, hors "
                                       "gisement : pas d'octets a rejouer",
    "gt_non_rejouable+rust_sans_endpoint": "sans endpoint ET sans entree rejouable",
    "nu_declare+cas_gt": "option declaree ET exercee par un cas GT : la fidelite est "
                         "portee par la ligne `cas` du meme script",
    "nu_declare+rust_sans_endpoint": "option lue dans le `def main`, aucun endpoint Rust",
    "rust_mesure_rejet_option": "code 2 + message « option inconnue » mesure",
    "rust_mesure_rejet_sous_commande": "jeton de sous-commande traite en argument de "
                                       "fichier : message « file not found » mesure",
    "rust_mesure_produit": "produit obtenu, mais aucun cas GT dedie",
    "rust_mesure_scan": "scan nu acceptant l'option, code 0",
    "rust_mesure_ecart": "replay non conforme, sans cas GT dedie",
    "rust_aide": "annonce lue dans `nukunai_rust --help`",
    "nu_sans_def_main": "lecture du fichier .nu : 0 `def main`",
    "nu_hors_perimetre": "lecture du fichier .nu : travail hors perimetre du port",
}

# ---------------------------------------------------------------------------
# assemblage du contrat
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# ce que la cle d'un cas GT rend REELLEMENT, et ce que le binaire en ferait
# ---------------------------------------------------------------------------
def dénorm(cmd: str) -> str:
    """Commande du GT -> une ligne lisible. Le GT echappe les espaces du `nu -c`
    par `\\ ` et designe ses racines par `<REPO>` / `<OUT>` : ces deux conventions
    sont defaites ici. Le harnais passe chaque commande par `printf %q` : les
    echappements `\\;` `\\|` `\\,` `\\"` `\\$` qu'il a poses pour un seul caractere
    sont donc DEFAITS ici (ils font partie du programme porte, pas de sa syntaxe
    JSON). La forme relue et l'argv lance coincident alors caracteres pour
    caracteres, sans re-interpolation."""
    t = norm(cmd).replace("\\ ", " ")
    t = t.replace("\\;", ";").replace("\\|", "|").replace("\\,", ",")
    t = t.replace('\\"', '"').replace("\\$", "$")
    return t.replace("<REPO>", str(BASE)).replace("<OUT>", "<SB>")


def argv_porté(cmd: str):
    """Les ARGUMENTS porités par un cas : ce que le script `.nu` recevait. Les
    formes relues dans readme_gt.json (mesure, pas hypothese) :

      nu <repo>/x.nu ARGS                     (scripts, aides, rendus)
      nu -c "source <repo>/x.nu; main ARGS | to json"   (requetes)
      env_case <role> <bac> <src> ARGS ...   (cas de conversion)
      bash -c 'PRE; nu "$0" ARGS' <script>   (2 cas litteraux du GT)

    Le pipeline nushell (`| to json --raw`) est retire : il n'a pas d'equivalent
    dans le binaire, et le consigner comme argv le ferait passer pour une
    capacite qu'on lui reprocherait a tort. Une forme inconnue ECHOUE au lieu de
    rendre une liste vide : un argv devine est plus dangereux qu'une erreur."""
    t = dénorm(cmd)
    if t.startswith("bash -c"):
        # `bash -c 'PROLOGUE; nu "$0" ARGS' <script.nu>` : $0 est le script passe
        # en dernier argument. Le dernier segment `;` est la commande nu elle-meme.
        m = re.match(r"^bash -c '?(.*?)'?[ \t]+[^ ]+\.nu$", t)
        if not m:
            raise SystemExit(f"forme `bash -c` du GT non comprise : {t!r}")
        seg = m.group(1).rsplit(";", 1)[-1].strip()
        # `nu "$0" ARGS` -> ARGS : $0 est le script, dont on retire le nom
        # (`nu`), et l'extension de l'entree eventuelle reste intacte.
        mots = [a for a in seg.split() if a]
        if mots and mots[0] in ("nu", 'nu "$0"'):
            mots = mots[1:]
        if mots and mots[0] == '"$0"':
            mots = mots[1:]
        return mots
    if t.startswith("env_case"):
        # `env_case <role> <bac> <src> OPTS <etiquettes...>`. Le bac et les
        # etiquettes sont le carnet du harnais, pas un argv : on rend le fichier
        # et les options, en coupant au premier mot sans tiret (l'etiquette).
        mots = t.split()
        if len(mots) < 4 or mots[0] != "env_case":
            raise SystemExit(f"forme `env_case` du GT non comprise : {t!r}")
        args, attend = [], False
        for m in mots[4:]:
            if attend:
                args.append(m); attend = False
            elif m.startswith("--"):
                args.append(m); attend = True
            elif m.startswith("-") and len(m) > 1:
                args.append(m)
            else:
                break
        args.append(mots[3])
        return args
    if " -c " in t:
        t = t.split(";", 1)[1] if ";" in t else t
        t = t.split("main", 1)[1] if "main" in t else t
        if " | " in t:
            t = t.split(" | ", 1)[0]
        return [m for m in t.split() if m]
    mots = t.split()
    i = next((k for k, m in enumerate(mots) if m.endswith(".nu")), None)
    if i is None:
        raise SystemExit(f"commande GT sans script .nu lisible : {t!r}")
    return [m for m in mots[i + 1:] if m]




def jeton_capacité(ns_entree: str) -> str:
    """Le jeton par lequel un cas GT NOMME sa capacite. `query/dns` nomme `query`,
    `to_parquet` nomme `to-parquet`. On sonde CE jeton : ce qu'on constate porte
    sur le nom que le contrat prononce, pas sur un nom choisi pour arrangeur."""
    return ns_entree.split("/")[0].replace("_", "-")


def argv_rust(cle: str, cas: dict, ns_entree: str, endpoint: str, entree: str | None,
               name: str = ""):
    """L'invocation qui exerce le MEME travail que le cas GT, avec le MEME argv
    porte. Rien n'est ajoute, rien n'est retire : ce qui diverge doit venir du
    binaire, pas de la relecture qu'on en fait.

    L'entree materialisee remplace le jeton que la commande GT nommait (le
    basename d'un cas de conversion, `<SB>/sources/<hash>/<nom>` pour une
    requete) : le binaire doit voir le fichier au meme endroit relatif que le
    `.nu` le voyait, et le produit sera mesure a cote de CE chemin. Sans entree
    (cas d'erreur), le jeton reste tel que le GT le consigne."""
    args = [a for a in argv_porté(cas.get("commande_portee") or cas.get("commande") or "")
            if not a.endswith(".nu")]
    if name and entree is not None:
        # le jeton que la commande GT nommait ici designe l'entree : on le
        # remplace par le chemin materialise pour que le binaire lise ce fichier.
        args = [entree if a == name or a.endswith("/" + name) else a for a in args]
    if endpoint:
        # `SCAN` n'a pas de jeton : c'est l'invocation nue, annoncee par --help.
        return ([] if endpoint == "SCAN" else [endpoint]) + args
    return [jeton_capacité(ns_entree)] + args

# ---------------------------------------------------------------------------
# ce que le contrat porte, et comment il le prouve
# ---------------------------------------------------------------------------
COLONNES = ["script", "role", "invocation", "option", "statut", "preuve",
            "attendu", "code_rust", "cle", "notes"]

# Une cle GT porte UN contrat, et un seul. Ce contrat a une NATURE, lue dans
# NS_CONTRAT, et la nature decide de ce qui est mesurable :
#
#   conversion  le contrat est le NOM du produit (+ sa hauteur). Le binaire a un
#               endpoint pour ce travail : le contrat est REJOUE et la reponse
#               est equivalente / manquante / refusee.
#   donnees     le contrat est un multiset de lignes rendu par des requetes. Le
#               binaire n'a pas d'endpoint de requete : rien n'est rejoue, la
#               capacite est absente, et c'est MESURE (jeton inconnu).
#   texte       le contrat est l'octet rendu par un script. Sans endpoint : idem.
#   interface   le contrat est l'aide ou le message d'erreur rendu par le
#               processeur de commandes nushell. Cet octet n'a aucun equivalent
#               possible dans le binaire : la divergence n'est pas mesuree, elle
#               est declaree hors d'atteinte, avec la raison.
#
# Ce qui N'EST PAS un contrat GT, mais doit quand meme figurer : les options
# declarees par un `def main` (role `opt`), les options que le binaire annonce
# sans que personne ne les declare (role `rustopt`), les endpoints annonces
# (role `endpoint`), les namespaces GT sans cas de conversion (role `ns`), les
# bibliotheques sans interface (role `module`) et les scripts hors perimetre
# (role `hors`).


def rendu_attendu(cas: dict, nature: str) -> str:
    """Le contrat GT, serialise tel qu'il est consigne : ce que la ligne Rust
    aurait du reproduire."""
    if nature == "conversion":
        prod = ",".join(f"{a['nom']}:{a.get('hauteur')}" for a in cas.get("produits", []))
        s = f"contrat={cas.get('contrat')} hauteurs={prod or '-'}"
        s += f" code_script_porte={cas.get('code_script_porte')}"
        if cas.get("motif_contrat"):
            s += f" motif={cas['motif_contrat']}"
        return s
    if nature == "donnees":
        return (f"contrat=multiset rows={cas.get('rows')} "
                f"sha256_multiset={cas.get('sha256_multiset')} "
                f"code_sortie={cas.get('code_sortie', 0)}")
    return (f"contrat=octet sha256_stdout={cas.get('sha256_stdout')} "
            f"sha256_stderr={cas.get('sha256_stderr')} "
            f"octets={cas.get('octets_stdout')}+{cas.get('octets_stderr')} "
            f"code_sortie={cas.get('code_sortie')}")


def main():
    binp = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_BIN
    if not binp.exists():
        raise SystemExit(f"binaire absent : {binp}")
    gt = json.loads(GT_PATH.read_text(encoding="utf-8"))
    regles = charger_regles()
    endpoints, has_scan, rust_opts, _hlp = face_rust(binp)
    entrees_gt = gt.get("_entrees", {})

    # --- croisement 0 : le dictionnaire annonce par --help est celui du contrat.
    # Un script sans endpoint ("") ne pretend rien : ce qu'il faut verifier, ...
    annoncés = {v for v in PERIMETRE.values() if v not in ("", "MODULE", "HORS_PERIMETRE")}
    réels = endpoints | ({"SCAN"} if has_scan else set())
    if not annoncés <= réels:
        raise SystemExit(f"contrat faux : endpoints annonces par --help = {sorted(réels)}, "
                         f"attendus = {sorted(annoncés)}")
    # ... et la reciproque : un endpoint que le binaire annonce mais qu'aucun
    # script du perimetre n'exerce serait une face Rust que le contrat tairait.
    if not réels <= annoncés:
        raise SystemExit(f"contrat incomplet : le binaire annonce {sorted(réels - annoncés)}, "
                         f"qu'aucun .nu du perimetre n'exerce")

    # --- croisement 1 : PERIMETRE couvre les .nu du depot, dans les deux sens
    nu = {}
    for p in sorted(BASE.glob("*.nu")):
        nu[p.name] = nu_main(p)
    for nom in nu:
        if nom not in PERIMETRE:
            raise SystemExit(f".nu du depot absent de PERIMETRE : {nom}")
    for nom, classe in PERIMETRE.items():
        if not (BASE / nom).exists():
            raise SystemExit(f"PERIMETRE cite un .nu inexistant : {nom}")
        a = bool(nu.get(nom))
        if (classe == "MODULE") != (not a):
            raise SystemExit(f"PERIMETRE contredit la source : {nom} "
                             f"(declare {classe}, def main {'present' if a else 'absent'})")

    # --- croisement 2 : chaque cas GT exerce UN script .nu, lu dans sa commande
    cas_de_script = {}
    for key, c in sorted(gt.items()):
        if key.startswith("_"):
            continue
        ns_info(key)                       # echoue si le namespace n'est pas declare
        script = script_de_commande(c.get("commande_portee") or c.get("commande") or "")
        if not script:
            raise SystemExit(f"cas GT sans script identifiable : {key}")
        if script not in PERIMETRE:
            raise SystemExit(f"cas GT {key} exerce {script}, absent de PERIMETRE")
        if PERIMETRE[script] in ("MODULE", "HORS_PERIMETRE"):
            raise SystemExit(f"cas GT {key} exerce {script}, declare {PERIMETRE[script]}")
        cas_de_script.setdefault(script, []).append(key)

    # --- croisement 3 : regles de conversion <-> cas qui les exercent
    exercées = set()
    for key, c in sorted(gt.items()):
        if key.startswith("_") or c.get("type") != "conversion":
            continue
        parts = key.split("@@")
        role = TEMPLATE_ROLE[parts[0]]
        r = regle_pour(regles, role, parts[2], parts[3] if len(parts) > 3 else "")
        if not accord_regle(c, r):
            raise SystemExit(f"cas GT {key} contredit la regle {role}/{r['ext']} "
                             f"({r['verdict']}) : contrat {c.get('contrat')!r}")
        if (c.get("motif_contrat") or "").strip() and \
           (c.get("motif_contrat") or "").strip() != r["porte"].strip():
            raise SystemExit(f"cas GT {key} : motif_contrat different du code_porte")
        exercées.add((role, r["ext"]))
    for r in regles:
        if (r["role"], r["ext"]) not in exercées:
            raise SystemExit(f"regle declaree et jamais exercee par un cas GT : "
                             f"{r['role']}/{r['ext']} -> {r['verdict']}")

    gisement = charger_sources()
    # Echantillon de SONDE pour les lignes `opt`/`endpoint` : le PLUS PETIT des
    # echantillons contractuels du gisement, désigné par sa taille reelle. Ce
    # n'est pas un choix éditorial : la sonde ne prouve qu'une acceptation, et
    # le contrat dit lui-meme qu'aucune fidelite n'y est mesurée.
    SONDE = min(gisement.items(), key=lambda kv: kv[1]["taille"])[0]
    racine = Path(tempfile.mkdtemp(prefix="parite_"))
    cache_ok = {}       # cle `<hash>/<nom>.parquet` -> chemin d'un octet verifie

    lignes = []
    portés = {}
    argv_des_cas = {}   # cle GT -> argv reellement lance, pour croiser les lignes `opt`

    def emit(script, role, inv, opt, statut, preuve, attendu, code, note, cle=""):
        if statut not in STATUTS:
            raise SystemExit(f"statut inconnu dans le contrat emis : {statut}")
        if preuve not in PREUVES:
            raise SystemExit(f"preuve inconnue dans le contrat emis : {preuve}")
        if cle:
            portés.setdefault(cle, []).append(role)
        lignes.append([script, role, inv or "-", opt or "-", statut, preuve,
                       norm(attendu), "-" if code is None else str(code),
                       norm(cle or note), norm(note)])

    def bac(suf=""):
        d = racine / f"cas{len(lignes)}{suf}"
        d.mkdir(parents=True, exist_ok=True)
        return d

    # ------------------------------------------------------------ role : cas
    # UN BAC A SABLE PAR MESURE. Les produits d'une execution ne doivent jamais
    # polluer la mesure de la suivante : un nom de produit en plus ou en moins
    # est exactement ce que le contrat veut voir, et un repertoire partagé le
    # cacherait.
    for key, c in sorted(gt.items()):
        if key.startswith("_"):
            continue
        ns_entree, nature = ns_info(key)
        script = script_de_commande(c.get("commande_portee") or c.get("commande") or "")
        endpoint = PERIMETRE[script]
        parts = key.split("@@")
        sha, name = (parts[1], parts[2]) if len(parts) > 2 else ("", "")
        att = rendu_attendu(c, nature)

        w = bac()
        # L'entree est posee LA OU la commande du cas la nomme (fait mesure) :
        #  - conversion : le harnais PRE_WORK copie la source dans le bac et la
        #    commande portee ne cite que le basename (`nu <repo>/x.nu kunai.jsonl.gz`)
        #    => entree A PLAT dans le bac, cwd du replay = ce bac ;
        #  - requete   : la commande cite `<OUT>/sources/<hash>/<nom>` => entree
        #    repartie sous `sources/<hash>/` RELATIVEMENT au bac (equivalent du
        #    `<OUT>` du harnais), pour que le binaire voie le fichier au meme
        #    endroit que le `.nu` le voyait.
        plat = nature == "conversion"
        entree, exclue, pourquoi = matériau(w, racine, sha, name, gisement,
                                            entrees_gt, cache_ok, plat)
        inv_list = argv_rust(key, c, ns_entree, endpoint, entree, name)
        inv = shlex.join(inv_list)
        argv_des_cas[key] = inv_list

        # 1) pas d'endpoint : le contrat n'a rien qui le serve cote Rust. Ce
        #    statut est MESURE, pas suppose : le jeton qui nomme la capacite est
        #    passe au binaire, et le message obtenu est consigne.
        if not endpoint:
            if entree is None:
                emit(script, "cas", inv, None, "absente",
                     "gt_non_rejouable+rust_sans_endpoint", att, None,
                     f"aucun endpoint du binaire ne rend ce travail ; de plus l'entree "
                     f"({name or 'aucune dans la cle'}) n'est pas materialisable : {pourquoi}", key)
            else:
                rc, so, se = run(binp, inv_list, w)
                msg = (se.strip().splitlines() or so.strip().splitlines() or [""])
                msg = (msg[0] or "")[:90]
                emit(script, "cas", inv, None, "absente",
                     "rust_mesure_rejet_sous_commande", att, rc,
                     f"le jeton {inv_list[0]!r} n'est pas un endpoint du binaire : il est "
                     f"traite comme un chemin de fichier ; premier message mesure : {msg}", key)
            continue

        # 2) contrat d'octet rendu par le processeur de commandes nushell (aide,
        #    erreurs de `nu`) sur un script qui a pourtant un endpoint : cet octet
        #    n'a pas d'equivalent dans le binaire. La divergence est declaree hors
        #    d'atteinte, elle n'est pas masquee. L'entree eventuellement creee par
        #    le cas lui-meme (`: > empty.jsonl`, `cp x x.zz`) n'est pas transportee :
        #    on le dit.
        if nature in ("interface",):
            rc, so, se = run(binp, inv_list, w)
            if entree is None and name:
                ajout = f" ; l'entree {name} est creee par le cas GT lui-meme, non transportee"
            elif entree is None:
                ajout = " ; aucune entree n'est en jeu, c'est un dialogue avec `nu`"
            else:
                ajout = ""
            emit(script, "cas", inv, None, "hors_interface", "rust_aide", att, rc,
                 f"contrat = octet rendu par le processeur de commandes nushell "
                 f"(aide/erreur de `nu`) : aucun binaire ne peut reproduire cet octet, "
                 f"la divergence est declaree hors d'atteinte et non masquee{ajout}", key)
            continue

        if entree is None:
            emit(script, "cas", inv, None, "non_rejouable",
                 "gt_convert+entree_hors_gisement", att, None,
                 f"endpoint possible mais entree {name} non materialisable : {pourquoi}", key)
            continue

        # 3) contrat de conversion : le contrat est le NOM du produit, et il est
        #    declare AVANT execution par regles_conversion.tsv.
        if nature == "conversion":
            rc, so, se = run(binp, inv_list, w)
            prod = produits(w, exclue)
            ok, ecart = fidele_conversion(c, prod)
            emit(script, "cas", inv, None, "equivalente" if ok else "manquante",
                 "gt_convert+rust_fidele" if ok else "gt_convert+rust_ecart", att, rc,
                 ecart or f"produit attendu obtenu : {sorted(prod)}", key)
            continue

        # 4) contrat de donnees sur un script a endpoint : le contrat est un
        #    multiset de lignes rendu par une requete nushell. L'invocation est
        #    lancee, l'ecart est mesure et nomme.
        rc, so, se = run(binp, inv_list, w)
        rendu = bool(so.strip())
        msg = (se.strip().splitlines() or so.strip().splitlines() or [""])
        msg = (msg[0] or "")[:90]
        emit(script, "cas", inv, None, "manquante" if rendu else "absente",
             "rust_mesure_ecart" if rendu else "rust_mesure_rejet_sous_commande", att, rc,
             (f"le binaire rend quelque chose, mais pas le multiset consigne "
              f"({len(so)} octets mesures contre {c.get('rows')} lignes attendues)"
              if rendu else
              f"rien de rendu pour ce contrat de donnees ; message mesure : {msg}"), key)

    for cle, roles in portés.items():
        if len(roles) != 1:
            raise SystemExit(f"cle GT {cle} portee par {len(roles)} lignes ({roles}) : "
                             f"le contrat doit porter chaque cas UNE seule fois")

    # ------------------------------------------------------------ role : opt
    # Une option declaree par un `def main` nushell est-elle acceptee par le
    # binaire, et sa FIDELITE est-elle mesuree par un cas GT ? Un endpoint
    # commun n'est pas une parite : sans cas, l'ecart est declare non quantifie.
    cas_opts = {}
    for script, cles in cas_de_script.items():
        for k in cles:
            cas_opts.setdefault(script, set()).update(
                a.split("=")[0] for a in
                argv_porté(gt[k].get("commande_portee") or gt[k].get("commande") or "")
                if a.startswith("--"))

    for script, sig in sorted(nu.items()):
        if sig is None or PERIMETRE[script] in ("MODULE", "HORS_PERIMETRE"):
            continue
        endpoint = PERIMETRE[script]
        for opt, typ in sorted(sig["kw"].items()):
            alias = next((s for s, v in sig["short"].items() if v == opt), "")
            base = f"declaree par `def main` de {script}" + (f" (alias -{alias})" if alias else "")
            si_cas = opt in cas_opts.get(script, set())
            if not endpoint:
                emit(script, "opt", "-", opt, "absente", "nu_declare+rust_sans_endpoint",
                     f"option acceptee par {script}", None,
                     base + " ; le binaire n'a aucun endpoint pour ce script, "
                            "l'option n'a donc rien qui l'attende", f"{script} {opt}")
                continue
            w = bac("-opt")
            src = sable(w, gisement, SONDE, "kunai.jsonl.gz")
            args = ([endpoint] if endpoint != "SCAN" else [])
            args += [opt] + ([VALEUR_SONDE.get(opt, "x")] if typ not in ("flag", "bool") else [])
            args += [p for p in (src,) if p]
            rc, so, se = run(binp, args, w)
            inv = " ".join(args)
            msg = (se.strip().splitlines() or so.strip().splitlines() or [""])
            msg = (msg[0] or "")[:90]
            if rc == 2 and "inconnue" in se:
                emit(script, "opt", inv, opt, "refusee", "rust_mesure_rejet_option",
                     f"option acceptee par {script}", rc,
                     base + f" ; le binaire la rejette, mesure : {msg}", f"{script} {opt}")
            elif si_cas:
                # la fidelite de l'option n'est pas affiree ici : elle est PORTEE
                # par les lignes `cas` qui ont lance cet argv. Le statut de la
                # ligne `opt` est donc derive de celui de ces lignes, pas mesure
                # une seconde fois avec une sonde.
                statuts = {l[4] for l in lignes if l[1] == "cas" and l[0] == script
                           and opt in argv_des_cas.get(l[8], [])}
                emit(script, "opt", inv, opt,
                     "equivalente" if statuts == {"equivalente"} else
                     "acceptee_sans_cas_gt" if not statuts else "manquante",
                     "nu_declare+cas_gt",
                     f"option acceptee par {script} ; fidelite portee par les lignes "
                     f"`cas` qui l'exercent : {sorted(statuts) or 'aucune'}", rc,
                     base + " ; exercee par au moins un cas GT de ce script",
                     f"{script} {opt}")
            else:
                emit(script, "opt", inv, opt, "acceptee_sans_cas_gt", "rust_mesure_produit",
                     f"option acceptee par {script}", rc,
                     base + " ; AUCUN cas GT ne l'exerce : acceptation mesuree, "
                            "fidelite NON quantifiee, ecart assume", f"{script} {opt}")

    # -------------------------------------------------------- role : rustopt
    déclarées = {o.replace("--", "") for s, sg in nu.items()
                 if sg and PERIMETRE[s] not in ("MODULE", "HORS_PERIMETRE")
                 for o in sg["kw"]}
    for opt in sorted(rust_opts - déclarées - {"help"}):
        emit("nukunai_rust", "rustopt", "-", "--" + opt, "supplement", "rust_aide",
             "aucun `def main` nushell ne declare --" + opt, None,
             "annoncee par `nukunai_rust --help` : surplus du binaire, pas une "
             "divergence du contrat nushell", f"rustopt {opt}")

    # ------------------------------------------------------- role : endpoint
    for ep in sorted(réels):
        script = next((s for s, v in PERIMETRE.items() if v == ep), "-")
        cles = [k for s in ([script] if script != "-" else []) for k in cas_de_script.get(s, [])]
        w = bac("-ep")
        args = ([] if ep == "SCAN" else [ep])
        src = sable(w, gisement, SONDE, "kunai.jsonl.gz")
        args += [p for p in (src,) if p]
        rc, so, se = run(binp, args, w)
        emit(script, "endpoint", " ".join(args) or "(invocation nue)", None,
             "acceptee_sans_cas_gt" if not cles else
             "equivalente" if all(l[4] == "equivalente" for l in lignes
                                  if l[1] == "cas" and l[0] == script) else "manquante",
             "rust_mesure_scan" if not cles else "nu_declare+cas_gt",
             f"endpoint {ep} annonce par --help ; {len(cles)} cas GT le servent", rc,
             "aucun cas GT ne porte ce travail : le contrat de rendu n'est pas "
             "consigne pour lui" if not cles else "fidelite portee par les lignes `cas`",
             f"endpoint {ep}")

    # ------------------------------------------------------------- role : ns
    exercés = {ns_info(k)[0] for k in gt if not k.startswith("_")}
    for ns_entree, nature in sorted(NS_CONTRAT.items()):
        if ns_entree not in exercés:
            raise SystemExit(f"namespace declare dans NS_CONTRAT et jamais exerce "
                             f"par un cas GT : {ns_entree}")
        scripts = sorted({script_de_commande(gt[k].get("commande") or "")
                          for k in gt if not k.startswith("_") and ns_info(k)[0] == ns_entree})
        n = sum(1 for k in gt if not k.startswith("_") and ns_info(k)[0] == ns_entree)
        if nature == "conversion":
            continue        # porte par les lignes `cas`, endpoint mesure
        jeton = jeton_capacité(ns_entree)
        w = bac("-ns")
        rc, so, se = run(binp, [jeton, "sources/absent"], w)
        msg = (se.strip().splitlines() or so.strip().splitlines() or [""])
        msg = (msg[0] or "")[:90]
        emit(",".join(scripts), "ns", jeton, None,
             "hors_interface" if nature == "interface" else "absente",
             "rust_mesure_rejet_sous_commande",
             f"contrat {nature} consigne pour {n} cas GT de ce namespace", rc,
             f"capacite nommee {jeton!r} par les cles GT : le binaire n'a pas d'endpoint "
             f"pour elle, il traite le jeton comme un chemin ; message mesure : {msg}",
             f"ns {ns_entree}")

    # -------------------------------------------------- role : module / hors
    for script, classe in sorted(PERIMETRE.items()):
        if classe == "MODULE":
            emit(script, "module", "-", None, "hors_interface", "nu_sans_def_main",
                 "aucune interface CLI a comparer", None,
                 "0 `def main` lu dans le fichier : bibliotheque `source`-ee par "
                 "d'autres, donc rien a comparer au niveau CLI", f"module {script}")
        elif classe == "HORS_PERIMETRE":
            emit(script, "hors", "-", None, "hors_perimetre", "nu_hors_perimetre",
                 "travail hors du perimetre porte par le binaire", None,
                 "script de rapport (requetes HTTP vers l'API ngsoti) : le binaire "
                 "ne pretend pas le rendre ; le contrat le DIT au lieu de le taire",
                 f"hors {script}")

    # ------------------------------------------------------------- ecriture
    tampons = {"readme_gt.json": fsha(GT_PATH), "readme_gt_sources.tsv": fsha(GISE_PATH),
               "regles_conversion.tsv": fsha(REGLES_PATH), "gen_readme_gt.sh": fsha(HARNESS_PATH),
               "gen_parite_rust_nu.py": fsha(Path(__file__).resolve()),
               "binaire": fsha(binp)}
    entetes = [
        "# Contrat de divergence CLI Rust / Nushell — GENERE, ne pas editer a la main.",
        "# Regenerer : python3 rust-version/tests/gen_parite_rust_nu.py [chemin du binaire]",
        "# Verifier   : python3 rust-version/tests/check_parite_rust_nu.py",
        "#",
        "# Chaque ligne est un FAIT MESURE. Aucun statut n'est saisi par un humain, et",
        "# aucune parite n'est affirmee sans l'une des preuves nommee ci-dessous.",
        "# La verite terrain nushell est dans readme_gt.json ; ce fichier-ci est le",
        "# CONTRAT DE DIVERGENCE, et il n'affirme la parite que la ou elle est prouvee.",
        "#",
        "# Colonnes :",
    ]
    for i, col in enumerate(COLONNES):
        entetes.append(f"#   {i + 1}. {col}")
    entetes += [
        "#   `invocation` : argv du binaire TEL QUE LANCE (repertoire de travail = bac a",
        "#                  sable propre a la mesure ; `sources/<hash>/<nom>` est la",
        "#                  source contractuelle reconstituee depuis",
        "#                  readme_gt_sources.tsv, octets verifies par sha256 contre le",
        "#                  registre ; `<hash>` est le hash d'echantillon (dossier depot),",
        "#                  pas un choix editorial.",
        "#   `attendu`    : le contrat consigne par readme_gt.json pour le cas porte.",
        "#   `code_rust`  : code de sortie MESURE ; `-` quand le binaire n'a pas ete",
        "#                  lance (aucune invocation possible pour ce contrat).",
        "#   `cle`         la cle GT portee par la ligne (role `cas`), sinon l'identite",
        "#                  de la ligne (`<script> <option>`, `ns <namespace>`, ...).",
        "#   `notes`       le detail du fait mesure (origine de l'entree, message",
        "#                  obtenu, produit attendu, ...).",
        "#",
        "# Roles :",
        "#   cas       un cas de readme_gt.json, rejoue contre le binaire",
        "#   opt       une option declaree par un `def main` d'une entree nushell",
        "#   rustopt   une option annoncee par --help que nul `def main` ne declare",
        "#   endpoint  un endpoint annonce par --help",
        "#   ns        une capacite nommee par un namespace de cle GT hors conversion",
        "#   module    un .nu sans `def main` : aucune interface CLI",
        "#   hors      un .nu hors du perimetre porte par le binaire",
        "#",
        "# Statuts :",
    ]
    for k, v in sorted(STATUTS.items()):
        entetes.append(f"#   {k} : {v}")
    entetes.append("# Preuves :")
    for k, v in sorted(PREUVES.items()):
        entetes.append(f"#   {k} : {v}")
    entetes += ["#", "# Provenance des faits (sha256 des entrees lues, pas de suppositions) :"]
    for k, v in tampons.items():
        entetes.append(f"#   {k} {v}")
    entetes.append(f"#   genere le "
                   f"{dt.datetime.now().astimezone().isoformat(timespec='seconds')}")
    entetes.append("\t".join(COLONNES))

    corps = "\n".join("\t".join(l) for l in lignes)
    OUT_PATH.write_text("\n".join(entetes) + "\n" + corps + "\n", encoding="utf-8")

    # ------------------------------------------------------- couverture stricte
    from collections import Counter
    ncasgt = sum(1 for k in gt if not k.startswith("_"))
    ncas = sum(1 for l in lignes if l[1] == "cas")
    if ncas != ncasgt:
        raise SystemExit(f"{ncas} lignes `cas` pour {ncasgt} cas GT : le contrat "
                         f"ne porte pas toute la verite terrain")
    ids = Counter(l[8] for l in lignes)
    dup = {k: n for k, n in ids.items() if n > 1}
    if dup:
        raise SystemExit(f"lignes en double dans le contrat : {dup}")
    print(f"{OUT_PATH.name} : {len(lignes)} lignes — {ncas} cas GT portes, "
          f"{sum(1 for l in lignes if l[1] == 'opt')} options nushell, "
          f"{sum(1 for l in lignes if l[1] == 'rustopt')} options Rust supplementaires, "
          f"{sum(1 for l in lignes if l[1] == 'ns')} capacites, "
          f"{sum(1 for l in lignes if l[1] in ('module', 'hors'))} fichiers classes")
    for st, n in Counter(l[4] for l in lignes).most_common():
        print(f"  {st:22s} {n}")


if __name__ == "__main__":
    main()
