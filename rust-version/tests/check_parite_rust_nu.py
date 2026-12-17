#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Contrat de parite CLI Rust / scripts Nushell — VERIFICATEUR INDEPENDANT.

Le contrat est `parite_rust_nu.tsv`, genere par `gen_parite_rust_nu.py`. Ce
programme recalcule les memes faits par un chemin DISTINCT et peut donc
CONTREDIRE le generateur : il relit lui-meme les `def main` des `.nu`, l'aide
reelle du binaire, le registre des sources, les octets du depot, la cle de
chaque cas et les regles de conversion. Aucune ligne du TSV n'est tenue pour
vraie parce que le generateur l'a ecrite.

Deux regimes :

  * par defaut : verification statique (sans rejouer les `cas`), ~20 s. Les
    lignes `cas` sont verifiees sur leur script, leur invitation, leur `attendu`
    reserialise, leur triplet (statut, preuve, code) restreint par la branches
    de fait derivee (endpoint du script, nature du contrat, materialisabilite
    de l'entree) ; les lignes `opt`/`endpoint`/`ns` sont reconfrontrees a
    l'aide reelle du binaire et a des sondes rejouees.

    Ce regime est mesure comme AVEUGLE sur deux sortes de mensonges : un code
    de sortie `code_rust` falsifie et une note citant un message que le
    binaire n'a jamais emis. La ligne reste structurellement legale et toutes
    ses colonnes restent coherentes entre elles : seule la reexecution le
    prouve. `test_verificateur_contredit.py` le demontre (5 corruptions
    contredites sans rejouer, 2 seulement avec `--rejouer`).

  * avec --rejouer : en plus, chaque cas GT est rejoue dans un bac a sable
    reconstruit a l'identique (les octets d'entree sont controles par le sha256
    consigne par le GT) et le statut, la preuve, le code, l'attendu,
    l'invitation et la note de chaque ligne `cas` sont RECALCULES et compares
    octet a octet a la ligne consignee.

Code de sortie : 0 si le contrat relu concordait avec les faits, 1 sinon.
Chaque divergence est listee, precedee de la section qui la porte.

Usage : python3 rust-version/tests/check_parite_rust_nu.py [--rejouer] [--tsv fichier]

`--tsv fichier` lit un contrat de test au lieu de `parite_rust_nu.tsv`
(utile pour prouver que le verificateur CONTREDIT un contrat corrompu).
"""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent.parent
TESTS = BASE / "rust-version" / "tests"
GT_PATH = TESTS / "readme_gt.json"
GISE_PATH = TESTS / "readme_gt_sources.tsv"
REGLES_PATH = TESTS / "regles_conversion.tsv"
HARNESS_PATH = TESTS / "gen_readme_gt.sh"
OUT_PATH = TESTS / "parite_rust_nu.tsv"
DEFAULT_BIN = BASE / "rust-version" / "target" / "release" / "nukunai_rust"

COLONNES = ["script", "role", "invocation", "option", "statut", "preuve",
            "attendu", "code_rust", "cle", "notes"]

# ---------------------------------------------------------------------------
# tables du contrat transcrites ici. Aucune n'est recopiee du generateur :
# chacune est recroisee plus bas contre la source de fait qui la fonde (les
# .nu du depot, l'aide du binaire, le registre des sources), si bien qu'une
# erreur de transcription devient une divergence signalee, pas un oubli.
# ---------------------------------------------------------------------------

# Classe de chaque .nu du depot. La partie « MODULE <=> aucun `def main` » est
# reverifiee ; la parite d'ensemble (tous les .nu presents) aussi.
PERIMETRE = {
    "kunai_to_parquet.nu": "to-parquet",
    "kunai_filter_events.nu": "filter-events",
    "kunai_detect_compromise.nu": "SCAN",
    "kunai_to_flatten_parquet.nu": "",
    "kunai_queries.nu": "",
    "kunai_events_analysis.nu": "",
    "kunai_print_events_table.nu": "",
    "ngsoti_all.nu": "HORS_PERIMETRE",
    "ngsoti_report.nu": "HORS_PERIMETRE",
    "kunai_local_cfg.nu": "MODULE",
    "kunai_requests.nu": "MODULE",
    "kunai_rules.nu": "MODULE",
    "kunai_rules_local.nu": "MODULE",
    "ngsoti_detail.nu": "MODULE",
    "ref_count.nu": "MODULE",
}

# Template de cle GT -> role de `regles_conversion.tsv`.
TEMPLATE_ROLE = {
    "to_parquet": "toparquet",
    "to_flatten_parquet": "flatten",
    "filter_events": "filter",
}

# Namespace de cle GT -> NATURE du contrat consigne par le GT.
NS_CONTRAT = {
    "to_parquet": "conversion",
    "to_flatten_parquet": "conversion",
    "filter_events": "conversion",
    "query": "donnees",
    "events_analysis": "donnees",
    "events_table": "donnees",
    "readme/help": "interface",
    "readme/aide_query": "interface",
    "readme/aide_script": "interface",
    "readme/erreur": "interface",
    "readme/rendu": "texte",
}

# Valeur d'essai par option a valeur, pour les sondes sans cas GT dedie.
VALEUR_SONDE = {
    "--output": "cible.parquet",
    "--family": "connect",
    "--ioc": "misp.iocs",
    "--profile": "all",
    "--cache-dir": ".",
    "--events_id": "1",
}


def norm(t: str) -> str:
    return re.sub(r"\s+", " ", t).strip()


def fsha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# fait 1 : la signature `def main` d'un .nu, relue independamment
# (dernier bloc `[ ... ]` equilibre en crochets de chaque `def main`).
# ---------------------------------------------------------------------------
def lire_def_main(path: Path):
    txt = path.read_text(encoding="utf-8", errors="replace")
    blocs = []
    i = 0
    while True:
        j = txt.find("def main", i)
        if j == -1:
            break
        k = txt.find("[", j)
        if k == -1:
            break
        profondeur, m = 1, k + 1
        while m < len(txt) and profondeur:
            if txt[m] == "[":
                profondeur += 1
            elif txt[m] == "]":
                profondeur -= 1
            m += 1
        blocs.append(txt[k + 1:m - 1])
        i = m
    if not blocs:
        return None
    entree = {"kw": {}, "short": {}, "pos": []}
    for brut in blocs[-1].splitlines():
        ligne = re.sub(r"#.*$", "", brut).strip()
        if not ligne:
            continue
        m = re.match(r"--([A-Za-z0-9][A-Za-z0-9-]*)\s*(?:\((-?[A-Za-z0-9])\))?\s*(?::\s*(.+))?$", ligne)
        if m:
            nom = "--" + m.group(1)
            entree["kw"][nom] = "flag" if not m.group(3) else norm(m.group(3)).split()[0]
            entree["pos"].append(nom)
            if m.group(2):
                entree["short"][m.group(2)] = nom
            continue
        m = re.match(r"^--([A-Za-z0-9-]+)\s*=\s*(.+)$", ligne)
        if m:
            entree["kw"]["--" + m.group(1)] = "flag"
            entree["pos"].append("--" + m.group(1))
            continue
        m = re.match(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?::\s*(.+))?$", ligne)
        if m:
            entree["pos"].append(m.group(1))
    return entree


# ---------------------------------------------------------------------------
# fait 2 : la face reelle du binaire, lue dans son aide.
# ---------------------------------------------------------------------------
def face_rust(binp: Path):
    p = subprocess.run([str(binp), "--help"], capture_output=True, timeout=30)
    if p.returncode != 0:
        raise SystemExit(f"`{binp} --help` a echoue (code {p.returncode})")
    aide = p.stdout.decode("utf-8", "replace")
    endpoints = set(re.findall(r"nukunai_rust\s+([a-z][a-z-]+)\s+\[OPTIONS\]", aide))
    has_scan = bool(re.search(r"nukunai_rust\s+\[OPTIONS\]\s+\[FILES", aide))
    opts = set(re.findall(r"(?<![\w-])--([a-z][a-z-]+)", aide))
    return endpoints, has_scan, opts, aide


# ---------------------------------------------------------------------------
# fait 3 : le registre des sources et les octets contractuels.
# ---------------------------------------------------------------------------
def charger_gisement():
    """Cles = HASH D'ECHANTILLON (nom du dossier `logs/ngsoti/<hash>/…`), pas
    le sha256 de fichier : ce sont deux choses differentes."""
    gisement = {}
    for ligne in GISE_PATH.read_text(encoding="utf-8").splitlines():
        if ligne.startswith("#") or not ligne.strip():
            continue
        f = ligne.split("\t")
        if len(f) != 7:
            continue
        sha, taille, depot, _, miroir, miroir_sha, _ = f
        loc, est_gz = BASE / depot, False
        if not loc.exists() and miroir != "-":
            loc, est_gz = BASE / miroir, True
        if not loc.exists():
            raise SystemExit(f"source absente du disque : {depot}")
        reference = miroir_sha if est_gz else sha
        if fsha(loc) != reference:
            raise SystemExit(f"PROVENANCE invalide : {depot}")
        octets = gzip.decompress(loc.read_bytes()) if est_gz else loc.read_bytes()
        gisement[Path(depot).parent.name] = {
            "octets": octets, "taille": int(taille), "depot": depot,
            "sha": sha, "est_gz": est_gz}
    return gisement


def octets_source(sha: str, name: str, gisement):
    """Octets contractuels d'une entree `.jsonl` / `.gz`. `.parquet` et les
    entrees hors gisement rendent None avec la raison."""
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


def octets_cache_parquet(sha: str, name: str, gisement, gt_entrees, cache_ok: dict,
                         regen_racine):
    """Octets d'une entree `.parquet` : ceux que le GT CONSIGNE dans `_entrees`
    (role=cache, sha256), retrouves dans l'exemplaire du depot, sinon regeneres
    par le script porte ; le resultat est controle contre le sha256 consigne.
    `regen_racine=None` interdit la regeneration (mode par defaut, sans ecrire)."""
    cle = f"{sha}/{name}"
    consigne = gt_entrees.get(cle)
    if not consigne or consigne.get("role") != "cache":
        return None, f"entree {name} absente de `_entrees` du GT : aucun octet consigne a rejouer"
    voulu = consigne["sha256"]
    if cle in cache_ok:
        return cache_ok[cle]
    exemplaire = BASE / "logs" / "ngsoti" / sha / name
    if exemplaire.exists() and fsha(exemplaire) == voulu:
        cache_ok[cle] = (exemplaire.read_bytes(), "exemplaire du depot, octet egal au consigne")
        return cache_ok[cle]
    if regen_racine is None:
        return None, (f"exemplaire {name} absent du depot : la regeneration est reservee "
                      f"au mode --rejouer (lancez-le)")
    regen = regen_racine / "regen"
    regen.mkdir(parents=True, exist_ok=True)
    source_nom = next((k.split("/", 1)[1] for k, v in gt_entrees.items()
                       if k.startswith(sha + "/") and v.get("role") == "source"), None)
    if source_nom is None:
        return None, "aucune entree role=source pour ce hash : cache non regenerable"
    source_octets, _ = octets_source(sha, source_nom, gisement)
    if source_octets is None:
        return None, "source non materialisable : regeneration du cache impossible"
    (regen / source_nom).write_bytes(source_octets)
    base = Path(name).stem
    for s in sorted(n for n in ("kunai_to_parquet.nu", "kunai_rules.nu",
                                "kunai_rules_local.nu", "kunai_local_cfg.nu")
                    if (BASE / n).exists()):
        (regen / s).write_bytes((BASE / s).read_bytes())
    p = subprocess.run(["nu", "kunai_to_parquet.nu", source_nom, "--output", base,
                        "--infer-schema", "200000"], cwd=str(regen),
                       capture_output=True, timeout=1800)
    exclusions = {source_nom}
    touve = next((f for f in sorted(regen.rglob("*"))
                  if f.is_file() and f.name not in exclusions and fsha(f) == voulu), None)
    if touve is None:
        return None, (f"regeneration du cache sans l'octet consigne (code "
                      f"{p.returncode}) : {norm(p.stderr.decode('utf-8', 'replace'))[:80]}")
    cache_ok[cle] = (touve.read_bytes(), "regenere par le script porte, octet verifie")
    return cache_ok[cle]


def entree_materialisable(sha: str, name: str, gisement, gt_entrees):
    """L'entree du cas est-elle retrouvable SANS ecrire, a partir des faits :
    gisement pour les `.jsonl`/`.gz`, registre `_entrees` pour les `.parquet`
    (exemplaire du depot au sha consigne, sinon regeneration possible par le
    script porte tant qu'une entree role=source du meme hash existe)."""
    if not name:
        return False, "aucune entree dans la cle du cas"
    if name.endswith(".gz") or name.endswith(".jsonl"):
        return (sha in gisement), \
            ("source du gisement" if sha in gisement else
             f"echantillon {sha[:12]} absent du gisement contractuel")
    if name.endswith(".parquet"):
        cons = gt_entrees.get(f"{sha}/{name}")
        if not cons or cons.get("role") != "cache":
            return False, f"parquet {name} absent de `_entrees` (role=cache) : aucun octet consigne"
        exemplaire = BASE / "logs" / "ngsoti" / sha / name
        if exemplaire.exists() and fsha(exemplaire) == cons["sha256"]:
            return True, "exemplaire du depot, octet egal au consigne"
        source = next((v for k, v in gt_entrees.items()
                       if k.startswith(sha + "/") and v.get("role") == "source"), None)
        if source:
            return True, "exemplaire absent : regenerable par le script porte (verifie au --rejouer)"
        return False, "ni exemplaire au sha consigne, ni source pour regenerer le cache"
    return False, f"extension {Path(name).suffix} sans filiere d'octets contractuels"


def octets_entree(sha: str, name: str, gisement, gt_entrees, cache_ok: dict,
                  regen_racine):
    octets, info = octets_source(sha, name, gisement)
    if octets is None and name.endswith(".parquet"):
        octets, info = octets_cache_parquet(sha, name, gisement, gt_entrees,
                                            cache_ok, regen_racine)
    return octets, info


def matiere(work: Path, sha: str, name: str, gisement, gt_entrees, cache_ok: dict,
            a_plat: bool, regen_racine):
    """Pose l'entree du cas la ou la commande la nomme. Rend
    (chemin_relatif_dans_le_bac, chemin_a_exclure, origine) ou (None, None, raison)."""
    octets, info = octets_entree(sha, name, gisement, gt_entrees, cache_ok, regen_racine)
    if octets is None:
        return None, None, info
    if a_plat:
        (work / name).write_bytes(octets)
        return name, name, info
    d = work / "sources" / sha
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_bytes(octets)
    rel = str(Path("sources") / sha / name)
    return rel, rel, info


# ---------------------------------------------------------------------------
# le programme porte par la cle d'un cas GT
# ---------------------------------------------------------------------------
def script_de_commande(cmd: str) -> str:
    m = re.search(r"([A-Za-z0-9_-]+\.nu)\b", cmd)
    return m.group(1) if m else ""


def denorm(cmd: str) -> str:
    t = norm(cmd).replace("\\ ", " ")
    t = t.replace("\\;", ";").replace("\\|", "|").replace("\\,", ",")
    t = t.replace('\\"', '"').replace("\\$", "$")
    return t.replace("<REPO>", str(BASE)).replace("<OUT>", "<SB>")


def argv_porte(cmd: str):
    """Les arguments que recut le `main` du script .nu du cas, relus dans la
    commande mesuree. Le script .nu lui-meme est retire : on rejecte ce qui
    suit le nom du script (les formes `nu <script> args…`),
    `env_case <etu> <out> <src> args…`, `bash -c '…; main args…' <script>` et
    `nu -c 'source <script>; main args…'`."""
    t = denorm(cmd)
    if t.startswith("bash -c"):
        m = re.match(r"^bash -c '?(.*?)'?[ \t]+[^ ]+\.nu$", t)
        if not m:
            raise SystemExit(f"forme `bash -c` du GT non comprise : {t!r}")
        seg = m.group(1).rsplit(";", 1)[-1].strip()
        mots = [a for a in seg.split() if a]
        while mots and mots[0] in ('nu', '"$0"'):
            mots = mots[1:]
        return mots
    if t.startswith("env_case"):
        mots = t.split()
        if len(mots) < 4 or mots[0] != "env_case":
            raise SystemExit(f"forme `env_case` du GT non comprise : {t!r}")
        args, attend = [], False
        for m in mots[4:]:
            if attend:
                args.append(m)
                attend = False
            elif m.startswith("--"):
                args.append(m)
                attend = True
            elif m.startswith("-") and len(m) > 1 and not m[1:].isdigit():
                args.append(m)
                attend = True if len(m) == 2 else False
            elif m in ("f5", "pout", "t1", "pflat", "-"):
                break
            else:
                break
        args.append(mots[3])
        return args
    if " -c " in t:
        t = t.split(";", 1)[1] if ";" in t else t
        if "main" in t:
            t = t.split("main", 1)[1]
        if " | " in t:
            t = t.split(" | ", 1)[0]
        return [m for m in t.split() if m]
    mots = t.split()
    i = next((k for k, m in enumerate(mots) if m.endswith(".nu")), None)
    if i is None:
        raise SystemExit(f"commande GT sans script .nu lisible : {t!r}")
    return [m for m in mots[i + 1:] if m]


def jeton_capacite(ns: str) -> str:
    return ns.split("/")[0].replace("_", "-")


def ns_info(cle: str):
    ns = cle.split("@@")[0]
    for candidat in (ns, ns.split("/")[0]):
        if candidat in NS_CONTRAT:
            return candidat, NS_CONTRAT[candidat]
    raise KeyError(f"namespace de cas GT sans entree declaree : {ns!r}")


def argv_rust(cle: str, cas: dict, ns: str, endpoint: str, entree: str | None,
              name: str = ""):
    args = [a for a in argv_porte(cas.get("commande_portee") or cas.get("commande") or "")
            if not a.endswith(".nu")]
    if name and entree is not None:
        args = [entree if a == name or a.endswith("/" + name) else a for a in args]
    if endpoint:
        return ([] if endpoint == "SCAN" else [endpoint]) + args
    return [jeton_capacite(ns)] + args


# ---------------------------------------------------------------------------
# rendu attendu : le contrat serialise, reserialise ici a l'identique
# ---------------------------------------------------------------------------
def rendu_attendu(cas: dict, nature: str) -> str:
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


# ---------------------------------------------------------------------------
# hauteur d'un parquet : nombre de lignes lu dans son pied de page, sans
# aucune dependance (path independant du producteur). Le pied de page est un
# FileMetaData Thrift CompactProtocol : en-tete de champ `(delta_d'id << 4)`
# | `type_compact`, entiers en varint zigzag ; polars/arrow ecrivent
# `version` (1, i32), `schema` (2, liste de struct), puis `num_rows` (3, i64).
# Toute anomalie rend None (declaree), jamais d'exception.
# ---------------------------------------------------------------------------
def hauteur_parquet(path: Path):
    try:
        octets = path.read_bytes()
        if octets[:4] != b"PAR1" or octets[-4:] != b"PAR1":
            return None
        (longueur,) = struct.unpack("<I", octets[-8:-4])
        foot = octets[len(octets) - 8 - longueur:len(octets) - 8]
        n = len(foot)
        pos = [0]

        def octet():
            if pos[0] >= n:
                return None
            b = foot[pos[0]]
            pos[0] += 1
            return b

        def vlq():
            v, d = 0, 0
            while True:
                b = octet()
                if b is None:
                    return None
                v |= (b & 0x7F) << d
                d += 7
                if not (b & 0x80):
                    return v

        def zz():
            v = vlq()
            return None if v is None else (v >> 1) ^ -(v & 1)

        def valeur_champ(tipe):
            """Consomme la valeur d'un champ de struct (type compact)."""
            if tipe in (1, 2):        # TRUE / FALSE : valeur dans l'en-tete
                return True
            if tipe == 3:             # I08 : un octet brut
                return octet() is not None
            if tipe in (4, 5, 6):     # I16 / I32 / I64 : varint zigzag
                return vlq() is not None
            if tipe == 7:             # DOUBLE : 8 octets
                pos[0] += 8
                return pos[0] <= n
            if tipe == 8:             # BINAIRE / chaine : longueur puis octets
                l = vlq()
                if l is None:
                    return False
                pos[0] += l
                return pos[0] <= n
            if tipe in (9, 10):       # LISTE / ENSEMBLE
                b = octet()
                if b is None:
                    return False
                nbr, et = b >> 4, b & 0x0F
                if nbr == 0xF:        # forme longue
                    l = vlq()
                    if l is None:
                        return False
                    nbr = l
                for _ in range(nbr):
                    et2 = 2 if et in (1, 2) else et  # booleens : octet
                    if not valeur_liste(et2):
                        return False
                return True
            if tipe == 12:            # STRUCT imbriquee
                return struct_imbriquee() is not None
            return False              # MAP et types inconnus : strict

        def valeur_liste(tipe):
            """Consomme la valeur d'un element de liste (type compact)."""
            if tipe in (1, 2):
                return octet() in (0, 1, 2)
            if tipe == 3:
                return octet() is not None
            if tipe in (4, 5, 6):
                return vlq() is not None
            if tipe == 7:
                pos[0] += 8
                return pos[0] <= n
            if tipe == 8:
                l = vlq()
                if l is None:
                    return False
                pos[0] += l
                return pos[0] <= n
            if tipe in (9, 10):
                b = octet()
                if b is None:
                    return False
                nbr, et = b >> 4, b & 0x0F
                if nbr == 0xF:
                    l = vlq()
                    if l is None:
                        return False
                    nbr = l
                for _ in range(nbr):
                    if not valeur_liste(2 if et in (1, 2) else et):
                        return False
                return True
            if tipe == 12:
                return struct_imbriquee() is not None
            return False

        def struct_imbriquee():
            der = 0
            while True:
                b = octet()
                if b is None:
                    return None
                if b == 0:            # STOP : fin de struct
                    return True
                dlt, tipe = b >> 4, b & 0x0F
                if dlt == 0:          # id de champ long : varint zigzag
                    fid = zz()
                    if fid is None:
                        return None
                else:
                    fid = der + dlt
                der = fid
                if not valeur_champ(tipe):
                    return None

        # Struct racine FileMetaData : num_rows = champ 3, type I64 (6).
        der = 0
        while True:
            b = octet()
            if b is None:
                return None
            if b == 0:
                return None          # fin de struct sans num_rows
            dlt, tipe = b >> 4, b & 0x0F
            if dlt == 0:
                fid = zz()
                if fid is None:
                    return None
            else:
                fid = der + dlt
            der = fid
            if fid == 3 and tipe == 6:
                v = zz()
                return None if v is None else v
            if not valeur_champ(tipe):
                return None
    except Exception:
        return None


def produits(work: Path, exclue: str):
    """Ce que la commande a ECRIT dans le bac, entree exclue. Un parquet est
    porte avec sa hauteur lorsque son pied est lisible, sinon declare."""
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
            h = hauteur_parquet(f)
            out[rel] = {"hauteur": h} if h is not None else {"erreur": "pied non lisible"}
        else:
            out[rel] = {"taille": f.stat().st_size}
    return out


def fidele_conversion(c: dict, prod: dict) -> tuple[bool, str]:
    """Le contrat de conversion est le NOM du produit (et sa hauteur), declare
    avant execution. `RIEN`/`PANIQUE` nomment l'ABSENCE d'ecriture, rien de
    plus : un produit present sous ces verdicts est un ecart."""
    contrat = str(c.get("contrat") or "")
    if contrat in ("RIEN", "PANIQUE"):
        if prod:
            return False, (f"produits Rust {sorted(prod)} alors que le contrat "
                           f"{contrat} exige aucune ecriture")
        return True, ""
    voulu = {}
    if c.get("contrat"):
        for nom in str(c["contrat"]).split(","):
            voulu[nom.strip()] = None
    for a in c.get("produits", []):
        if a["nom"] in voulu:
            voulu[a["nom"]] = a.get("hauteur")
    obtenus = set(prod)
    if obtenus != set(voulu):
        if {Path(r).name for r in obtenus} == set(voulu):
            return False, ("produits obtenus sous d'autres chemins : "
                           f"{sorted(obtenus)} alors que le contrat porte "
                           f"{sorted(voulu)} (le binaire ecrit a cote de l'entree, "
                           f"le contrat l'attend dans le repertoire de la commande)")
        return False, f"produits Rust {sorted(obtenus)} != attendus {sorted(voulu)}"
    for nom, h in voulu.items():
        if h is not None and prod[nom].get("hauteur") != h:
            return False, f"{nom} : hauteur Rust {prod[nom].get('hauteur')} != GT {h}"
    return True, ""


def executer(binp: Path, args, work: Path):
    try:
        p = subprocess.run([str(binp)] + args, cwd=str(work),
                           capture_output=True, timeout=300)
        return (p.returncode,
                p.stdout.decode("utf-8", "replace"),
                p.stderr.decode("utf-8", "replace"))
    except subprocess.TimeoutExpired:
        return 124, "", "TIMEOUT"


def premier_message(so: str, se: str) -> str:
    msg = (se.strip().splitlines() or so.strip().splitlines() or [""])
    return (msg[0] or "")[:90]


# ---------------------------------------------------------------------------
# regles de conversion (un contrat declare avant execution)
# ---------------------------------------------------------------------------
def lire_regles():
    regles = []
    for ligne in REGLES_PATH.read_text(encoding="utf-8").splitlines():
        if ligne.startswith("#") or not ligne.strip():
            continue
        f = ligne.split("\t")
        if len(f) != 4 or f[0] == "role":
            continue
        if f[2] not in ("produit", "RIEN", "PANIQUE"):
            raise SystemExit(f"verdict inconnu dans regles_conversion.tsv : {f[2]!r}")
        regles.append({"role": f[0], "ext": f[1], "verdict": f[2], "porte": f[3]})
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
    cand = [r for r in regles if r["role"] == role and
            (r["ext"] == "output" if "--output" in opts else r["ext"] == ext_d_entree(name))]
    return cand[0] if len(cand) == 1 else None


def accord_regle(cas, regle) -> bool:
    contrat = str(cas.get("contrat") or "")
    if regle["verdict"] == "RIEN":
        return contrat == "RIEN"
    if regle["verdict"] == "PANIQUE":
        return contrat == "PANIQUE"
    return contrat not in ("", "RIEN", "PANIQUE")


# ---------------------------------------------------------------------------
# lecture STRICTE du TSV : 10 colonnes, aucune introuvable, pas de CR.
# ---------------------------------------------------------------------------
def lire_tsv(chemin=None):
    path = Path(chemin) if chemin else OUT_PATH
    txt = path.read_text(encoding="utf-8")
    if "\r" in txt:
        raise SystemExit("TSV : fin de ligne CR presente (corrompu)")
    lignes, en_tete, en_entete = [], [], True
    for num, ligne in enumerate(txt.split("\n"), 1):
        if en_entete:
            if ligne.startswith("#"):
                en_tete.append(ligne)
                continue
            en_entete = False
        if not ligne.strip():
            continue
        f = ligne.split("\t")
        if f == COLONNES:           # ligne d'en-tete de colonnes
            continue
        if len(f) != 10:
            raise SystemExit(f"TSV : {len(f)} champs a la ligne {num} (attendu : 10)")
        if any("\x00" in c for c in f):
            raise SystemExit(f"TSV : caractere NUL a la ligne {num}")
        lignes.append(f)
    if not lignes:
        raise SystemExit("TSV : aucune ligne de donnees")
    return en_tete, lignes


# ---------------------------------------------------------------------------
# le verificateur
# ---------------------------------------------------------------------------
def verifier(binp: Path, rejouer: bool, tsv_path=None) -> int:
    divergences = []

    def ecart(section: str, msg: str):
        divergences.append(f"[{section}] {msg}")

    en_tete, lignes = lire_tsv(tsv_path)
    gt = json.loads(GT_PATH.read_text(encoding="utf-8"))
    gisement = charger_gisement()

    # --- 0. identite et provenance du TSV -----------------------------------
    premiere_ligne = "# Contrat de divergence CLI Rust / Nushell — GENERE, ne pas editer a la main."
    if en_tete and en_tete[0] != premiere_ligne:
        ecart("identite", f"ligne 1 = {en_tete[0]!r}, attendu {premiere_ligne!r}")
    if "# Verifier   : python3 rust-version/tests/check_parite_rust_nu.py" not in en_tete:
        ecart("identite", "la ligne « Verifier : … check_parite_rust_nu.py » manque")
    provenance = {}
    for ligne in en_tete:
        m = re.match(r"^#\s+([A-Za-z0-9_.-]+)\s+([0-9a-f]{64})$", ligne)
        if m:
            provenance[m.group(1)] = m.group(2)
    attendus_pieces = {
        "readme_gt.json": GT_PATH, "readme_gt_sources.tsv": GISE_PATH,
        "regles_conversion.tsv": REGLES_PATH, "gen_readme_gt.sh": HARNESS_PATH,
        "gen_parite_rust_nu.py": TESTS / "gen_parite_rust_nu.py",
        "binaire": binp,
    }
    for nom, path in attendus_pieces.items():
        if nom not in provenance:
            ecart("provenance", f"{nom} absent du bloc de provenance")
            continue
        reel = fsha(path)
        if reel != provenance[nom]:
            ecart("provenance", f"{nom} : sha256 consigne {provenance[nom][:12]}… "
                  f"mais le fichier relu vaut {reel[:12]}… (TSV perime ?)")

    # --- 1. structure des lignes --------------------------------------------
    roles = {"cas", "opt", "rustopt", "endpoint", "ns", "module", "hors"}
    ok_statut_preuve = {
        "cas": {
            ("absente", "gt_non_rejouable+rust_sans_endpoint"),
            ("absente", "rust_mesure_rejet_sous_commande"),
            ("manquante", "rust_mesure_ecart"),
            ("hors_interface", "rust_aide"),
            ("non_rejouable", "gt_convert+entree_hors_gisement"),
            ("equivalente", "gt_convert+rust_fidele"),
            ("manquante", "gt_convert+rust_ecart"),
        },
        "opt": {
            ("absente", "nu_declare+rust_sans_endpoint"),
            ("refusee", "rust_mesure_rejet_option"),
            ("equivalente", "nu_declare+cas_gt"),
            ("manquante", "nu_declare+cas_gt"),
            ("acceptee_sans_cas_gt", "nu_declare+cas_gt"),
            ("acceptee_sans_cas_gt", "rust_mesure_produit"),
        },
        "rustopt": {("supplement", "rust_aide")},
        "endpoint": {
            ("acceptee_sans_cas_gt", "rust_mesure_scan"),
            ("equivalente", "nu_declare+cas_gt"),
            ("manquante", "nu_declare+cas_gt"),
        },
        "ns": {
            ("hors_interface", "rust_mesure_rejet_sous_commande"),
            ("absente", "rust_mesure_rejet_sous_commande"),
        },
        "module": {("hors_interface", "nu_sans_def_main")},
        "hors": {("hors_perimetre", "nu_hors_perimetre")},
    }
    cle_deja_vue, by_role = {}, {r: [] for r in roles}
    for i, ligne in enumerate(lignes, 1):
        script, role, inv, opt, statut, preuve, attendu, code, cle, notes = ligne
        if role not in roles:
            ecart("structure", f"ligne {i} : role inconnu {role!r}")
            continue
        by_role[role].append(ligne)
        if (statut, preuve) not in ok_statut_preuve[role]:
            ecart("structure", f"ligne {i} ({role}) : couple (statut, preuve) "
                  f"= ({statut}, {preuve}) interdit")
        if not attendu:
            ecart("structure", f"ligne {i} : attendu vide")
        if not notes or "\t" in notes or "\n" in notes:
            ecart("structure", f"ligne {i} : notes vides ou contenant un separateur")
        if role != "cas" and not cle:
            ecart("structure", f"ligne {i} : cle d'identite vide pour {role}")
        if cle in cle_deja_vue:
            ecart("structure", f"ligne {i} : cle {cle!r} deja portee a la ligne {cle_deja_vue[cle]}")
        else:
            cle_deja_vue[cle] = i
        if code != "-" and not code.isdigit():
            ecart("structure", f"ligne {i} : code_rust {code!r} ni entier ni '-'")

    # --- 2. fait : les .nu du depot et leurs `def main` ----------------------
    nu = {}
    for p in sorted(BASE.glob("*.nu")):
        nu[p.name] = lire_def_main(p)
    for nom in nu:
        if nom not in PERIMETRE:
            ecart("perimetre", f".nu du depot absent de PERIMETRE : {nom}")
    for nom, classe in PERIMETRE.items():
        if not (BASE / nom).exists():
            ecart("perimetre", f"PERIMETRE cite un .nu inexistant : {nom}")
            continue
        a = bool(nu.get(nom))
        if (classe == "MODULE") != (not a):
            ecart("perimetre", f"{nom} declare {classe}, mais son `def main` est "
                  f"{'present' if a else 'absent'}")

    # --- 3. fait : la face annoncee par le binaire ---------------------------
    endpoints, has_scan, rust_opts, _ = face_rust(binp)
    reel_endpoints = endpoints | ({"SCAN"} if has_scan else set())
    annonces = {v for v in PERIMETRE.values() if v not in ("", "MODULE", "HORS_PERIMETRE")}
    if annonces != reel_endpoints:
        ecart("face", f"endpoints annonces par --help = {sorted(reel_endpoints)}, "
              f"attendus = {sorted(annonces)}")
    declares = {o.replace("--", "") for s, sg in nu.items()
                if sg and PERIMETRE.get(s) not in ("MODULE", "HORS_PERIMETRE")
                for o in sg["kw"]}

    # --- 4. fait : les cas GT et leur couverture -----------------------------
    cas_gt = {k: c for k, c in gt.items() if not k.startswith("_")}
    cas_lignes = by_role["cas"]
    cle_cas = [l[8] for l in cas_lignes]
    if len(cle_cas) != len(set(cle_cas)):
        ecart("couverture", "une cle de cas apparait plusieurs fois")
    if set(cle_cas) != set(cas_gt):
        manque = sorted(set(cas_gt) - set(cle_cas))
        etranger = sorted(set(cle_cas) - set(cas_gt))
        if manque:
            ecart("couverture", f"{len(manque)} cas GT sans ligne : {manque[:5]}…")
        if etranger:
            ecart("couverture", f"{len(etranger)} lignes `cas` sans cas GT : {etranger[:5]}…")

    # --- 4bis. regles de conversion : chaque cas respecte celle qui le porte,
    # et chaque regle declaree est exercee par au moins un cas
    regles = lire_regles()
    regles_by_paire = {(r["role"], r["ext"]) for r in regles}
    meta_regles = (gt.get("_regles") or {}).get("regles_conversion") or {}
    if meta_regles.get("sha256") and meta_regles["sha256"] != fsha(REGLES_PATH):
        ecart("regles", "sha256 de regles_conversion.tsv consigne dans le GT != fichier relu")
    affirmees = set(tuple(x.split(":", 1)) for x in meta_regles.get("affirmees", []))
    if affirmees and affirmees != regles_by_paire:
        ecart("regles", f"paires {sorted(regles_by_paire - affirmees)} hors des affirmees "
              f"ou {sorted(affirmees - regles_by_paire)} affirmees absentes")
    exercées = set()
    for k, c in cas_gt.items():
        if c.get("type") != "conversion":
            continue
        parts = k.split("@@")
        role = TEMPLATE_ROLE.get(parts[0])
        if role is None:
            ecart("regles", f"cle de conversion sans role de regle : {k}")
            continue
        nom = parts[2] if len(parts) > 2 else ""
        opts = parts[3] if len(parts) > 3 else ""
        r = regle_pour(regles, role, nom, opts)
        if r is None:
            ecart("regles", f"regle ambiguë ou absente pour {role}/{nom}/{opts!r}")
            continue
        exercées.add((r["role"], r["ext"]))
        if not accord_regle(c, r):
            ecart("regles", f"cas {k} contredit la regle {role}/{r['ext']} "
                  f"({r['verdict']}) — contrat {c.get('contrat')!r}")
        porte = (c.get("motif_contrat") or "").strip()
        if porte and porte != r["porte"].strip():
            ecart("regles", f"cas {k} : motif_contrat different du code_porte")
    for paire in regles_by_paire - exercées:
        ecart("regles", f"regle declaree jamais exercée : {paire[0]}/{paire[1]}")
    if meta_regles.get("non_exercees"):
        ecart("regles", f"non_exercees non vide : {meta_regles['non_exercees']}")

    # --- 5. relecture des lignes `cas` ---------------------------------------
    entrees_gt = gt.get("_entrees", {})
    regen_racine = Path(tempfile.mkdtemp(prefix="verif_cache_"))
    cache_ok = {}

    def derive_cas(ligne):
        script, role, inv, opt, statut, preuve, attendu, code, cle, notes = ligne
        c = cas_gt.get(cle)
        if c is None:
            return None
        ns, nature = ns_info(cle)
        cmde = c.get("commande_portee") or c.get("commande") or ""
        script_attendu = script_de_commande(cmde)
        endpoint = PERIMETRE.get(script_attendu, None)
        parts = cle.split("@@")
        sha, name = (parts[1], parts[2]) if len(parts) > 2 else ("", "")
        args_bruts = argv_porte(cmde)
        # materialisabilite sans ecrire (le --rejouer materialisera vraiment)
        ok_entree, pourquoi = entree_materialisable(sha, name, gisement, entrees_gt)
        ent, excl = (str(Path("sources") / sha / name), str(Path("sources") / sha / name)) \
            if ok_entree and not (nature == "conversion") else \
            (name, name) if ok_entree else (None, None)
        return {
            "c": c, "ns": ns, "nature": nature, "endpoint": endpoint,
            "sha": sha, "name": name, "script": script_attendu,
            "entree": ent, "exclue": excl, "pourquoi": pourquoi,
            "attendu": rendu_attendu(c, nature),
            "inv": " ".join(argv_rust(cle, c, ns, endpoint or "", ent, name)),
            "args": args_bruts,
        }

    derives = {}
    for ligne in cas_lignes:
        d = derive_cas(ligne)
        if d is None:
            ecart("cas", f"cle {ligne[8]!r} non derivable")
            continue
        derives[ligne[8]] = d
        script, role, inv, opt, statut, preuve, attendu, code, cle, notes = ligne
        if script != d["script"]:
            ecart("cas", f"{cle} : script {script!r} consigne, relu {d['script']!r}")
        if inv != d["inv"]:
            ecart("cas", f"{cle} : invitation consignee {inv!r} != reconstructible {d['inv']!r}")
        if attendu != d["attendu"]:
            ecart("cas", f"{cle} : attendu consigne {attendu!r} != reserialise {d['attendu']!r}")
        # triplet (statut, preuve, code) restreint par la branches derivee
        ep = d["endpoint"]
        if ep is None:
            ecart("cas", f"{cle} : script {script} absent de PERIMETRE")
            continue
        entrees_ok = d["entree"] is not None
        if ep and d["nature"] == "interface":
            sp_set, pr_set, code_att = {"hors_interface"}, {"rust_aide"}, "code"
        elif not ep:
            if not entrees_ok:
                sp_set, pr_set, code_att = (
                    {"absente"}, {"gt_non_rejouable+rust_sans_endpoint"}, "-")
            else:
                sp_set, pr_set, code_att = (
                    {"absente"}, {"rust_mesure_rejet_sous_commande"}, "code")
        elif not entrees_ok:
            sp_set, pr_set, code_att = (
                {"non_rejouable"}, {"gt_convert+entree_hors_gisement"}, "-")
        elif d["nature"] == "conversion":
            sp_set, pr_set, code_att = (
                {"equivalente", "manquante"},
                {"gt_convert+rust_fidele", "gt_convert+rust_ecart"}, "code")
        else:
            sp_set, pr_set, code_att = (
                {"manquante", "absente"},
                {"rust_mesure_ecart", "rust_mesure_rejet_sous_commande"}, "code")
        if statut not in sp_set:
            ecart("cas", f"{cle} : statut {statut!r} consigne hors de la branches "
                  f"derivee {sorted(sp_set)}")
        if preuve not in pr_set:
            ecart("cas", f"{cle} : preuve {preuve!r} consignee hors de la branches "
                  f"derivee {sorted(pr_set)}")
        if (code == "-") != (code_att == "-"):
            ecart("cas", f"{cle} : code {code!r} consigne, la branches le veut {code_att}")
        # la note doit porter le fait nomme par la preuve
        exigences = {
            "gt_non_rejouable+rust_sans_endpoint": "aucun endpoint du binaire ne rend ce travail",
            "rust_mesure_rejet_sous_commande": "n'est pas un endpoint",
            "rust_aide": "hors d'atteinte",
            "gt_convert+entree_hors_gisement": "non materialisable",
            "gt_convert+rust_fidele": "produit attendu obtenu",
            "gt_convert+rust_ecart": "produits Rust",
            "rust_mesure_ecart": "rend quelque chose",
        }
        besoin = exigences.get(preuve)
        if besoin and besoin not in notes:
            ecart("cas", f"{cle} : notes sans le fait nomme ({besoin!r}) : {notes[:60]!r}")

    # --- 6. lignes `opt`, `rustopt`, `endpoint`, `ns`, `module`, `hors` ------
    sonde_sha = min(gisement.items(), key=lambda kv: kv[1]["taille"])[0]

    cas_opts = {}
    for k, c in cas_gt.items():
        script = script_de_commande(c.get("commande_portee") or c.get("commande") or "")
        for a in argv_porte(c.get("commande_portee") or c.get("commande") or ""):
            if a.startswith("--"):
                cas_opts.setdefault(script, set()).add(a.split("=")[0])

    ligne_opt = {}
    for l in by_role["opt"]:
        ligne_opt.setdefault(l[0], []).append(l)

    def sonde_args(endpoint: str, opt: str, typ: str, src: str):
        args = ([] if endpoint == "SCAN" else [endpoint])
        args += [opt] + ([VALEUR_SONDE.get(opt, "x")] if typ not in ("flag", "bool") else [])
        args += [src] if src else []
        return args

    for script, sig in sorted(nu.items()):
        if sig is None or PERIMETRE.get(script) in ("MODULE", "HORS_PERIMETRE"):
            continue
        endpoint = PERIMETRE[script]
        consignes_ici = {l[3] for l in ligne_opt.get(script, [])}
        if set(sig["kw"]) != consignes_ici:
            ecart("opt", f"{script} : options declarees {sorted(sig['kw'])} "
                  f"!= lignes consignees {sorted(consignes_ici)}")
        for opt, typ in sorted(sig["kw"].items()):
            ligne = next((l for l in ligne_opt.get(script, []) if l[3] == opt), None)
            if ligne is None:
                continue
            cle_ident = f"{script} {opt}"
            if ligne[8] != cle_ident:
                ecart("opt", f"{cle_ident} : cle consignee {ligne[8]!r}")
            if not endpoint:
                attendu_opt = f"option acceptee par {script}"
                if (ligne[4], ligne[5], ligne[2], ligne[6]) != \
                   ("absente", "nu_declare+rust_sans_endpoint", "-", attendu_opt):
                    ecart("opt", f"{cle_ident} : sans endpoint, attendu "
                          "absente/nu_declare+rust_sans_endpoint/-/" + attendu_opt)
                continue
            args = sonde_args(endpoint, opt, typ, "kunai.jsonl.gz")
            bt = Path(tempfile.mkdtemp(prefix="sonde_"))
            (bt / "kunai.jsonl.gz").write_bytes(gisement[sonde_sha]["octets"])
            rc, so, se = executer(binp, args, bt)
            inv = " ".join(args)
            if ligne[2] != inv:
                ecart("opt", f"{cle_ident} : invitation {ligne[2]!r} != sonde {inv!r}")
            if ligne[7] != str(rc):
                ecart("opt", f"{cle_ident} : code consigne {ligne[7]!r} != sonde {rc}")
            si_cas = opt in cas_opts.get(script, set())
            if rc == 2 and "inconnue" in se:
                attendu_sp, attendu_pr = "refusee", "rust_mesure_rejet_option"
            elif si_cas:
                statuts = {l[4] for l in cas_lignes if l[0] == script and opt in
                           l[2].split()}
                attendu_sp = ("equivalente" if statuts == {"equivalente"}
                              else "acceptee_sans_cas_gt" if not statuts else "manquante")
                attendu_pr = "nu_declare+cas_gt"
            else:
                attendu_sp, attendu_pr = "acceptee_sans_cas_gt", "rust_mesure_produit"
            if ligne[4] != attendu_sp or ligne[5] != attendu_pr:
                ecart("opt", f"{cle_ident} : (statut, preuve) consignes "
                      f"({ligne[4]}, {ligne[5]}) != recomputes ({attendu_sp}, {attendu_pr})")
            if si_cas:
                statuts_lignes = {l[4] for l in cas_lignes if l[0] == script and opt in
                                  l[2].split()}
                tpl = (f"option acceptee par {script} ; fidelite portee par les lignes "
                       f"`cas` qui l'exercent : {sorted(statuts_lignes) or 'aucune'}")
            else:
                tpl = f"option acceptee par {script}"
            if ligne[6] != tpl:
                ecart("opt", f"{cle_ident} : attendu {ligne[6]!r} != {tpl!r}")
            if ligne[4] == "acceptee_sans_cas_gt" and "AUCUN cas GT" not in ligne[9]:
                ecart("opt", f"{cle_ident} : note sans l'affirmation « AUCUN cas GT »")

    for l in by_role["rustopt"]:
        (script, role, inv, opt, statut, preuve, attendu, code, cle, notes) = l
        nom = opt[2:] if opt.startswith("--") else ""
        if not nom:
            ecart("rustopt", f"option mal formee : {opt!r}")
            continue
        if nom in declares or nom == "help":
            ecart("rustopt", f"--{nom} declare par un .nu : la ligne supplement est fausse")
        if nom not in rust_opts:
            ecart("rustopt", f"--{nom} absent de l'aide du binaire")
        if attendu != f"aucun `def main` nushell ne declare --{nom}":
            ecart("rustopt", f"attendu {attendu!r} pour --{nom}")
        if code != "-" or inv != "-":
            ecart("rustopt", "invocation/code attendus '-'")
        if "surplus du binaire" not in notes:
            ecart("rustopt", f"--{nom} : note sans « surplus du binaire »")

    for l in by_role["endpoint"]:
        (script, role, inv, opt, statut, preuve, attendu, code, cle, notes) = l
        m = re.match(r"^endpoint ([A-Za-z-]+)$", cle)
        ep = m.group(1) if m else ""
        if ep not in reel_endpoints:
            ecart("endpoint", f"cle {cle!r} : endpoint inconnu de l'aide")
            continue
        script_att = next((s for s, v in PERIMETRE.items() if v == ep), "-")
        if script != script_att:
            ecart("endpoint", f"{ep} : script consigne {script!r}, relu {script_att!r}")
        args = ([] if ep == "SCAN" else [ep]) + ["kunai.jsonl.gz"]
        bt = Path(tempfile.mkdtemp(prefix="endpoint_"))
        (bt / "kunai.jsonl.gz").write_bytes(gisement[sonde_sha]["octets"])
        rc, so, se = executer(binp, args, bt)
        inv_att = " ".join(args) or "(invocation nue)"
        if inv != inv_att:
            ecart("endpoint", f"{ep} : invitation {inv!r} != {inv_att!r}")
        if code != str(rc):
            ecart("endpoint", f"{ep} : code {code!r} != sonde {rc}")
        cles = [k for k, c in cas_gt.items()
                if script_de_commande(c.get("commande_portee") or c.get("commande") or "") == script]
        statuts_cas = {l[4] for l in cas_lignes if l[0] == script}
        if not cles:
            sp_att, pr_att = "acceptee_sans_cas_gt", "rust_mesure_scan"
        else:
            sp_att = "equivalente" if statuts_cas == {"equivalente"} else "manquante"
            pr_att = "nu_declare+cas_gt"
        if statut != sp_att or preuve != pr_att:
            ecart("endpoint", f"{ep} : (statut, preuve) ({statut}, {preuve}) != "
                  f"({sp_att}, {pr_att}) pour {len(cles)} cas")
        tpl = f"endpoint {ep} annonce par --help ; {len(cles)} cas GT le servent"
        if attendu != tpl:
            ecart("endpoint", f"{ep} : attendu {attendu!r} != {tpl!r}")
        if sp_att == "acceptee_sans_cas_gt" and "aucun cas GT" not in notes:
            ecart("endpoint", f"{ep} : note sans « aucun cas GT »")

    for ns, nature in sorted(NS_CONTRAT.items()):
        if nature == "conversion":
            continue
        cles_ns = [k for k in cas_gt if ns_info(k)[0] == ns]
        if not cles_ns:
            ecart("ns", f"namespace {ns} declare mais jamais exerce par un cas GT")
            continue
        scripts = sorted({script_de_commande(c.get("commande_portee") or c.get("commande") or "")
                          for k, c in ((k, cas_gt[k]) for k in cles_ns)})
        jeton = jeton_capacite(ns)
        bt = Path(tempfile.mkdtemp(prefix="ns_"))
        rc, so, se = executer(binp, [jeton, "sources/absent"], bt)
        ligne = next((l for l in by_role["ns"] if l[8] == f"ns {ns}"), None)
        if ligne is None:
            ecart("ns", f"ligne `ns {ns}` manquante")
            continue
        (lgs_script, lgs_role, lgs_inv, lgs_opt, lgs_statut, lgs_preuve,
         lgs_attendu, lgs_code, lgs_cle, lgs_notes) = ligne
        if ",".join(scripts) != lgs_script:
            ecart("ns", f"{ns} : script {lgs_script!r}, attendu {','.join(scripts)!r}")
        if jeton != lgs_inv:
            ecart("ns", f"{ns} : invocation {lgs_inv!r} != {jeton!r}")
        sp_att = "hors_interface" if nature == "interface" else "absente"
        if lgs_statut != sp_att or lgs_preuve != "rust_mesure_rejet_sous_commande":
            ecart("ns", f"{ns} : statut/preuve ({lgs_statut}, {lgs_preuve}) != "
                  f"({sp_att}, rust_mesure_rejet_sous_commande)")
        if lgs_code != str(rc):
            ecart("ns", f"{ns} : code {lgs_code!r} != sonde {rc}")
        tpl = f"contrat {nature} consigne pour {len(cles_ns)} cas GT de ce namespace"
        if lgs_attendu != tpl:
            ecart("ns", f"{ns} : attendu {lgs_attendu!r} != {tpl!r}")
        if "capacite nommee" not in lgs_notes:
            ecart("ns", f"{ns} : note sans « capacite nommee »")

    for l in by_role["module"]:
        (script, role, inv, opt, statut, preuve, attendu, code, cle, notes) = l
        if PERIMETRE.get(script) != "MODULE" or nu.get(script):
            ecart("module", f"{script} : consigne module, mais PERIMETRE/nu contredisent")
        if attendu != "aucune interface CLI a comparer" or inv != "-" or code != "-":
            ecart("module", f"{script} : attendu/invocation/code hors gabarit")
        if "0 `def main`" not in notes:
            ecart("module", f"{script} : note sans « 0 `def main` »")
    for l in by_role["hors"]:
        (script, role, inv, opt, statut, preuve, attendu, code, cle, notes) = l
        if PERIMETRE.get(script) != "HORS_PERIMETRE":
            ecart("hors", f"{script} : consigne hors perimetre, mais PERIMETRE dit autre chose")
        if attendu != "travail hors du perimetre porte par le binaire" or inv != "-" or code != "-":
            ecart("hors", f"{script} : attendu/invocation/code hors gabarit")
        if "script de rapport" not in notes:
            ecart("hors", f"{script} : note sans « script de rapport »")

    # --- 7. (--rejouer) rejouer chaque cas et recalculer TOUTE la ligne -------
    if rejouer:
        replay_cas_lignes(ecart, binp, cas_lignes, derives, gisement, entrees_gt,
                          regen_racine)
        rev_colaterales(ecart, lignes, derives)

    print(f"parite_rust_nu.tsv : {len(lignes)} lignes — "
          f"{len(cas_lignes)} cas GT portes, {len(by_role['opt'])} options nushell, "
          f"{len(by_role['rustopt'])} options Rust supplementaires, "
          f"{len(by_role['ns'])} capacites, "
          f"{len(by_role['module']) + len(by_role['hors'])} fichiers classes")
    if divergences:
        print("\n".join(divergences[:200]))
        if len(divergences) > 200:
            print(f"… et {len(divergences) - 200} autres divergences")
        print(f"ECHEC : {len(divergences)} divergence(s) sur le contrat.")
        return 1
    print("OK : le contrat relu est coherent avec les faits, rien ne contredit la verite terrain.")
    return 0


def replay_cas_lignes(ecart, binp, cas_lignes, derives, gisement, entrees_gt,
                      regen_racine):
    cache_ok = {}
    for ligne in cas_lignes:
        (script, role, inv, opt, statue, preuve, attendu, code, cle, notes) = ligne
        d = derives.get(cle)
        if d is None:
            continue
        c, ns, nature, endpoint = d["c"], d["ns"], d["nature"], d["endpoint"]
        work = Path(tempfile.mkdtemp(prefix="replay_"))
        plat = nature == "conversion"
        ent, excl, pourquoi = matiere(work, d["sha"], d["name"], gisement, entrees_gt,
                                      cache_ok, plat, regen_racine)
        inv_list = argv_rust(cle, c, ns, endpoint or "", ent, d["name"])
        rc, so, se = executer(binp, inv_list, work)
        # notes et statut recalcules
        if not endpoint:
            if ent is None:
                sp, pr, coder, note = (
                    "absente", "gt_non_rejouable+rust_sans_endpoint", "-",
                    f"aucun endpoint du binaire ne rend ce travail ; de plus l'entree "
                    f"({d['name'] or 'aucune dans la cle'}) n'est pas materialisable : {pourquoi}")
            else:
                msg = premier_message(so, se)
                sp, pr, coder, note = (
                    "absente", "rust_mesure_rejet_sous_commande", str(rc),
                    f"le jeton {inv_list[0]!r} n'est pas un endpoint du binaire : il est "
                    f"traite comme un chemin de fichier ; premier message mesure : {msg}")
        elif nature == "interface":
            if ent is None and d["name"]:
                ajout = f" ; l'entree {d['name']} est creee par le cas GT lui-meme, non transportee"
            elif ent is None:
                ajout = " ; aucune entree n'est en jeu, c'est un dialogue avec `nu`"
            else:
                ajout = ""
            sp, pr, coder, note = (
                "hors_interface", "rust_aide", str(rc),
                "contrat = octet rendu par le processeur de commandes nushell "
                "(aide/erreur de `nu`) : aucun binaire ne peut reproduire cet octet, "
                f"la divergence est declaree hors d'atteinte et non masquee{ajout}")
        elif ent is None:
            sp, pr, coder, note = (
                "non_rejouable", "gt_convert+entree_hors_gisement", "-",
                f"endpoint possible mais entree {d['name']} non materialisable : {pourquoi}")
        elif nature == "conversion":
            prod = produits(work, excl)
            ok, ecart_txt = fidele_conversion(c, prod)
            sp, pr, coder, note = (
                "equivalente" if ok else "manquante",
                "gt_convert+rust_fidele" if ok else "gt_convert+rust_ecart",
                str(rc),
                ecart_txt or f"produit attendu obtenu : {sorted(prod)}")
        else:
            rendu = bool(so.strip())
            msg = premier_message(so, se)
            if rendu:
                sp, pr, coder, note = (
                    "manquante", "rust_mesure_ecart", str(rc),
                    f"le binaire rend quelque chose, mais pas le multiset consigne "
                    f"({len(so)} octets mesures contre {c.get('rows')} lignes attendues)")
            else:
                sp, pr, coder, note = (
                    "absente", "rust_mesure_rejet_sous_commande", str(rc),
                    f"rien de rendu pour ce contrat de donnees ; message mesure : {msg}")
        attends = (script, "cas", inv, "-", sp, pr, d["attendu"], coder, cle,
                   norm(note))
        consignes = tuple(ligne)
        for i, nom in enumerate(COLONNES):
            # `cle` est l'identite de la ligne (verifiee ailleurs) et `notes`
            # a sa comparaison dediee, plus lisible : une seule divergence
            # par colonne reellement fausse
            if nom in ("cle", "notes"):
                continue
            if consignes[i] != attends[i]:
                ecart("rejouer", f"{cle} : colonne {nom} consignee "
                      f"{consignes[i]!r} != replay {attends[i]!r}")
        if notes != norm(note):
            ecart("rejouer", f"{cle} : note consignee\n    {notes!r}\n  != replay\n    {norm(note)!r}")
        d["statut"] = sp


def rev_colaterales(ecart, lignes, derives):
    """Apres replay, les statuts des cas sont definitifs : on reconfronte les
    lignes `opt` (branche si_cas) et `endpoint` qui en derivent."""
    for l in lignes:
        if l[1] not in ("opt", "endpoint"):
            continue
        script = l[0]
        if l[1] == "endpoint":
            statuts = {d["statut"] for k, d in derives.items() if d["script"] == script}
            sp_att = ("equivalente" if statuts == {"equivalente"} else "manquante") if statuts \
                else "acceptee_sans_cas_gt"
        else:
            statuts = {d["statut"] for k, d in derives.items()
                       if d["script"] == script and l[3] in d["inv"].split()}
            if not statuts:
                continue
            if statuts == {"equivalente"}:
                sp_att = "equivalente"
            elif statuts == {"absente"}:
                # script sans endpoint : le replay rejette le jeton, l'option
                # declaree par `def main` n'a donc rien qui l'attende (consigne).
                sp_att = "absente"
            else:
                sp_att = "manquante"
        if l[4] != sp_att:
            ecart("rejouer", f"{l[8]} : statut consigne {l[4]!r} != "
                  f"derive des replays {sp_att!r} ({sorted(statuts)})")


def main():
    args = [a for a in sys.argv[1:] if a]
    rejouer = "--rejouer" in args
    tsv_path = None
    if "--tsv" in args:
        tsv_path = args[args.index("--tsv") + 1] if len(args) > args.index("--tsv") + 1 else None
        if tsv_path is None:
            raise SystemExit("--tsv exige un chemin")
    binaire_args = [a for a in args if not a.startswith("--") and a != tsv_path]
    binp = Path(binaire_args[0] if binaire_args else DEFAULT_BIN)
    if not binp.exists():
        raise SystemExit(f"binaire absent : {binp}")
    sys.exit(verifier(binp, rejouer, tsv_path))


if __name__ == "__main__":
    main()
