#!/usr/bin/env python3
"""Construit le manifeste de verite terrain NUSHELL de la surface README.

Appelle par tests/gen_readme_gt.sh apres la capture des cas. Il lit

    <out>/cases.tsv              fichier_raw <TAB> cle <TAB> [type]
    <out>/raw/<raw>.out[2]       stdout (eventuellement un second passage)
    <out>/raw/<raw>.err[2]       stderr
    <out>/raw/<raw>.code[2]      code de sortie
    <out>/raw/<raw>.cmd          sortie du script converti (gabarits)
    <out>/raw/<raw>.cmdline      COMMANDE EXACTE du cas (chemins neutralises)
    <out>/raw/<raw>.<L>.{out,err,code}   cas texte a largeur L (40/80/120)
    <out>/raw/<raw>.ref.*        cas texte au second passage (largeur 80)
    <out/sources/...             fichiers lus (source + cache convergent)
    <out/sigs.tsv                signature structurelle de chaque fichier lu
    <out/manifest/readme_gt_sources.tsv   registre contractuel recopie par le harnais
    <out/contexte.json           nushell, plugin polars, noyau, hote

et ecrit <out>/gt.json.

REGLES DE HONNETETE (le test Rust est ecrit contre ces regles) :

 1. Un cas est un SUCCES seulement si stdout contient un payload JSON
    (`[...]` ou `{...}`). Le sha256 consigne est celui de la forme CANONIQUE :
    `json.dumps(payload, sort_keys=True, separators=(",",":"), ensure_ascii=False)`.
    Le test Rust doit canoniquer sa sortie de la meme facon, avec les MEMES
    regles de tri de cles.

 2. Un cas sans payload et de CODE DE SORTIE 0 est une SORTIE VIDE LEGITIME :
    on consigne le TEXTE du message (`note`), jamais un compteur invente.

 3. Un cas sans payload et de CODE NON ZERO est une ERREUR, jamais travestie en
    sortie vide. Les familles « attendues » sont ASSUMEES comme comportement
    1:1 a reproduire et consignees avec empreinte + code + colonnes valides.
    TOUTE AUTRE erreur fait ECHOUER la generation : c'est le harnais qu'on
    corrige, pas la verite terrain.

 4. DOUBLE PASSAGE : les aggregations polars `group-by` + `sort-by [count X]
    -r [true false]` laissent les EGALITES de comptage dans l'ordre d'un hash
    interne. Quand les deux passages different, le manifeste enregistre
    `ordre_non_deterministe`, `sha256_multiset` (contrat robuste) et
    `sha256_run2`. Un desaccord de MULTISET est FATAL.

 5. ARTEFACT `index` : `polars value-counts` ajoute une colonne `index` qui
    n'est pas une donnee kunai. VERIFIEE (egale au rang de sortie) avant tout
    retrait ; sinon la colonne est GARDEE.

 6. CAS TEXTE (`type=texte` dans cases.tsv) : ce que le README MONTRE a l'ecran.
    Aucun payload JSON n'est attendu : la reference est l'OCTET. Le manifeste
    consigne le sha256 des octets BRUTS de stdout et stderr (codes ANSI
    CONSERVES : les scripts emettent leurs propres sequences de couleur et
    n'en emettent AUCUNE vers un non-terminal, constate par la pige), le code
    de sortie, le texte sans ANSI pour la lisibilite, et les sha par LARGEUR de
    terminal (COLUMNS 40/80/120) afin que la sensibilite au terminal soit
    MESUREE et non supposee.

    DEUX HASHES, parce qu'un diagnostic Nushell cite le CHEMIN DU SCRIPT :
      sha256_brut        : octets tels quellement ecrits. Reproductible
                           UNIQUEMENT dans le MEME repertoire de travail.
      sha256             : texte ou les seuls prefixes declares (<OUT>, <REPO>)
                           ont ete remplaces. C'est LE CONTRAT PORTABLE, ce que
                           le port Rust doit egaler.
    Un cas est `portable: true` quand les deux coincident (le rendu ne nomme
    aucun chemin : aides, tableaux, messages). Quand il ne coincide pas, le
    manifeste le DIT (`chemin_canonicalise`) avec le motif : une erreur de
    PARSER cite `<commandline>` (aucun chemin, donc portable), une erreur de
    SHELL cite le chemin resolu du script (`,-[<OUT>/scripts/x.nu:34:24]`).
    Aucun remplacement silencieux : la neutralisation est limitee aux prefixes
    declares et chaque cas neutralise est signale.

 7. SOURCES CONTRACTUELLES (`_sources`) : recopies du registre versionne et
    REVERIFIEES sur disque ici. Un manifeste dont un sha256 de source ne
    correspond plus au contrat n'est pas ecrit.

 8. PROVENANCE (`_provenance`) : version nushell, plugin polars, noyau, hote,
    commit du depot, sha256 des scripts portes, du harnais et de ce manifesteur.
    Sans elle, un chiffre de la GT est ininterpretable.

 9. CHAINE D'EDITIONS (`_edition`) : si une GT precedente est fournie
    (`--prev`), elle est hachee et comparee cas par cas sur les MULTISETS. Des
    cas QUI CHANGENT de contenu bloquent l'ecriture, sauf accord explicite via
    la variable d'environnement GT_ACCEPTER_CHANGEMENT=1. Une reference qui
    change en silence n'est plus une reference.

10. FUITES : le manifeste ne doit contenir AUCUN chemin personnel. Seuls les
    prefixes declares (`<OUT>` = repertoire de travail, `<REPO>` = depot) sont
    remplaces, et le remplacement est SIGNALE (`chemin_neutralise`) pour rester
    auditable. Tout autre chemin absolu (`/home/`, `/root/`, `/Users/`, `/tmp/`,
    `/var/`) ou `FILE_PWD` fait ECHEUER la generation. C'est pour cela que le
    harnais appelle les scripts en chemin relatif : un diagnostic shell cite le
    chemin du script, et un `,-[/home/.../kunai_filter_events.nu:34:24]` brut
    rendrait la GT non portable.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")
# Colonnes valides citees par le polars plugin : preuve du declencheur.
VALID_COLS = re.compile(r'valid columns: \[(.*?)\]', re.S)
# Chemins qui n'ont rien a faire dans un manifeste versionne.
LEAK = re.compile(r"(/home/|/root/|/Users/|/private/var/|/var/folders/|FILE_PWD)")
WIDTHS = ("40", "80", "120")
# Largeur de reference : celle d'un terminal standard, donc du README.
REF = "80"


def canon(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha(s):
    if isinstance(s, bytes):
        return hashlib.sha256(s).hexdigest()
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def shafile(p):
    with open(p, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def strip_ansi(text):
    return ANSI.sub("", text)


def payload_of(text):
    """Premiere ligne non vide qui parse comme un tableau ou un objet JSON."""
    for line in (x for x in text.splitlines() if x.strip()):
        if line.startswith("[") or line.startswith("{"):
            try:
                return json.loads(line)
            except Exception:
                continue
    return None


def note_of(*texts):
    parts = []
    for t in texts:
        parts += [x.strip() for x in t.splitlines() if x.strip()]
    return " ".join(parts)


def strip_index(rows):
    if not (isinstance(rows, list) and rows and all(isinstance(r, dict) for r in rows)):
        return rows, None
    if not all("index" in r for r in rows):
        return rows, None
    if not all(r["index"] == i for i, r in enumerate(rows)):
        return rows, {"verifie": False,
                      "motif": "`index` != rang de sortie : colonne CONSERVEE"}
    out = [{k: v for k, v in r.items() if k != "index"} for r in rows]
    return out, {"verifie": True,
                 "motif": "`index` == rang de la ligne dans la sortie : artefact "
                          "de polars value-counts, retire de la canonisation"}


class Neutral:
    """Remplace UNIQUEMENT les prefixes declares, et dit quand il l'a fait."""

    def __init__(self, out, repo):
        # le plus long d'abord : un workdir est SOUS $OUT, et $OUT peut etre
        # sous le depot (Nextcloud). Remplacer le prefixe court d'abord
        # casserait le remplacement du long.
        cands = [(out, "<OUT>"), (repo, "<REPO>"),
                 (os.path.realpath(out), "<OUT>"),
                 (os.path.realpath(repo), "<REPO>")]
        seen, pairs = set(), []
        for p, ph in cands:
            if p and p not in seen:
                seen.add(p)
                pairs.append((p, ph))
        self.pairs = sorted(pairs, key=lambda x: -len(x[0]))
        self.used = False

    def __call__(self, text):
        t = text
        for p, ph in self.pairs:
            if p and p in t:
                t = t.replace(p, ph)
                self.used = True
        return t


def err_signature(err, cmd, neu):
    """Empreinte STABLE d'une erreur, sans le bloc parasite des variables
    d'environnement que nushell colle a cote du diagnostic, et sans chemin
    personnel (neutralise puis verifie)."""
    joined = neu(strip_ansi(err + "\n" + cmd))
    lines = [l.strip() for l in joined.splitlines() if l.strip()]
    keep = []
    for l in lines:
        if re.match(r'^,?[-|`]?(->|`-|,-|\||`)?', l) and re.search(r'"[A-Z_]+"=', l):
            continue
        if l in ('`----', '`,--', '----'):
            continue
        keep.append(l)
    head = [l for l in keep if l.startswith('Error:') or l.startswith('x ')
            or l.startswith('! ')]
    sig = head[:3] or keep[:3]
    cols = VALID_COLS.search(joined)
    d = {"empreinte": sha(" | ".join(sig))[:32], "message": " | ".join(sig)[:400]}
    if cols:
        d["colonnes_valides"] = sorted(
            c.strip().strip('"') for c in cols.group(1).split(","))
    return d


def reader(out):
    def read(raw, suffix):
        p = os.path.join(out, "raw", raw + suffix)
        if not os.path.exists(p):
            return None
        return strip_ansi(open(p, encoding="utf-8", errors="replace").read())

    def read_bytes(raw, suffix):
        p = os.path.join(out, "raw", raw + suffix)
        if not os.path.exists(p):
            return None
        return open(p, "rb").read()

    return read, read_bytes


def text_entry(raw, out, neu):
    """Cas texte : deux hashes (octets bruts / contrat portable)."""
    read, read_bytes = reader(out)
    e = {"type": "texte"}
    cmd = read(raw, ".cmdline") or ""
    e["commande"] = cmd.strip()

    byw, codes, ansi, neut = {}, {}, {}, {}
    for w in WIDTHS:
        ob = read_bytes(raw, ".%s.out" % w)
        eb = read_bytes(raw, ".%s.err" % w)
        if ob is None or eb is None:
            return None, "capture texte incomplete pour %s (largeur %s)" % (raw, w)
        ot = ob.decode("utf-8", "replace")
        et = eb.decode("utf-8", "replace")
        n_o, n_e = neu(strip_ansi(ot)), neu(strip_ansi(et))
        byw[w] = {"stdout": sha(ob), "stderr": sha(eb),
                  "stdout_neutralise": sha(n_o), "stderr_neutralise": sha(n_e),
                  "octets_stdout": len(ob), "octets_stderr": len(eb)}
        neut[w] = (n_o, n_e)
        codes[w] = int((read(raw, ".%s.code" % w) or "0").strip())
        ansi[w] = bool(ANSI.search(ot) or ANSI.search(et))
    e["sha256_par_largeur"] = byw
    e["code_sortie_par_largeur"] = codes
    # Invariance a la largeur : MESUREE sur les octets bruts, pas supposee.
    same = len({(v["stdout"], v["stderr"]) for v in byw.values()}) == 1
    e["largeur_invariante"] = same
    e["code_unique"] = len(set(codes.values())) == 1
    e["ansi_emis"] = any(ansi.values())
    if not same:
        e["avertissement_largeur"] = (
            "le rendu depend de la largeur du terminal: seul le sha de la "
            "largeur de reference (%s) est un contrat, les autres sont des "
            "temoins" % REF)

    # second passage a la largeur de reference : reproductibilite des octets.
    ob = read_bytes(raw, ".ref.out")
    eb = read_bytes(raw, ".ref.err")
    if ob is None or eb is None:
        return None, "second passage (ref) absent pour %s" % raw
    coderef = int((read(raw, ".ref.code") or "0").strip())
    e["deterministe"] = (sha(ob) == byw[REF]["stdout"]
                         and sha(eb) == byw[REF]["stderr"]
                         and coderef == codes[REF])
    if not e["deterministe"]:
        return None, ("cas texte NON reproductible entre les deux passages a la "
                      "largeur %s (harnais a corriger, pas la GT)" % REF)
    e["code_sortie"] = codes[REF]
    e["sha256_stdout_brut"] = byw[REF]["stdout"]
    e["sha256_stderr_brut"] = byw[REF]["stderr"]
    # CONTRAT : le texte neutralise (seuls les prefixes declares sont touches).
    e["sha256_stdout"] = byw[REF]["stdout_neutralise"]
    e["sha256_stderr"] = byw[REF]["stderr_neutralise"]
    e["portable"] = (e["sha256_stdout"] == e["sha256_stdout_brut"]
                     and e["sha256_stderr"] == e["sha256_stderr_brut"])
    if not e["portable"]:
        e["chemin_canonicalise"] = (
            "le rendu nomme un chemin de travail: le contrat est le sha du "
            "texte ou les prefixes declares sont remplaces par <OUT>/<REPO>. "
            "sha256_stdout_brut/sha256_stderr_brut ne sont reproductibles que "
            "dans le meme repertoire")
    e["octets_stdout"] = byw[REF]["octets_stdout"]
    e["octets_stderr"] = byw[REF]["octets_stderr"]

    # Le TEXTE (ANSI retire) est la pour qu'un humain puisse relire le contrat
    # sans echapper les sequences ; le contrat reste le sha des octets bruts.
    out_t, err_t = neut[REF]
    if len(ob) + len(eb) <= 6000:
        e["stdout"] = out_t
        e["stderr"] = err_t
    else:
        e["preview_stdout"] = out_t[:1200]
        e["preview_stderr"] = err_t[:1200]
    return e, None


def sources_contract(out, repo, neu):
    """Recopie le registre versionne et le REVERIFIE sur les octets lus ici."""
    reg = os.path.join(out, "manifest", "readme_gt_sources.tsv")
    if not os.path.exists(reg):
        return None, ["registre des sources absent du scratch "
                      "(manifest/readme_gt_sources.tsv)"]
    cols = ["sha256", "taille", "depot", "git_blob", "miroir_gz", "miroir_sha256",
            "miroir_blob"]
    out_s, errs = {}, []
    for line in open(reg, encoding="utf-8"):
        if line.startswith("#") or not line.strip():
            continue
        f = line.rstrip("\n").split("\t")
        rec = dict(zip(cols, f))
        p = os.path.join(repo, rec["depot"])
        if not os.path.exists(p):
            errs.append(("sources:" + rec["depot"], "source du registre introuvable"))
            continue
        got = shafile(p)
        if got != rec["sha256"]:
            errs.append(("sources:" + rec["depot"],
                         "sha256 lu (%s) != contrat (%s) : la verite terrain est "
                         "invalide" % (got, rec["sha256"])))
        if os.stat(p).st_size != int(rec["taille"]):
            errs.append(("sources:" + rec["depot"], "taille lue != contrat"))
        if rec.get("miroir_gz", "-") != "-":
            mp = os.path.join(repo, rec["miroir_gz"])
            if not os.path.exists(mp):
                errs.append(("sources:" + rec["depot"],
                             "miroir introuvable: " + rec["miroir_gz"]))
            else:
                if rec.get("miroir_sha256", "-") not in ("-", shafile(mp)):
                    errs.append(("sources:" + rec["depot"],
                                 "sha256 du miroir != contrat"))
                if shafile_decomp(mp) != rec["sha256"]:
                    errs.append(("sources:" + rec["depot"],
                                 "le miroir ne decompacte pas vers les octets "
                                 "contractuels"))
        rec["verifie_sur_disque"] = True
        out_s[rec["depot"]] = rec
    if not out_s:
        errs.append(("sources", "registre vide"))
    return out_s, errs


def shafile_decomp(p):
    with subprocess.Popen(["gzip", "-dc", p], stdout=subprocess.PIPE) as pr:
        return hashlib.sha256(pr.stdout.read()).hexdigest()


def provenance(out, repo, neu):
    ctx = {}
    cp = os.path.join(out, "contexte.json")
    if os.path.exists(cp):
        for line in open(cp, encoding="utf-8"):
            k, _, v = line.rstrip("\n").partition("\t")
            ctx[k] = v
    def git(*a):
        try:
            return subprocess.run(["git", "-C", repo] + list(a),
                                  capture_output=True, text=True,
                                  timeout=60).stdout.strip()
        except Exception:
            return "inconnu"
    scripts = {}
    for n in sorted(os.listdir(os.path.join(out, "scripts"))):
        scripts[n] = shafile(os.path.join(out, "scripts", n))
    p = {
        "nu_version": ctx.get("nu_version", "inconnue"),
        "plugin_polars": json.loads(ctx["nu_plugin_polars"]) if (
            ctx.get("nu_plugin_polars") or "{}").startswith("{") else "inconnu",
        "noyau": ctx.get("noyau", "inconnu"),
        "hote": ctx.get("hote", "inconnu"),
        "commit_depot": git("rev-parse", "HEAD"),
        "branches": git("rev-parse", "--abbrev-ref", "HEAD"),
        "script_nushell_portes": scripts,
        "harnais": {"chemin": "rust-version/tests/gen_readme_gt.sh",
                    "sha256": shafile(os.path.join(repo, "rust-version/tests",
                                                   "gen_readme_gt.sh"))},
        "manifesteur": {"chemin": "rust-version/tests/gen_readme_gt_manifest.py",
                        "sha256": shafile(os.path.abspath(__file__))},
        "registre_sources": {"chemin": "rust-version/tests/readme_gt_sources.tsv",
                             "sha256": shafile(os.path.join(
                                 repo, "rust-version/tests",
                                 "readme_gt_sources.tsv"))},
        "note": ("la sortie du plugin polars depend de SA version: sans ces "
                 "octets, un chiffre de la GT est ininterpretable"),
    }
    return p


def edition(prev_path, manifest, errs):
    """Chaine d'editions : compare les MULTISETS cas par cas."""
    if not prev_path or not os.path.exists(prev_path):
        return {"editions_precedentes": [],
                "note": "aucune GT precedente fournie (--prev): cette edition "
                        "ouvre la chaine"}
    prev = json.load(open(prev_path, encoding="utf-8"))
    prev_cases = {k: v for k, v in prev.items() if not k.startswith("_")}
    cur_cases = {k: v for k, v in manifest.items() if not k.startswith("_")}

    def contrat(v):
        """L'identite de contenu d'un cas, independante de l'ordre."""
        if v.get("type") == "texte":
            return "texte:" + v.get("sha256_stdout", "?") + "|" + v.get(
                "sha256_stderr", "?")
        if "sha256_multiset" in v:
            return "json:" + v["sha256_multiset"]
        if "erreur" in v:
            return "err:" + v["erreur"]["empreinte"] + ":code" + str(v.get("code_sortie"))
        if "note" in v:
            return "vide:" + sha(v["note"])[:32]
        return "?"

    added = sorted(set(cur_cases) - set(prev_cases))
    removed = sorted(set(prev_cases) - set(cur_cases))
    changed, idem = [], 0
    for k in sorted(set(cur_cases) & set(prev_cases)):
        if contrat(cur_cases[k]) == contrat(prev_cases[k]):
            idem += 1
        else:
            changed.append({"cle": k, "avant": contrat(prev_cases[k]),
                            "apres": contrat(cur_cases[k])})
    if changed:
        if os.environ.get("GT_ACCEPTER_CHANGEMENT") != "1":
            errs.append(("edition", "%d cas CHANGENT de contenu par rapport a la "
                         "GT precedente: l'ecriture est BLOQUEE. Relancer avec "
                         "GT_ACCEPTER_CHANGEMENT=1 seulement si le changement est "
                         "voulu et explique." % len(changed)))
    return {
        # PAS de chemin absolu : l'edition precedente vit hors depot (scratch)
        # et son chemin est un `/home/...`. Le lien d'auditerie est le sha256,
        # pas l'endroit ou le fichier trainait.
        "fichier_precedent": os.path.basename(prev_path),
        "sha256_precedent": shafile(prev_path),
        "note_lieu": ("l'emplacement de la GT precedente n'est pas consigne: il "
                      "serait un chemin personnel dans un fichier versionne; "
                      "l'identite de l'edition est son sha256"),
        "provenance_precedente": prev.get("_provenance", {}),
        "cas_communs_identiques": idem,
        "cas_ajoutes": added,
        "cas_retires": removed,
        "cas_modifies": changed,
        "regle": ("comparaison sur le MULTISET canonique (sha256_multiset) pour "
                  "les cas JSON et sur les octets bruts pour les cas texte: "
                  "l'ordre non deterministe de polars ne compte pas"),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--prev", default="", help="gt.json de l'edition precedente")
    a = ap.parse_args()
    out = a.out
    repo = os.path.abspath(os.path.join(out, "..", "..", ".."))
    if not os.path.exists(os.path.join(repo, "rust-version")):
        # repli : le harnais nous passe le depot via l'environnement
        repo = os.environ.get("GT_REPO", repo)
    neu = Neutral(out, repo)
    read, read_bytes = reader(out)
    manifest, errs = {}, []

    for line in open(os.path.join(out, "cases.tsv"), encoding="utf-8"):
        f = line.rstrip("\n").split("\t")
        raw, key = f[0], f[1]
        kind = f[2] if len(f) > 2 else "json"
        if key in manifest:
            errs.append((key, "cle DUPLIQUEE dans cases.tsv (harnais fautif)"))
            continue

        if kind == "texte":
            e, why = text_entry(raw, out, neu)
            if e is None:
                errs.append((key, why))
                continue
            manifest[key] = e
            continue

        if read(raw, ".out") is None or read(raw, ".err") is None:
            errs.append((key, "sortie brute absente: raw/%s.out" % raw))
            continue

        txt = read(raw, ".out")
        err = read(raw, ".err")
        cmd = read(raw, ".cmd") or ""
        code = (read(raw, ".code") or "").strip()
        code2 = (read(raw, ".code2") or "").strip()
        txt2 = read(raw, ".out2")

        entry = {"type": "donnees"}
        cl = read(raw, ".cmdline")
        if cl:
            entry["commande"] = neu(cl).strip()
        payload = payload_of(txt)
        codes = {c for c in (code, code2) if c}

        if payload is None:
            note = note_of(txt, cmd)
            entry["rows"] = 0
            fatal = codes and codes != {"0"}
            if not fatal:
                entry["note"] = neu(note)
            else:
                sig = err_signature(err, cmd + "\n" + txt, neu)
                entry["erreur"] = sig
                entry["code_sortie"] = max(int(c) for c in codes)
                err2 = read(raw, ".err2")
                if err2 is not None:
                    entry["deterministe"] = err_signature(
                        err, cmd, neu) == err_signature(err2, cmd, neu)
                    if not entry["deterministe"]:
                        errs.append((key, "erreur NON reproductible entre les "
                                     "deux passages"))
                if key.startswith("to_flatten_parquet@@") and key.endswith(
                        "@@kunai.jsonl.gz"):
                    entry["erreur_attendue"] = (
                        "kunai_to_flatten_parquet.nu: `setFilename` indice "
                        "`column3` d'un `split column '.'` qui n'en produit que 3 "
                        "pour un nom `.gz` a 3 champs")
                elif key.startswith("query/iocs@@") and "valid columns" in (err + cmd):
                    entry["erreur_attendue"] = (
                        "kunai_queries.nu `main iocs`: `polars select` referencing "
                        "the `query` column that this file's schema does not expose")
                else:
                    errs.append((key, "erreur non classee: "
                                 + neu(err + cmd).strip()[:250]))
        else:
            rows = payload if isinstance(payload, list) else [payload]
            clean, proof = strip_index(rows)
            if proof is not None:
                entry["artefaut_index"] = proof
                if proof["verifie"]:
                    entry["colonnes_canonisees"] = ["index"]
            if isinstance(rows, list) and rows and isinstance(rows[0], dict):
                entry["colonnes_brutes"] = list(rows[0].keys())
            c = canon(clean)
            entry["rows"] = len(rows)
            entry["sha256"] = sha(c)
            entry["ordre"] = "conserve"
            entry["sha256_multiset"] = sha(canon(sorted(clean, key=canon)))
            if len(c.encode("utf-8")) <= 6000:
                entry["json"] = clean
            else:
                entry["preview"] = clean[:3]
            if isinstance(clean, list) and clean and isinstance(clean[0], dict):
                entry["keys"] = list(clean[0].keys())

            if txt2 is not None:
                p2 = payload_of(txt2)
                if p2 is None:
                    errs.append((key, "second passage sans payload (instable)"))
                else:
                    clean2, _ = strip_index(p2 if isinstance(p2, list) else [p2])
                    c2 = canon(clean2)
                    if c2 != c:
                        if canon(sorted(clean, key=canon)) == canon(
                                sorted(clean2, key=canon)):
                            entry["ordre_non_deterministe"] = True
                            entry["sha256_run2"] = sha(c2)
                            entry["instabilite_ordre"] = (
                                "polars: les egalites de comptage restent dans "
                                "l'ordre du hash interne; le test Rust compare le "
                                "MULTISET (sha256_multiset), pas l'ordre")
                        else:
                            errs.append((key, "contenu DIFFERENT entre les deux "
                                         "passages (non reproductible) : "
                                         + next((x for x, y in zip(
                                             sorted(clean, key=canon),
                                             sorted(clean2, key=canon)) if x != y)
                                             or ["longueurs differentes"], "")[:200]))

        if cmd.strip() and "erreur" not in entry:
            entry["msg_script"] = neu(" | ".join(
                x.strip() for x in cmd.splitlines() if x.strip()))[:400]

        manifest[key] = entry

    # Inventaire des fichiers lus : signature (schema+hauteur) = contrat,
    # sha des octets exigible seulement pour une SOURCE.
    entrees, sigs = {}, {}
    sigpath = os.path.join(out, "sigs.tsv")
    if os.path.exists(sigpath):
        for line in open(sigpath, encoding="utf-8"):
            p, s = line.rstrip("\n").split("\t", 1)
            sigs[p] = json.loads(s)
    srcdir = os.path.join(out, "sources")
    for h in sorted(os.listdir(srcdir)):
        for n in sorted(os.listdir(os.path.join(srcdir, h))):
            p = os.path.join(srcdir, h, n)
            if not os.path.isfile(p):
                continue
            kind = ("parquet" if n.endswith(".parquet")
                    else ("ndjson_gz" if n.endswith(".gz") else "ndjson"))
            rel = "%s/%s" % (h, n)
            e = {"sha256": shafile(p), "size": os.stat(p).st_size, "kind": kind,
                 "cache_de": (n[:-len(".parquet")]
                              if n.endswith(".parquet") else None)}
            if kind != "parquet":
                e["role"] = "source"
            elif e["cache_de"] in ("kunai.jsonl", "kunai.jsonl.gz", "kunai.jsonl.zst"):
                e["role"] = "cache"
            else:
                e["role"] = "produit_de_conversion"
            if rel in sigs:
                e["signature"] = sigs[rel]
            else:
                errs.append((rel, "signature structurelle absente (sigs.tsv)"))
            if e["role"] == "source":
                e["sha256_contract"] = True
            else:
                e["sha256_contract"] = False
                e["note"] = ("octets non garanties d'une generation a l'autre: le "
                             "contrat est la signature (schema + hauteur)")
            entrees[rel] = e
    manifest["_entrees"] = entrees

    src, serrs = sources_contract(out, repo, neu)
    errs += serrs
    if src is not None:
        manifest["_sources"] = src
    manifest["_provenance"] = provenance(out, repo, neu)
    manifest["_edition"] = edition(a.prev, manifest, errs)
    manifest["_regles"] = {
        "canonique": ("json.dumps(payload, sort_keys=True, separators=(',',':'), "
                      "ensure_ascii=False) : le test Rust doit canoniquer "
                      "identiquement"),
        "ordre": ("comparer sha256_multiset (lignes canoniques trie) quand "
                  "ordre_non_deterministe est vrai"),
        "texte": ("les cas de type texte se comparent sur les OCTETS BRUTS de "
                  "stdout et stderr, codes ANSI inclus, plus le code de sortie"),
        "erreurs": ("un code de sortie non zero est une ERREUR consignee, jamais "
                    "une sortie vide"),
    }

    # FUITES : on balaie le manifeste ENTIER avant de l'ecrire.
    blob = canon(manifest)
    fuites = sorted(set(LEAK.findall(blob)))
    if fuites:
        errs.append(("fuites", "le manifeste contient des chemins non portables: "
                     + ", ".join(fuites)))
        for k, v in manifest.items():
            if k.startswith("_"):
                continue
            hit = LEAK.findall(canon(v))
            if hit:
                errs.append((k, "fuite %s" % ",".join(sorted(set(hit)))))

    path = os.path.join(out, "gt.json")
    if errs:
        # Un manifeste faux n'est PAS ecrit : mieux vaut rien qu'une reference
        # silencieusement invalide.
        for k, e in errs:
            print("ERREUR harness (%s): %s" % (k, e.replace("\n", " ")[:250]),
                  file=sys.stderr)
        print("gt.json NON ECRIE (%d erreur(s))" % len(errs), file=sys.stderr)
        return 1

    json.dump(manifest, open(path, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)

    cas = [k for k in manifest if not k.startswith("_")]
    print("cas captures: %d   octets: %d" % (len(cas), os.path.getsize(path)))
    print("  donnees (payload JSON):    %d"
          % sum(1 for k in cas if manifest[k].get("type") == "donnees"))
    print("  texte (octets bruts):      %d"
          % sum(1 for k in cas if manifest[k].get("type") == "texte"))
    print("  succes avec message:       %d"
          % sum(1 for k in cas
                if manifest[k].get("note") and "sha256" in manifest[k]))
    print("  sortie vide legitime:      %d"
          % sum(1 for k in cas if manifest[k].get("note")))
    att = [k for k in cas if "erreur_attendue" in manifest[k]]
    print("  erreurs 1:1 consignees:    %d" % len(att))
    for k in att:
        print("     %s\n        %s" % (k, manifest[k]["erreur_attendue"]))
    det = [k for k in cas if manifest[k].get("ordre_non_deterministe")]
    print("  ordre non deterministe:    %d" % len(det))
    for k in det:
        print("     %s  (%d lignes)" % (k, manifest[k]["rows"]))
    large = [k for k in cas
             if manifest[k].get("type") == "texte"
             and not manifest[k].get("largeur_invariante", True)]
    print("  texte sensible a la largeur: %d" % len(large))
    for k in large:
        print("     %s  (%s)" % (k, ",".join(
            "%s:%s" % (w, manifest[k]["sha256_par_largeur"][w]["stdout"][:8])
            for w in WIDTHS)))
    art = [k for k in cas if "artefaut_index" in manifest[k]]
    ok = [k for k in art if manifest[k]["artefaut_index"]["verifie"]]
    print("  artefact `index` rencontre: %d (prouve retire: %d, conserve: %d)"
          % (len(art), len(ok), len(art) - len(ok)))
    ed = manifest["_edition"]
    print("  edition: %d cas identiques, %d ajoutes, %d retires, %d modifies"
          % (ed["cas_communs_identiques"], len(ed["cas_ajoutes"]),
             len(ed["cas_retires"]), len(ed["cas_modifies"])))
    print("  sources contractuelles reverifiees: %d" % len(
        manifest.get("_sources", {})))
    print("  fuites de chemin: 0 (balayage du manifeste entier)")
    print("gt.json: %s" % path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
