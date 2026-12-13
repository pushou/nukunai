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

11. CAS DE CONVERSION (`type=conversion` dans cases.tsv) : un convertisseur ne
    rend PAS des donnees, il rend des MESSAGES; sa valeur est le FICHIER qu'il
    ecrit. Le type vient du harnais, JAMAIS d'une supposition sur la stdout (c'est
    ce qui faisait classer un `filter_events -e 1,2,61` REUSSI en « erreur »).
    Le harnais a DECLARE un contrat AVANT d'executer et MESURE les produits apres
    coup; le manifesteur verifie les deux et qu'ils s'accordent :
      - stdout/stderr du cas VIDES aux deux passages (les messages du script
        porte sont annexes: `.msg*.out` / `.msg*.err`);
      - contrat connu (`RIEN`/`PANIQUE` avec MOTIF obligatoire, ou noms attendus
        calcules d'apres la regle de nommage du script porte);
      - produits == attendus, nom ANNONCE par le script == nom MESURE, et accord
        entre le verdict calcule dans la mesure et celui calcule ici;
      - code du script porte == code du cas (un garde-fou du harnais ne masque
        pas une panique) et source toujours en place apres conversion;
      - produits, messages et reste du repertoire de travail identiques entre les
        deux passages.
    CONTRAT portable: nom + schema + hauteur + code de sortie + texte des
    messages. Les OCTETS du parquet sont un TEMOIN (prouves identiques aux deux
    passages) : une autre version du plugin polars peut les deplacer sans que le
    comportement change.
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
# Une FUITE est un chemin en relation d'prefixes avec L'ENDROIT OU LA CAPTURE
# S'EST DEROULEEE (depot, sortie, travail, sources, scripts, HOME) : le texte
# nomme le lieu de l'execution. Definition RELATIONNELLE, pas litterale, pour
# une raison precise : le README DOCUMENTE des chemins. L'aide de `file-creates`
# dit litteralement "`path` = created path (e.g. /root/bin)". Interdire la
# chaine `/root/` produirait un faux positif et ferait jeter un bon cas. Un
# /home/<qui>/... ou un chemin du depot, eux, nomment la machine : a signaler.
CHEMIN_ABS = re.compile(r"/[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*/?")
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
        # RACINES de la capture : tout ce qui nomme le lieu de l'execution.
        # Sert au controle de fuite, qui est RELATIONNEL (voir controle_fuites).
        # Le HOME est inclus : c'est lui qui rend `/home/<qui>/...` detectable
        # meme quand ni le depot ni $OUT n'apparaissent tels quels.
        home = os.path.expanduser("~")
        self.racines = sorted(({p for p, _ in self.pairs}
                               | {home, os.path.realpath(home)}) - {""},
                              key=len)

    def __call__(self, text):
        t = text
        for p, ph in self.pairs:
            if p and p in t:
                t = t.replace(p, ph)
                self.used = True
        return t


def controle_fuites(texte, racines):
    """Retourne le premier chemin qui nomme le lieu de la capture, None sinon.

    Un chemin est une FUITE s'il est en relation d'prefixes (dans les DEUX
    sens) avec une RACINE de la capture : un diagnostic peut citer le chemin
    complet, ou un ancetre tronque par la largeur du tableau. `racines` vient
    de Neutral.racines (depot, sortie, travail, sources, scripts, HOME).
    Un chemin documente par le README (`/root/bin`, `/tmp/sample.bin`) n'est
    en relation avec AUCUNE racine : il n'est pas une fuite.
    """
    for m in CHEMIN_ABS.finditer(texte):
        tok = m.group(0).rstrip("/")
        if len(tok) < 2:
            continue
        for r in racines:
            # `tok` descendant d'une racine, ou ancetre d'une racine
            # (chemin tronque). Le cas `r == tok` est couvert par les deux.
            if tok == r or tok.startswith(r + "/") or r.startswith(tok):
                return tok
    return None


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


REGLES_CHEMIN = "rust-version/tests/regles_conversion.tsv"


def lire_regles(repo):
    """Les REGLES DE CONVERSION, lues dans le fichier versionne.

    Une regle est une AFFIRMATION sur le code porte (« une entree deja parquet
    est refusee », « un .gz fait paniquer setFilename »). Le harnais, ce
    manifesteur et l'auditeur lisent le MEME fichier : personne n'en garde une
    copie, donc personne ne peut en falsifier une seule ligne sans changer le
    sha256 consigne dans `_provenance`.

    Retourne ({role:ext: verdict, code_porte}, [(role, ext), ...]) ou
    (None, message_d_erreur).
    """
    chemin = os.path.join(repo, REGLES_CHEMIN)
    if not os.path.exists(chemin):
        return None, ("fichier de regles de conversion introuvable: %s" % REGLES_CHEMIN)
    regles, ordre = {}, []
    for ln, ligne in enumerate(open(chemin, encoding="utf-8"), 1):
        if ligne.startswith("#") or not ligne.strip():
            continue
        f = ligne.rstrip("\n").split("\t")
        if f[0] == "role":
            continue
        if len(f) < 3:
            return None, ("%s:%d: ligne de regle incomplete (%d colonnes)"
                          % (REGLES_CHEMIN, ln, len(f)))
        role, ext, verdict = f[0], f[1], f[2]
        code_porte = f[3] if len(f) > 3 else ""
        if verdict not in ("produit", "RIEN", "PANIQUE"):
            return None, ("%s:%d: verdict inconnu %r (attendu produit|RIEN|PANIQUE)"
                          % (REGLES_CHEMIN, ln, verdict))
        if verdict in ("RIEN", "PANIQUE") and not code_porte.strip():
            return None, ("%s:%d: verdict %s sans code_porte : un « rien » sans "
                          "justification n'est pas une reference"
                          % (REGLES_CHEMIN, ln, verdict))
        cle = role + ":" + ext
        if cle in regles:
            return None, ("%s:%d: regle %s declaree deux fois" % (REGLES_CHEMIN, ln, cle))
        regles[cle] = {"verdict": verdict, "code_porte": code_porte}
        ordre.append((role, ext))
    if not regles:
        return None, ("aucune regle de conversion dans %s" % REGLES_CHEMIN)
    return regles, ordre


def cle_regle(key):
    """Cle de regle (<role>:<ext>) d'un cas de conversion, DEDUITE de sa cle.

    Une cle de cas est `<script>@@<sha source>@@<basename>@@<options>` : le
    manifesteur peut donc recontrole la couverture SANS faire confiance au
    journal que le harnais s'est ecrit a lui-meme. Les roles `query`/`aide`/
    `erreur` ne sont pas des conversions et n'ont pas de cle.
    """
    ROLE_SCRIPT = {"to_parquet": "toparquet", "to_flatten_parquet": "flatten",
                   "filter_events": "filter"}
    f = key.split("@@")
    if len(f) < 3 or f[0] not in ROLE_SCRIPT:
        return None
    role, basename, opts = ROLE_SCRIPT[f[0]], f[2], (f[3] if len(f) > 3 else "")
    ext = basename.rsplit(".", 1)[-1] if "." in basename else basename
    # `--output <FILE>` court-circuite la regle de nommage du script : ce cas
    # ne prouve PAS la regle par defaut, il prouve la regle `output`.
    if role == "toparquet" and "--output" in opts:
        return role + ":output"
    return role + ":" + ext


def conversion_entry(raw, key, out, neu):
    """Cas de CONVERSION : le convertisseur rend des MESSAGES, sa valeur est le
    FICHIER qu'il ecrit.

    Le harnais a declare UN CONTRAT avant d'executer (`contrat_attendu`) et a
    mesure les produits apres coup (`mesure_conversion`). Le manifesteur ne
    devine donc rien : il VERIFIE trois choses independantes.

      1. La stdout/stderr DU CAS est VIDE, aux deux passages. Un convertisseur
         ne rend rien sur la sortie : si quelque chose y apparait, c'est le
         harnais qui fuit. Les messages du script porte vivent dans les annexes
         `.msg*.out` / `.msg*.err`.
      2. La MESURE est complete et coherente : contrat connu, motif explicite
         pour `RIEN`/`PANIQUE`, produits == attendus, et le verdict calcule ici
         doit EGALER le verdict calcule la-bas (`nom_attendu_verifie`). Deux
         calculateurs d'un meme fait qui divergent = mesure fausse.
      3. La mesure est REPRODUCTIBLE : produits, octets, schema, hauteur,
         messages et reste du repertoire de travail identiques entre passages.

    Ce qui est CONTRAT pour le port Rust : le NOM du produit, son SCHEMA, sa
    HAUTEUR, le CODE DE SORTIE, et le TEXTE des messages (l'annonce
    `parquet saved: ...` comme le bloc de panique). Les OCTETS du parquet sont
    un TEMOIN, pas un contrat : une autre version du plugin polars peut les
    faire bouger, la signature, elle, ne bouge pas.
    """
    read, read_bytes = reader(out)
    e = {"type": "conversion"}
    cl = read(raw, ".cmdline")
    if cl:
        e["commande"] = neu(cl).strip()

    # (1) sortie du cas vide, aux deux passages.
    for sfx in ("", "2"):
        ob, eb = read_bytes(raw, ".out" + sfx), read_bytes(raw, ".err" + sfx)
        if ob is None or eb is None:
            return None, ("sortie brute absente: raw/%s.out%s (le harnais n'a "
                          "pas capture le passage)" % (raw, sfx))
        if ob or eb:
            return None, ("stdout/stderr d'un cas de conversion NON vides "
                          "(%d+%d octets) : un message du harnais ou du script "
                          "porte contamine le cas, ses messages doivent etre "
                          "annexes" % (len(ob), len(eb)))

    # (2) les DEUX mesures doivent exister : un passage sans mesure est une
    # preuve perdue, donc un cas faux.
    mes = {}
    for k in ("1", "2"):
        raw_m = read(raw, ".msg" + k)
        if raw_m is None:
            return None, ("mesure de conversion absente: raw/%s.msg%s "
                          "(contrat declare mais jamais mesure)" % (raw, k))
        try:
            mes[k] = json.loads(raw_m)
        except Exception as ex:
            return None, "mesure %s non parseable: %s" % (k, ex)
    m1, m2 = mes["1"], mes["2"]

    contrat = m1.get("contrat")
    if contrat in (None, "", "CONTRAT INCONNU"):
        return None, ("contrat de conversion inconnu (%r) : le harnais doit "
                      "declarer avant d'executer, pas decrire apres" % contrat)
    attendus = m1.get("attendus") or []
    # Contrat et attendus sont DEUX ecritures du meme fait : ils doivent
    # coïncider, sinon l'une des deux ment.
    if contrat in ("RIEN", "PANIQUE"):
        if attendus:
            return None, "contrat %s avec des attendus non vides" % contrat
        if not m1.get("raison"):
            return None, ("contrat %s sans motif : un « rien » non justifie "
                          "n'est pas une reference" % contrat)
    else:
        if sorted(contrat.split()) != sorted(attendus):
            return None, ("contrat (%s) != attendus mesures (%s)"
                          % (contrat, " ".join(attendus)))
    if m2.get("contrat") != contrat or (m2.get("attendus") or []) != attendus:
        return None, "contrat different entre les deux passages"

    e["contrat"] = contrat
    if m1.get("raison"):
        e["motif_contrat"] = m1["raison"]

    codes = {(read(raw, ".code") or "").strip(),
             (read(raw, ".code2") or "").strip()}
    codes.discard("")
    if len(codes) != 1:
        return None, "code de sortie different entre les deux passages (%s)" % codes
    code = int(codes.pop())
    e["code_sortie"] = code
    for k, mm in (("1", m1), ("2", m2)):
        if mm.get("code_porte") != code:
            return None, ("code du script porte (%s) != code du cas (%s) au "
                          "passage %s : un garde-fou du harnais a masque le "
                          "script" % (mm.get("code_porte"), code, k))
    e["code_script_porte"] = code

    # (3) produits : ce qui a ete ecrit, et ce que le script ANNONCE.
    def profils(mm):
        return [(p.get("nom"), p.get("sha256_octets"), p.get("taille"),
                 p.get("schema"), p.get("height")) for p in mm.get("produits") or []]

    got = {p.get("nom") for p in m1.get("produits") or []}
    if contrat in ("RIEN", "PANIQUE"):
        if got:
            return None, ("contrat %s mais des produits existent (%s) : soit la "
                          "regle lue est fausse, soit le script ecrit ailleurs"
                          % (contrat, ", ".join(sorted(got))))
    else:
        if got != set(attendus):
            return None, ("produits (%s) != attendus (%s)"
                          % (", ".join(sorted(got)), ", ".join(sorted(attendus))))
    # Le verdict calcule ICI doit egaler celui calcule dans la mesure.
    for p in m1.get("produits") or []:
        attendu = p.get("nom") in set(attendus)
        if p.get("nom_attendu_verifie") is not attendu:
            return None, ("desaccord sur le verdict d'attendu pour %r : mesure=%s "
                          "manifesteur=%s"
                          % (p.get("nom"), p.get("nom_attendu_verifie"), attendu))
    if profils(m1) != profils(m2):
        return None, ("produits DIFFERENTS entre les deux passages : la "
                      "conversion n'est pas reproductible sur ces octets")
    if (m1.get("autres_fichiers") or []) != (m2.get("autres_fichiers") or []):
        return None, ("reste du repertoire de travail different entre les deux "
                      "passages (fichier temporaire non nettoye ?)")

    produits = []
    for p in m1.get("produits") or []:
        q = {"nom": p.get("nom"), "sha256_octets": p.get("sha256_octets"),
             "taille": p.get("taille"), "schema": p.get("schema"),
             "hauteur": p.get("height")}
        if p.get("nom_annonce"):
            q["nom_annonce"] = p["nom_annonce"]
            # Le nom que le script ANNONCE doit etre le nom MESURE : un script
            # qui dit ecrire X et ecrit Y est un bug 1:1 a consigner.
            if p["nom_annonce"] != p.get("nom"):
                return None, ("le script annonce %r mais a ecrit %r"
                              % (p["nom_annonce"], p.get("nom")))
            q["nom_attendu_verifie"] = True
        else:
            q["nom_attendu_verifie"] = p.get("nom") in set(attendus)
            if p.get("nom"):
                q["note"] = ("aucune annonce de nom dans les messages du script : "
                             "le nom attendu vient de la regle lue dans son code")
        q["octets_contrat"] = False
        q["signature_contrat"] = True
        produits.append(q)
    if produits:
        e["produits"] = produits
        e["note_octets"] = ("les octets du parquet sont un TEMOIN (identiques aux "
                            "deux passages, donc reproductibles dans cette "
                            "generation) ; le CONTRAT portable est nom + schema + "
                            "hauteur, invariants d'une version de polars a l'autre")
    if m1.get("autres_fichiers"):
        # Le reste du workdir est une PREUVE : la source n'a pas ete detruite,
        # le `.unzip.tmp` d'un `--eager` a ete supprime, aucun sidecar inopine.
        e["autres_fichiers"] = m1["autres_fichiers"]
    if m1.get("commande_portee"):
        e["commande_portee"] = neu(m1["commande_portee"]).strip()
    if m1.get("source_sur_place"):
        # Le nom de la source DEPOSEE dans le repertoire de travail : la cle du
        # cas porte deja le hash de cette source, ce champ nomme le FICHIER lu.
        # C'est aussi la preuve que la source est restee en place (voir
        # `autres_fichiers`) : un convertisseur qui detruit son entree nest pas
        # un comportement 1:1 acceptable en silence.
        e["source_sur_place"] = m1["source_sur_place"]
        # PREUVE mesuree, pas supposee : `autres_fichiers` exclut les parquet, il
        # ne prouvait donc rien pour une entree deja `.parquet`. Si un
        # convertisseur mange son entree, le harnais le DIT et le manifesteur
        # refuse de passer le cas pour un succes ordinaire.
        if m1.get("source_verifiee_presente") is not True:
            return None, ("la source n'est plus en place apres la conversion: "
                          "le convertisseur detruit son entree (comportement "
                          "1:1 a consigner explicitement, pas a taire)")
        e["source_verifiee_presente"] = True

    # MESSAGES du script porte : deux hashes comme pour les cas texte (le bloc
    # d'une panique nushell cite le CHEMIN du script, donc brut != neutralise).
    msg = {}
    for k in ("1", "2"):
        ob, eb = read_bytes(raw, ".msg%s.out" % k), read_bytes(raw, ".msg%s.err" % k)
        if ob is None or eb is None:
            return None, ("annexe de message absente: raw/%s.msg%s.[out|err]"
                          % (raw, k))
        msg[k] = (ob, eb)
    e["octets_messages_stdout"] = len(msg["1"][0])
    e["octets_messages_stderr"] = len(msg["1"][1])
    e["sha256_messages_stdout_brut"] = sha(msg["1"][0])
    e["sha256_messages_stderr_brut"] = sha(msg["1"][1])
    t1o = neu(strip_ansi(msg["1"][0].decode("utf-8", "replace")))
    t1e = neu(strip_ansi(msg["1"][1].decode("utf-8", "replace")))
    e["sha256_messages_stdout"] = sha(t1o)
    e["sha256_messages_stderr"] = sha(t1e)
    e["messages_portables"] = (e["sha256_messages_stdout"] ==
                               e["sha256_messages_stdout_brut"]
                               and e["sha256_messages_stderr"]
                               == e["sha256_messages_stderr_brut"])
    if not e["messages_portables"]:
        # Un diagnostic nushell cite le CHEMIN du script qu'il blame
        # (`,-[<chemin>/kunai_to_flatten_parquet.nu:12:100]`). Le contrat
        # portable est donc le sha du texte ou les seuls prefixes DECLARES ont
        # ete remplaces ; le sha brut ne vaut que dans ce repertoire. Le DIRE
        # est obligatoire : un `false` sans motif serait un contrat flou.
        e["chemin_canonicalise"] = (
            "le message du script porte nomme un chemin (diagnostic nushell): "
            "sha256_messages_* est calcule sur le texte ou les prefixes "
            "declares (<OUT>/<REPO>) sont remplaces; les sha *_brut ne sont "
            "reproductibles que dans le meme repertoire")
    e["deterministe"] = (msg["1"] == msg["2"])
    if not e["deterministe"]:
        return None, ("messages du script porte DIFFERENTS entre les deux "
                      "passages : la reference n'est pas reproductible")
    if t1o.strip():
        e["messages_stdout"] = t1o if len(t1o) <= 2000 else t1o[:1200]
    if t1e.strip():
        e["messages_stderr"] = t1e if len(t1e) <= 2000 else t1e[:1200]

    # PANIQUE : la panique du script porte est un COMPORTEMENT 1:1 consigne, pas
    # une defaillance du harnais. Signature comme une erreur (empreinte +
    # message) ET conservee en texte, avec son code reel.
    if contrat == "PANIQUE":
        sig = err_signature(msg["1"][1].decode("utf-8", "replace"), "", neu)
        sig2 = err_signature(msg["2"][1].decode("utf-8", "replace"), "", neu)
        e["erreur_attendue"] = m1["raison"]
        e["erreur"] = sig
        if sig != sig2:
            return None, "panique NON reproductible entre les deux passages"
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
        "noyau": ctx.get("noyau", "inconnu"),
        "hote": ctx.get("hote", "inconnu"),
        # `plugin list | where name == polars | to json --raw` rend un TABLEAU
        # JSON (une entite par plugin installe), pas un objet : accepter `[`.
        # Le consigner est indispensable : le rendu du plugin polars depend de
        # SA version, donc un chiffre de la GT est ininterpretable sans elle.
        "plugin_polars": json.loads(ctx["nu_plugin_polars"]) if (
            (ctx.get("nu_plugin_polars") or "{}")[:1] in "{[") else "inconnu",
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
        # Les REGLES DE CONVERSION sont versionnees et signees : « une entree
        # deja parquet est refusee », « un .gz fait paniquer setFilename » sont
        # des affirmations sur le code porte. Sans leur sha256, on ne peut pas
        # savoir quelle lecture du code a produit une edition.
        "regles_conversion": {"chemin": REGLES_CHEMIN,
                              "sha256": shafile(os.path.join(
                                  repo, REGLES_CHEMIN))},
        "note": ("la sortie du plugin polars depend de SA version: sans ces "
                 "octets, un chiffre de la GT est ininterpretable"),
    }
    return p


def edition(prev_path, manifest, errs, nouvelle_chaine=False,
            expected_added=None):
    """Chaine d'editions : compare les MULTISETS cas par cas.

    Une edition SANS devanciere est une edition qu'on ne peut pas auditer: rien
    ne dit que les cas n'ont pas disparu ou change de comportement. Ce n'est
    licite qu'en tete de chaine, donc seulement si l'appelant le DECLINE
    explicitement (`--nouvelle-chaine`). Constat a l'usage: un `--prev` pointant
    sur un fichier deplace par le harnais faisait ouvrir la chaine EN SILENCE, et
    le manifeste se lisait ensuite comme une edition comparee.
    """
    if not prev_path or not os.path.exists(prev_path):
        if prev_path:
            errs.append(("edition", "--prev indique %r, fichier INTROUVABLE: la "
                         "chaine d'editions ne peut pas se faire" % prev_path))
        elif not nouvelle_chaine:
            errs.append(("edition", "aucune GT precedente (--prev) et chaine non "
                         "declinee explicitement: passer --nouvelle-chaine pour "
                         "ouvrir une chaine, sinon fournir une devanciere"))
        return {"editions_precedentes": [],
                "chaine_declinee_explicitement": bool(nouvelle_chaine),
                "note": ("aucune GT precedente fournie (--prev): cette edition "
                         "ouvre la chaine"
                         + (" (demande explicite --nouvelle-chaine)"
                            if nouvelle_chaine else ""))}
    prev = json.load(open(prev_path, encoding="utf-8"))
    prev_cases = {k: v for k, v in prev.items() if not k.startswith("_")}
    cur_cases = {k: v for k, v in manifest.items() if not k.startswith("_")}

    def contrat(v):
        """L'identite de contenu d'un cas, independante de l'ordre."""
        if v.get("type") == "texte":
            return "texte:" + v.get("sha256_stdout", "?") + "|" + v.get(
                "sha256_stderr", "?")
        if v.get("type") == "conversion":
            # L'identite d'une conversion est son CONTRAT + sa SIGNATURE (nom,
            # schema, hauteur) + ses MESSAGES + son code. Pas ses octets : ils
            # peuvent bouger d'une version de polars a l'autre sans que le
            # comportement change, et une chaine d'editions qui tremble sur les
            # octets ferait passer un changement anodin pour une regression.
            sig = sorted("%s:%s:%s" % (p["nom"],
                                       sha(canon(p["schema"]))[:16],
                                       p["hauteur"])
                         for p in v.get("produits", []))
            return ("conv:%s:%s:%s:%s:%s:c%d"
                    % (v.get("contrat"), ",".join(sig),
                       v.get("sha256_messages_stdout", "?"),
                       v.get("sha256_messages_stderr", "?"),
                       v.get("code_script_porte"), v.get("code_sortie")))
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
    # Un cas QUI DISPARAIT retrecit la portee 1:1 de la reference : c'est le
    # pire des silences, le harnais ne le signale plus et une GT amputee passe.
    # Les retraits sont donc bloquants, comme les changements de contenu, et ne
    # se levent qu'avec une declaration explicite (qui reste CONSIGNEE).
    if removed:
        if os.environ.get("GT_ACCEPTER_RETRAIT") != "1":
            errs.append(("edition", "%d cas ONT DISPARU par rapport a la GT "
                         "precedente: l'ecriture est BLOQUEE. Une reference qui "
                         "perd des cas casse la portee 1:1 du portage. Poser "
                         "GT_ACCEPTER_RETRAIT=1 seulement si le retrait est vou- "
                         "lu et explique (le nom des cas disparus est consigne)."
                         % len(removed)))
    # Un cas AJOUTE elargit la portee, lui aussi : il se DECLINE. Sans
    # declaration, un cas dont la cle a change (source renommee, option
    # reformulee) se lirait comme un ajout neutre.
    if expected_added is None:
        if added:
            errs.append(("edition", "%d cas AJOUTES sans que le nombre soit "
                         "declare: passer --attendu-ajoutes %d pour assumer "
                         "l'elargissement de portee (sinon une cle qui a change "
                         "d'aspect passerait pour un ajout)."
                         % (len(added), len(added))))
    elif len(added) != expected_added:
        errs.append(("edition", "%d cas ajoutes, %d declares: le compte reel ne "
                     "correspond pas a ce qui a ete demande"
                     % (len(added), expected_added)))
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
        # Un retrait accepte l'est toujours avec trace : `retrait_accepte` rend
        # le compte rendu lisible par l'auditeur sans rouvrir la GT precedente.
        "retrait_accepte": (os.environ.get("GT_ACCEPTER_RETRAIT") == "1"
                            and bool(removed)),
        "ajouts_declares": expected_added,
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
    ap.add_argument("--nouvelle-chaine", action="store_true",
                    help="assumer d'ouvrir une chaine d'editions (aucune "
                         "devanciere): sans ce drapeau, l'absence de --prev est "
                         "une erreur")
    # Un ajout elargit la portee 1:1 de la reference : il se DECLARE, comme
    # `--nouvelle-chaine` decline l'absence de devanciere. Sans ce drapeau, tout
    # ajout est une erreur : une cle qui change d'aspect (source renommee,
    # option reformulee) se lirait sinon comme un ajout neutre.
    ap.add_argument("--attendu-ajoutes", type=int, default=None,
                    help="nombre de cas ajoutes par rapport a la devanciere, "
                    "assume; sans ce drapeau, tout ajout est une erreur")
    ap.add_argument("--perimetre-reduit", action="store_true",
                    help="le harnais ne lit qu'un SOUS-ENSEMBLE des sources "
                    "(--smoke): des regles de conversion ne peuvent pas etre "
                    "exercees. Le drapeau le DECLINE, comme --nouvelle-chaine "
                    "decline l'absence de devanciere. Une edition complete ne "
                    "peut pas s'en prevaloir: --write refuse --smoke.")
    a = ap.parse_args()
    out = a.out
    repo = os.path.abspath(os.path.join(out, "..", "..", ".."))
    if not os.path.exists(os.path.join(repo, "rust-version")):
        # repli : le harnais nous passe le depot via l'environnement
        repo = os.environ.get("GT_REPO", repo)
    neu = Neutral(out, repo)
    read, read_bytes = reader(out)
    manifest, errs = {}, []
    # REGLES DE CONVERSION, lues dans le fichier versionne. Le manifesteur
    # refait le controle de couverture A L'ENVERS du harnais : il deduit la cle
    # <role>:<ext> de chaque cas depuis sa CLE, pas depuis le journal que le
    # harnais s'est ecrit a lui-meme. Un harnais qui ment sur ce qu'il a exerce
    # ne suffit pas a se blanchir.
    regles, regles_ordre = lire_regles(repo)
    if regles is None:
        print("ERREUR: " + regles_ordre, file=sys.stderr)
        return 2
    exercees, regles_non_exercees = {}, []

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

        # Le TYPE vient de cases.tsv, JAMAIS d'une supposition sur la stdout :
        # deviner le type est ce qui faisait classer un `filter_events -e 1,2,61`
        # REUSSI en « erreur » (sa mesure passait pour une sortie d'erreur).
        if kind == "conversion":
            e, why = conversion_entry(raw, key, out, neu)
            if e is None:
                errs.append((key, why))
                continue
            cle = cle_regle(key)
            if cle is None:
                errs.append((key, "cas de conversion sans role de convertisseur "
                                  "reconnu: la regle exercee est indeterminate"))
                continue
            if cle not in regles:
                errs.append((key, "le cas exerce une regle NULLE PART AFFIRMEE: "
                                  "%s (mesure sans lecture du code porte)" % cle))
                continue
            if regles[cle]["verdict"] != "produit" and \
                    e.get("contrat") != regles[cle]["verdict"]:
                errs.append((key, "contrat mesure (%s) != regle declaree (%s) "
                                  "pour %s" % (e.get("contrat"),
                                               regles[cle]["verdict"], cle)))
                continue
            exercees.setdefault(cle, []).append(key)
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
    manifest["_edition"] = edition(a.prev, manifest, errs,
                                   a.nouvelle_chaine, a.attendu_ajoutes)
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
        "conversion": ("un cas de type conversion a une stdout/stderr de cas "
                       "VIDE par construction : sa valeur est le FICHIER produit. "
                       "Le contrat (attendu declare AVANT execution) est verifie "
                       "contre les produits mesures, et le port Rust compare nom "
                       "+ schema + hauteur + code de sortie + texte des messages "
                       "annexes; les octets du parquet sont un temoin, pas le "
                       "contrat"),
    }

    # Une regle AFFIRMEE et jamais EXERCEE est une affirmation sur le code porte
    # qui n'a jamais ete verifiee : elle n'a rien d'une reference. Le contrat
    # RIEN de `flatten` (entree deja parquet) etait declare depuis le debut sans
    # qu'aucun cas ne le prenne, et l'edition passait.
    # Cette boucle tourne AVANT la construction de `_regles` (ci-dessous) qui en
    # publie le resultat. L'ordre est une correction : placee apres, elle
    # publiait `non_exercees: []` alors que 4 regles etaient non exercees, et
    # l'autodeclaration du manifeste etait fausse a l'ecriture.
    for cle in sorted(regles):
        if cle not in exercees:
            msg = ("regle declaree (%s) n'exercee par AUCUN cas: "
                   "affirmation sur le code porte jamais verifiee"
                   % regles[cle]["verdict"])
            if a.perimetre_reduit:
                regles_non_exercees.append(cle + "=" + regles[cle]["verdict"])
            else:
                errs.append(("regles:" + cle, msg))

    # La liste des regles AFFIRMEES et le sha256 du fichier qui les porte sont
    # dans le manifeste : un lecteur peut refaire le controle de couverture sans
    # le harnais ni ses journaux. Une edition complete doit avoir `affirmees` et
    # `exercees` de meme contenu ; `non_exercees` non vide designe une edition au
    # perimetre reduit (smoke), donc NON versionnable : consigne, pas masque.
    manifest["_regles"]["regles_conversion"] = {
        "fichier": REGLES_CHEMIN,
        "sha256": shafile(os.path.join(repo, REGLES_CHEMIN)),
        "affirmees": sorted(regles.keys()),
        "exercees": sorted(exercees.keys()),
        "non_exercees": sorted(regles_non_exercees)}

    # FUITES : on balaie le manifeste ENTIER avant de l'ecrire.
    # Un chemin n'est une fuite que s'il nomme LE LIEU DE LA CAPTURE (voir
    # controle_fuites) : le README documente des chemins (`/root/bin`,
    # `/tmp/sample.bin`) et ceux-la doivent rester dans la reference.
    fuites = []
    for k, v in manifest.items():
        if k.startswith("_"):
            continue
        hit = controle_fuites(canon(v), neu.racines)
        if hit:
            errs.append((k, "fuite (chemin du lieu de capture): %s" % hit))
            fuites.append(hit)
    hit = controle_fuites(canon({k: v for k, v in manifest.items()
                                 if k.startswith("_")}), neu.racines)
    if hit:
        errs.append(("meta", "fuite (chemin du lieu de capture): %s" % hit))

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
    conv = [k for k in cas if manifest[k].get("type") == "conversion"]
    print("  conversion (produit signe): %d" % len(conv))
    for k in conv:
        v = manifest[k]
        print("     %-64s contrat=%-26s produits=%s"
              % (k[:64], v["contrat"],
                 ",".join("%s(h=%s)" % (p["nom"], p["hauteur"])
                          for p in v.get("produits", [])) or "-"))
    print("     messages non portables (chemin cite): %d"
          % sum(1 for k in conv if not manifest[k]["messages_portables"]))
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
    if "cas_communs_identiques" in ed:
        print("  edition: %d cas identiques, %d ajoutes, %d retires, %d modifies"
              % (ed["cas_communs_identiques"], len(ed["cas_ajoutes"]),
                 len(ed["cas_retires"]), len(ed["cas_modifies"])))
        for c in ed["cas_modifies"][:20]:
            print("     MODIFIE %s\n        avant %s\n        apres %s"
                  % (c["cle"], c["avant"], c["apres"]))
    else:
        print("  edition: chaine ouverte (aucune GT precedente fournie)")
    print("  sources contractuelles reverifiees: %d" % len(
        manifest.get("_sources", {})))
    # Le chiffre est REEL : le balayage a eu lieu, et s'il avait trouve, rien
    # n'aurait ete ecrit (retour 1 plus haut). Annoncer 0 sans le mesurer serait
    # une fausse garantie.
    print("  fuites de chemin: %d (balayage relationnel du manifeste entier)"
          % len(fuites))
    print("gt.json: %s" % path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
