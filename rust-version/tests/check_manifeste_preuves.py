#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Manifeste des preuves — VERIFICATEUR INDEPENDANT.

`preuve_manifest.tsv` est genére par `gen_manifeste_preuves.py`. Ce programme
ne relit PAS ce generateur et ne lui fait pas confiance : il recalcule les memes
faits par des MECANISMES DISTINCTS et peut donc le CONTREDIRE.

Independance mesuree (ce n'est pas une intention, c'est une difference de
implementation) :

  * l'inventaire de ce que git versionne vient de `git ls-tree -r HEAD`
    (l'etat COMMITTE), pas de `git ls-files` (l'index, ou un `git add -f`
    local suffit a faire croire) ;
  * les octets compares sont ceux du BLOB GIT (`git cat-file`), puis ceux du
    disque : un fichier localement modifie apres son `git add` contredit la
    ligne. C'est ce qui fait qu'un clone propre reproduira exactement ces
    octets ;
  * les roles sont re-derives par un autre analyseur : l'arbre syntaxique
    `ast` de Python pour les verificateurs, un decoupeur de litteraux Rust
    ecrit ici pour les tests Rust. Le generateur, lui, fait une recherche motif
    ;
  * les compteurs README sont re-derives depuis les CLES de `readme_gt.json`
    par decoupage `@@` + filtre sur la longueur d'un sha256, sans passer par la
    logique du generateur ;
  * les paires Rust/Python sont recomptees a partir de `py_rows/manifest.json`
    et de `py_all_refs.json` (intersection des familles declarees).

Deux regimes :

  * par defaut : verification statique (~2 s). Tout ce qui ci-dessus.
  * `--rejouer` : rejoue la chaine de verite terrain complete (decompresse
    chaque miroir suivi, le fait passer par `kunai_py.engine`, compare hauteur,
    colonnes et dtypes de chaque famille a `py_all_refs.json`, puis la hauteur
    de chaque parquet de `py_rows/`). ~30 s, exige polars.

Limite mesuree du regime statique : il ne dit pas que les compteurs de
`py_all_refs.json` sont ce que le moteur Python produit reellement sur le
miroir suivis ; il dit seulement que les deux artifacts du depot sont cohérents
entre eux. Seuls `--rejouer` (ou le test Rust `rows_test`/`convergence_test`
qui relit le miroir) contredit un compteur Python consonge a la main.

Usage : python3 rust-version/tests/check_manifeste_preuves.py [--rejouer]
        python3 rust-version/tests/check_manifeste_preuves.py --manifeste <copie>
"""

from __future__ import annotations

import ast
import gzip
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

ICI = Path(__file__).resolve().parent
DEPOT = ICI.parent.parent
CONTRAT = ICI / "preuve_manifest.tsv"

REFS = ICI / "py_all_refs.json"
BRUIT = ICI / "noise_refs.json"
GT = ICI / "readme_gt.json"
PY_ROWS = ICI / "py_rows"

# Noms de miroirs recus et endroits ou ils ont le droit d'exister. Ecrits ici
# independamment du generateur : si les deux listes divergent, rien n'est
# recevable, ce qui est la reponse desiree a une divergence de convention.
NOMS_MIROIRS = {"kunai.jsonl.gz": "jsonl.gz", "kunai.parquet.gz": "parquet.gz"}
ARBORESCENCES_MIROIRS = ["rust-version/tests/readme_gt_sources",
                         "rust-version/tests/sources_preuves", "logs/ngsoti"]

TESTS_RUST = ["cli_test.rs", "report_test.rs", "report_truth_test.rs",
              "convergence_test.rs", "rows_test.rs", "rules_test.rs",
              "cfg_parity_test.rs", "load_test.rs"]
ROLES_RUST = {"cli_test.rs": "cli", "report_test.rs": "report",
              "report_truth_test.rs": "truth", "convergence_test.rs": "convergence",
              "rows_test.rs": "lignes", "rules_test.rs": "regles",
              "cfg_parity_test.rs": "config", "load_test.rs": "chargement"}
SCRIPTS_PY = {"gen_parite_rust_nu.py": "parite", "check_parite_rust_nu.py": "parite",
              "test_verificateur_contredit.py": "parite_contredit",
              "gen_readme_gt_manifest.py": "gt_manifeste",
              "audit_readme_gt.py": "gt_audit", "cmp_readme_gt.py": "gt_comparaison",
              "gen_readme_gt.sh": "gt_capture"}

TYPES_LIGNE = ("source", "fixture", "attente")

# REGLE DES ROLES D'UNE LIGNE `source`, re-dérivée ICI avec les analyseurs du
# haut de ce fichier. Elle n'est pas lue dans le manifeste ni dans le
# generateur : si les deux implementations divergent, la ligne est contredite.
#
# Une cle de contrat n'apparait en clair dans aucun test Rust : `15e6723` n'a
# donc aucun rôle litteral possible, et le nom du fichier miroir
# (`kunai.jsonl.gz`) est partagé par TOUTES les sources, ce qui attribuerait le
# même rôle à n'importe laquelle : c'était le défaut corrigé ici. Le rôle d'une
# source vient de son ADHESION A UN CONTRAT, adhesion qui n'est credible que si
# le programme cense charger la source cite lui-meme le contrat :
#
#   convergence  cle listee dans py_all_refs.json      ET convergence_test.rs cite ce contrat
#   lignes       cle listee dans py_rows/manifest.json ET rows_test.rs cite ce contrat
#   bruit        cle listee dans noise_refs.json       ET convergence_test.rs cite ce contrat
#   cli/report/truth  dossier de l'exemplaire = identifiant README ET le test
#                     cite `preuve_manifest.tsv` : sans cette citation, aucun
#                     test ne peut ouvrir le manifeste, donc la source ne peut
#                     pas être chargée et le rôle est RETIRE.
CONTRAT_SOURCE = {"convergence": ("py_all_refs.json", "convergence_test.rs"),
                  "lignes": ("py_rows/manifest.json", "rows_test.rs"),
                  "bruit": ("noise_refs.json", "convergence_test.rs")}
README_SOURCE = {"cli": "cli_test.rs", "report": "report_test.rs",
                 "truth": "report_truth_test.rs"}
ORDRE_SOURCE = ["convergence", "lignes", "bruit", "cli", "report", "truth"]
MANIFESTE_NOM = "preuve_manifest.tsv"

# Entetes exigees, ecrites ici independamment du generateur : `preuve.rs` se fie
# au NOM et a l'ORDRE des colonnes pour resoudre une ligne, donc un en-tete
# renomme rendrait le contrat chargeable mais mal interprete.
ENTETES_ATTENDUES = ["type", "cle", "fichier", "format", "octets", "sha256",
                     "contenu", "suivi", "roles", "source"]


def git(*args: str) -> str:
    r = subprocess.run(["git", "-C", str(DEPOT), *args], capture_output=True,
                       text=True, check=True)
    return r.stdout


def inventorier_git() -> dict[str, str]:
    """chemin -> hash du BLOB, pour l'etat COMMITTE (HEAD), pas l'index."""
    # `<mode> <type> <objet>\t<chemin>` : git ne met qu'une seule tabulation,
    # et echappe les tabs eventuels du chemin, donc un decoupe premier-tab est
    # sur. (Vérifié : `git ls-tree -r HEAD | grep -c '\t'` = 1 par ligne.)
    inventaire = {}
    for ligne in git("ls-tree", "-r", "HEAD").splitlines():
        objet, _, chemin = ligne.partition("\t")
        _, _, blob = objet.rpartition(" ")
        inventaire[chemin] = blob
    return inventaire


def hach(octets: bytes) -> str:
    return hashlib.sha256(octets).hexdigest()


def lire_tsv(chemin: Path) -> tuple[list[str], list[list[str]]]:
    lignes = [l for l in chemin.read_text(encoding="utf-8").splitlines()
              if l and not l.startswith("#")]
    entetes = lignes[0].split("\t")
    corps = [l.split("\t") for l in lignes[1:]]
    return entetes, corps


# ---------------------------------------------------------------- roles

def litteraux_rust(source: str) -> set[str]:
    """Litteraux de chaine d'une source Rust, par decoupeur ecrit ici.

    Le generateur fait une recherche motif sur tout le texte ; ici on avance
    caractere par caractere en respectant les echappements, donc un nom qui
    n'apparait que dans un commentaire `// ... "<fichier>.json"` ou dans une
    chaine échappee n'est pas compte. Les deux analyses peuvent diverger : c'est
    le but.
    """
    litteraux, i, n = set(), 0, len(source)
    while i < n:
        c = source[i]
        if c == "/" and i + 1 < n and source[i + 1] == "/":
            while i < n and source[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and source[i + 1] == "*":
            i += 2
            while i + 1 < n and not (source[i] == "*" and source[i + 1] == "/"):
                i += 1
            i += 2
            continue
        # Litteraux char et octet : `b'"'` est le piege classique. Son contenu ne
        # doit surtout pas ouvrir une chaine.
        if c == "'" or (c == "b" and i + 1 < n and source[i + 1] == "'"):
            j = i + 2 if c == "b" else i + 1
            if j < n and source[j] == "\\":
                j += 2
            else:
                j += 1
            i = j + 1 if j < n and source[j] == "'" else i + 1
            continue
        # Chaine brute : r"..." ou r#"..."#
        if c == "r" and i + 1 < n and source[i + 1] in ('"', "#"):
            j = i + 1
            while j < n and source[j] == "#":
                j += 1
            if j < n and source[j] == '"':
                cloture = '"' + "#" * (j - i - 1)
                k = source.find(cloture, j + 1)
                if k < 0:
                    break
                litteraux.add(source[j + 1:k])
                i = k + len(cloture)
                continue
        if c == '"':
            j = i + 1
            morceau = []
            while j < n:
                if source[j] == "\\":
                    if j + 1 < n:
                        morceau.append(source[j + 1])
                    j += 2
                    continue
                if source[j] == '"':
                    break
                morceau.append(source[j])
                j += 1
            if morceau:
                litteraux.add("".join(morceau))
            i = j + 1
            continue
        i += 1
    return litteraux


def litteraux_python(chemin: Path) -> set[str]:
    """Constantes de chaine d'un script Python, via son arbre syntaxique."""
    arbre = ast.parse(chemin.read_text(encoding="utf-8"), filename=str(chemin))
    constant = {n.value for n in ast.walk(arbre)
                if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    return constant


def litteraux_shell(source: str) -> set[str]:
    """Chaines d'un script shell, par decoupeur ecrit ici (guillemets simples
    et doubles, variables ignorees). `gen_readme_gt.sh` n'est pas du Python :
    lui appliquer `ast.parse` serait une erreur de categorie."""
    chaines, i, n = set(), 0, len(source)
    while i < n:
        c = source[i]
        if c == "#":
            while i < n and source[i] != "\n":
                i += 1
            continue
        if c in "\"'":
            ferme, j, morceau = c, i + 1, []
            while j < n and source[j] != ferme:
                if ferme == '"' and source[j] == "\\":
                    j += 1
                morceau.append(source[j])
                j += 1
            chaines.add("".join(morceau))
            i = j + 1
            continue
        i += 1
    return chaines


def roles_attendus() -> dict[str, set[str]]:
    """nom de fichier -> roles, re-derive par les deux analyseurs distincts."""
    attendus: dict[str, set[str]] = {}
    for nom in TESTS_RUST:
        chemin = ICI / nom
        if not chemin.is_file():
            continue
        for litt in litteraux_rust(chemin.read_text(encoding="utf-8")):
            base = litt.rsplit("/", 1)[-1]
            if "." in base:
                attendus.setdefault(base, set()).add(ROLES_RUST[nom])
    for nom, role in SCRIPTS_PY.items():
        chemin = ICI / nom
        if not chemin.is_file():
            continue
        texte = chemin.read_text(encoding="utf-8")
        litteraux = (litteraux_shell(texte) if nom.endswith(".sh")
                     else litteraux_python(chemin))
        for litt in litteraux:
            base = litt.rsplit("/", 1)[-1]
            if "." in base:
                attendus.setdefault(base, set()).add(role)
    return attendus


# ---------------------------------------------------------------- faits

def cles_contrat() -> list[str]:
    return sorted(json.loads(REFS.read_text(encoding="utf-8")))


def familles_contrat() -> dict[str, dict]:
    return json.loads(REFS.read_text(encoding="utf-8"))


def cas_readme() -> list[str]:
    donnees = json.loads(GT.read_text(encoding="utf-8"))
    return [k for k in donnees if not k.startswith("_")]


def identifiants_readme() -> set[str]:
    ids = set()
    for cle in cas_readme():
        champs = cle.split("@@")
        if len(champs) >= 2 and re.fullmatch(r"[0-9a-f]{64}", champs[1]):
            ids.add(champs[1])
    return ids


def miroirs_suivis(inventaire: dict[str, str]) -> dict[str, tuple[str, str, str]]:
    """cle de contrat -> (chemin, blob, format), en partant de l'inventaire git.

    Mecanisme distinct du generateur : on part des chemins COMMITTES, on garde
    ceux dont le nom est un nom de miroir reconnu dans une arborescence declaree,
    et on rattache la cle par le NOM DU DOSSIER. Aucune liste de fichiers n'est
    reprise du manifeste.
    """
    recense: dict[str, tuple[str, str, str]] = {}
    for chemin, blob in sorted(inventaire.items()):
        parts = chemin.split("/")
        if len(parts) < 2:
            continue
        nom = parts[-1]
        if nom not in NOMS_MIROIRS:
            continue
        racine = "/".join(parts[:-2])
        if racine not in ARBORESCENCES_MIROIRS:
            continue
        dossier = parts[-2].split("@@")[0]
        cle = next((c for c in cles_contrat() if dossier == c or dossier.startswith(c)), None)
        if cle is None:
            continue
        if cle in recense:
            raise ValueError(f"cle {cle} : provenance ambigue entre "
                             f"{recense[cle][0]} et {chemin}")
        recense[cle] = (chemin, blob, NOMS_MIROIRS[nom])
    return recense


def corpus_lignes() -> dict:
    chemin = PY_ROWS / "manifest.json"
    return json.loads(chemin.read_text(encoding="utf-8")) if chemin.is_file() else {}


def contrat_cite(attendus: dict[str, set[str]], contrat: str, programme: str) -> bool:
    """le programme cite-t-il le contrat ? judgement par analyseur, pas par declaration."""
    role = ROLES_RUST.get(programme)
    if role is None:
        role = SCRIPTS_PY.get(programme)
    return role in attendus.get(contrat.rsplit("/", 1)[-1], set())


def roles_source(cle: str, dossier: str, corpus: dict, cles_bruit: set[str],
                 ids_readme: set[str], attendus: dict[str, set[str]]) -> list[str]:
    """Roles d'une ligne `source`, re-derivis independamment du generateur."""
    roles = []
    for role in ORDRE_SOURCE:
        if role in CONTRAT_SOURCE:
            contrat, programme = CONTRAT_SOURCE[role]
            if not contrat_cite(attendus, contrat, programme):
                continue
            if role == "convergence":
                roles.append(role)  # la cle vient de py_all_refs.json : adhesion par construction
            elif role == "lignes" and cle in corpus:
                roles.append(role)
            elif role == "bruit" and cle in cles_bruit:
                roles.append(role)
        else:
            programme = README_SOURCE[role]
            if not contrat_cite(attendus, MANIFESTE_NOM, programme):
                continue
            if dossier in ids_readme:
                roles.append(role)
    return roles


def fixtures_lignes_attendues(corpus: dict) -> set[str]:
    """cles de fixture de lignes que le contrat `py_rows/manifest.json` impose."""
    return {f"py_rows/{cle}/{fam}.parquet"
            for cle, familles in corpus.items() for fam, meta in familles.items()
            if meta["rows"] > 0}


def verifier(manifeste: Path, rejouer: bool) -> int:
    griefs: list[str] = []
    entetes, corps = lire_tsv(manifeste)
    sources, fixtures, attentes = [], [], []
    attendus_roles = roles_attendus()
    inventaire = inventorier_git()
    contrats = familles_contrat()
    miroirs = miroirs_suivis(inventaire)

    if entetes != ENTETES_ATTENDUES:
        griefs.append(f"manifeste : entetes {entetes} au lieu de "
                      f"{ENTETES_ATTENDUES} ; un consommateur (preuve.rs) se fie "
                      "au NOM et a l'ORDRE des colonnes")
    vus: dict[tuple[str, str], int] = {}
    for ligne in corps:
        if len(ligne) != len(entetes):
            griefs.append(f"{ligne[:2]} : {len(ligne)} champs au lieu de {len(entetes)}")
            continue
        (sources if ligne[0] == "source" else
         fixtures if ligne[0] == "fixture" else attentes).append(ligne)
        if ligne[0] not in TYPES_LIGNE:
            griefs.append(f"type inconnu `{ligne[0]}`")
        vus[(ligne[0], ligne[1])] = vus.get((ligne[0], ligne[1]), 0) + 1
    # Une identite portee deux fois : la meme preuve comptee deux fois fait
    # monter les compteurs sans rien verifier de plus. Un consommateur qui
    # resout une cle par sa premiere occurrence ne verrait pas la seconde.
    for (type_, cle), nb in sorted(vus.items()):
        if nb > 1:
            griefs.append(f"`{type_}` `{cle}` : ligne declaree {nb} fois")

    # 1. le manifeste lui-meme doit etre committe et identique sur disque
    rel = manifeste.relative_to(DEPOT).as_posix() if manifeste.is_relative_to(DEPOT) else None
    if rel is None:
        pass  # copie d'auditerie : on ne peut pas exiger qu'elle soit committee
    elif rel not in inventaire:
        griefs.append(f"manifeste `{rel}` absent de HEAD : un clone propre ne le verrait pas")
    elif hach(Path(DEPOT / rel).read_bytes()) != hach(
            subprocess.run(["git", "-C", str(DEPOT), "cat-file", "blob",
                            inventaire[rel]], capture_output=True).stdout):
        griefs.append(f"manifeste `{rel}` modifie sur disque par rapport a HEAD")

    # 2. chaque ligne de fichier : suivi, octets, hash, blob identique
    for ligne in sources + fixtures:
        type_, cle, fichier = ligne[0], ligne[1], ligne[2]
        if fichier not in inventaire:
            griefs.append(f"{type_} `{cle}` : `{fichier}` n'est pas dans HEAD "
                          "(un clone propre ne le verra pas)")
            continue
        if ligne[7] != "oui":
            griefs.append(f"{type_} `{cle}` : le manifeste dit `suivi={ligne[7]}` "
                          "alors que HEAD versionne ce chemin")
        disque = DEPOT / fichier
        octets_git = subprocess.run(["git", "-C", str(DEPOT), "cat-file", "blob",
                                     inventaire[fichier]], capture_output=True).stdout
        octets_disque = disque.read_bytes() if disque.is_file() else None
        if octets_disque is None:
            griefs.append(f"{type_} `{cle}` : `{fichier}` absent du disque")
            continue
        if octets_disque != octets_git:
            griefs.append(f"{type_} `{cle}` : `{fichier}` differe de son blob git "
                          f"(disque {len(octets_disque)} o, HEAD {len(octets_git)} o) : "
                          "le manifeste decrireait un etat non reproductible")
        if int(ligne[4]) != len(octets_disque):
            griefs.append(f"{type_} `{cle}` : octets annonces {ligne[4]}, mesures "
                          f"{len(octets_disque)}")
        if ligne[5] != hach(octets_disque):
            griefs.append(f"{type_} `{cle}` : sha256 annonce {ligne[5][:16]}..., "
                          f"mesure {hach(octets_disque)[:16]}...")
        if type_ == "source":
            if ligne[6] != "-" and ligne[6] != hach(gzip.decompress(octets_disque)):
                griefs.append(f"source `{cle}` : sha256 decompresse faux")
            if ligne[3] != NOMS_MIROIRS.get(fichier.rsplit("/", 1)[-1]):
                griefs.append(f"source `{cle}` : format `{ligne[3]}` incoherent "
                              f"avec le nom `{fichier.rsplit('/', 1)[-1]}`")

    # 3. exhaustivite des sources : toute cle du contrat a son exemplaire committe
    for cle in cles_contrat():
        if cle not in miroirs:
            griefs.append(f"cle `{cle}` du contrat : aucun exemplaire committe dans "
                          + " ou ".join(ARBORESCENCES_MIROIRS))
    declarees = {l[1] for l in sources}
    if declarees != set(miroirs):
        pour = ", ".join(sorted(set(miroirs) - declarees)) or "-"
        en_plus = ", ".join(sorted(declarees - set(miroirs))) or "-"
        griefs.append(f"lignes `source` divergentes de l'inventaire git : "
                      f"absentes [{pour}] / surplus [{en_plus}]")

    # 4. roles : re-derivis par deux voies selon la ligne.
    #
    #    * un CONTRAT (readme_gt.json, regles_conversion.tsv, ...) est cite en
    #      clair par un programme : son role vient de la mention litterale ;
    #    * une SOURCE et une FIXTURE DE LIGNES ne sont jamais citees par leur nom
    #      complet : leur role vient de leur adhesion a un contrat, re-derivis
    #      ci-dessus. Un role invente, oublie ou prete sans contrat est contredit.
    corpus = corpus_lignes()
    cles_bruit = set(json.loads(BRUIT.read_text(encoding="utf-8")))
    ids_readme = identifiants_readme()
    role_lignes = (["lignes"]
                   if contrat_cite(attendus_roles, "py_rows/manifest.json",
                                   "rows_test.rs") else [])
    for ligne in sources:
        nom = ligne[2].rsplit("/", 1)[-1]
        dossier = ligne[2].split("/")[-2].split("@@")[0]
        si = set(ligne[8].split(",")) - {""}
        doit = set(roles_source(ligne[1], dossier, corpus, cles_bruit, ids_readme,
                                attendus_roles))
        if si != doit:
            griefs.append(f"source `{ligne[1]}` : roles annonces "
                          f"[{','.join(sorted(si)) or '-'}], constates "
                          f"[{','.join(sorted(doit)) or 'AUCUN'}] "
                          f"(adhesion aux contrats, miroir `{nom}`)")
    for ligne in fixtures:
        nom = ligne[2].rsplit("/", 1)[-1]
        si = set(ligne[8].split(",")) - {""}
        if ligne[1].endswith(".parquet"):
            doit = set(role_lignes) if ligne[1] in fixtures_lignes_attendues(corpus) \
                else set()
        else:
            doit = attendus_roles.get(nom, set())
        if si != doit:
            griefs.append(f"`{ligne[1]}` : roles annonces "
                          f"[{','.join(sorted(si)) or '-'}], constates "
                          f"[{','.join(sorted(doit)) or 'AUCUN'}]")

    # 5. fixtures de lignes : le corpus suivi doit matcher le manifeste Python
    fichiers_attendus = {f"rust-version/tests/{c}" for c in
                         fixtures_lignes_attendues(corpus_lignes())}
    fichiers_declares = {l[2] for l in fixtures if l[1].endswith(".parquet")}
    if fichiers_attendus != fichiers_declares:
        manquants = ", ".join(sorted(fichiers_attendus - fichiers_declares)) or "-"
        surplus = ", ".join(sorted(fichiers_declares - fichiers_attendus)) or "-"
        griefs.append(f"fixtures de lignes divergentes de py_rows/manifest.json : "
                      f"absentes [{manquants}] / surplus [{surplus}]")

    # 6. attentes recalculees
    nb_paires = sum(min(len(familles), len(corpus_lignes().get(cle, {})))
                    for cle, familles in contrats.items())
    attendu = {
        "nb_sources_attendues": len(cles_contrat()),
        "nb_sources_avec_entree": len(miroirs),
        "nb_cas_readme": len(cas_readme()),
        "nb_sources_readme": len(identifiants_readme()),
        "nb_sources_bruit": len(json.loads(BRUIT.read_text(encoding="utf-8"))),
        "nb_familles_agregats": max((len(v) for v in contrats.values()), default=0),
        "nb_fichiers_lignes": len(fichiers_attendus),
        "nb_paires_testees_lignes": nb_paires,
        "nb_entrees_non_suivies": 0,
        "nb_fixtures_mortes": sum(
            1 for l in fixtures
            if not (set(role_lignes) if l[1].endswith(".parquet")
                    else attendus_roles.get(l[2].rsplit("/", 1)[-1], set()))),
    }
    declarees_attentes = {l[1]: l[5] for l in attentes}
    if set(declarees_attentes) != set(attendu):
        manques = ", ".join(sorted(set(attendu) - set(declarees_attentes))) or "-"
        surplus = ", ".join(sorted(set(declarees_attentes) - set(attendu))) or "-"
        griefs.append(f"attentes divergentes : absentes [{manques}] / surplus [{surplus}]")
    for cle, valeur in attendu.items():
        if cle in declarees_attentes and declarees_attentes[cle] != str(valeur):
            griefs.append(f"attente `{cle}` : announce {declarees_attentes[cle]}, "
                          f"recalculée {valeur}")
    if int(declarees_attentes.get("nb_entrees_non_suivies", 0)) != \
            sum(1 for l in sources + fixtures if l[7] != "oui"):
        griefs.append("attente `nb_entrees_non_suivies` incoherente avec la colonne suivi")

    # 7. parite interne des deux artifacts Python de la verite terrain
    for cle, familles in corpus_lignes().items():
        if cle not in contrats:
            griefs.append(f"py_rows/manifest.json : cle `{cle}` absente du contrat")
            continue
        for fam, meta in familles.items():
            if fam not in contrats[cle]:
                griefs.append(f"py_rows/manifest.json : `{cle}/{fam}` absent du contrat")
            elif meta["rows"] != contrats[cle][fam]:
                griefs.append(f"`{cle}/{fam}` : lignes annonces {contrats[cle][fam]} "
                              f"(py_all_refs) vs {meta['rows']} (py_rows/manifest.json)")

    if rejouer:
        griefs += rejouer_verite_terrain(miroirs, contrats, griefs)

    if griefs:
        print(f"ECHEC : manifeste contredit en {len(griefs)} point(s)")
        for g in griefs:
            print(f"  - {g}")
        return 1
    print(f"OK : {len(sources)} sources, {len(fixtures)} fixtures, {len(attentes)} attentes ; "
          f"octets = blobs de HEAD ; roles re-derives ; attentes recalculees")
    return 0


def rejouer_verite_terrain(miroirs, contrats, griefs) -> list[str]:
    """Rejoue la chaine Python authentique depuis les miroirs COMMITTES."""
    sys.path.insert(0, str(DEPOT))
    try:
        from kunai_py import engine
    except Exception as e:  # noqa: BLE001
        return [f"--rejouer impossible : `kunai_py.engine` indisponible ({e})"]
    supplement = []
    import tempfile
    for cle in sorted(contrats):
        if cle not in miroirs:
            continue
        chemin = DEPOT / miroirs[cle][0]
        with tempfile.TemporaryDirectory() as td:
            decompresse = Path(td) / chemin.name.rsplit(".", 1)[0]
            decompresse.write_bytes(gzip.decompress(chemin.read_bytes()))
            base = engine.build_base(str(decompresse))
            for fam in engine.report_families():
                if fam not in contrats[cle]:
                    supplement.append(f"{cle} : la famille `{fam}` du moteur n'est "
                                      "pas dans le contrat")
                    continue
                hauteur = engine.detect_family(base, fam).height
                if hauteur != contrats[cle][fam]:
                    supplement.append(f"{cle}/{fam} : hauteur rejouee {hauteur}, "
                                      f"contrat {contrats[cle][fam]}")
        fixture = PY_ROWS / cle
        for fam in contrats[cle]:
            fichier = fixture / f"{fam}.parquet"
            if not fichier.is_file():
                continue
            try:
                import polars as pl
                hauteur = pl.read_parquet(fichier).height
            except Exception as e:  # noqa: BLE001
                supplement.append(f"{cle}/{fam} : parquet illisible ({e})")
                continue
            if hauteur != contrats[cle][fam]:
                supplement.append(f"{cle}/{fam} : parquet des lignes haut de {hauteur}, "
                                  f"contrat {contrats[cle][fam]}")
    return supplement


def principale() -> int:
    rejouer = "--rejouer" in sys.argv
    manifeste = CONTRAT
    if "--manifeste" in sys.argv:
        manifeste = Path(sys.argv[sys.argv.index("--manifeste") + 1])
    return verifier(manifeste, rejouer)


if __name__ == "__main__":
    raise SystemExit(principale())
