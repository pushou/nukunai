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
           "gen_readme_gt.sh": "gt_capture"}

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
#
# `check_manifeste_preuves.py` re-derive la meme regle avec ses propres
# analyseurs et sa propre lecture de HEAD : une divergence rougit.
ROLE_CONTRAT = {"convergence": ("py_all_refs.json", "convergence_test.rs"),
                "lignes": ("py_rows/manifest.json", "rows_test.rs"),
                "bruit": ("noise_refs.json", "convergence_test.rs")}
ROLE_README = {"cli": "cli_test.rs", "report": "report_test.rs",
               "truth": "report_truth_test.rs"}
MANIFESTE_NOM = "preuve_manifest.tsv"
# Ordre canonique : generateur et verificateur ecrivent la meme chaine sans que
# l'un recopie l'autre.
ORDRE_ROLES_SOURCE = ["convergence", "lignes", "bruit", "cli", "report", "truth"]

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
    return etat


def roles_de_source(cle: str, identifiant: str, corpus: dict, cles_bruit: set[str],
                    ids_readme: set[str], justifie: dict[str, str]) -> list[str]:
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
        elif role in ROLE_README and identifiant in ids_readme:
            roles.append(role)
    return roles


def lignes_sources(roles_par_nom: dict[str, set[str]], justifie: dict[str, str]):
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
                                justifie)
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
                   CFG_REFS, MD_REF, JSON_DIGEST, PARITE, ROWS_MANIFEST]:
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
    src, manquantes = lignes_sources(roles_par_nom, justifie)
    fix, manquantes_fix, nb_fichiers = lignes_fixtures(roles_par_nom, justifie)
    manquantes += manquantes_fix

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
    ]
    attente_lignes = [["attente", cle, "-", "-", "-", valeur, "-", "oui", role, note]
                      for cle, valeur, role, note in attentes]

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
        f"# fixtures : {len(fix)} fichiers dont {nb_fichiers} de lignes ; "
        f"{nb_paires} paires Rust/Python",
        f"# suivi    : {nb_non_suivis} entree(s) NON versionnee(s) par git "
        f"(invisible sur un clone propre)",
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
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
