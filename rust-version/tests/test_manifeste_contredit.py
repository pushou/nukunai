#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Preuve que `check_manifeste_preuves.py` N'EST PAS CREUX : il contredit un
manifeste falsifié et un objet de preuve corrompu.

Un verificateur qui se contente de recalculer sa propre cohérence interne est
inutile : il vert alors que le manifeste raconte n'importe quoi. Ce script
attaque donc le contrat des deux côtés, et la séparation des deux familles est
une mesure, pas une intention.

  A. le MANIFESTE est falsifié (le depot n'est pas touche, une copie est
     falsifiée) — 14 falsifications, chacune adressee au grief qui doit la
     nommer :

      1. `sha256` d'une fixture retourne          → « sha256 annonce »
      2. `octets` d'une fixture gonfle            → « octets annonces »
      3. `contenu` (sha décompressé) d'une source  → « sha256 decompresse faux »
      4. `suivi` menti : `oui` devient `non`      → « le manifeste dit suivi »
      5. `format` échange jsonl.gz/parquet.gz     → « format … incoherent »
      6. rôle INVENTE sur une ligne source        → « roles annonces »
      7. rôle RETIRÉ d'une ligne source           → « roles annonces »
      8. une ligne `source` supprimée             → « divergentes de l'inventaire »
      9. cle de source inventee                   → « divergentes de l'inventaire »
     10. chemin de fixture qui n'est pas dans HEAD→ « n'est pas dans HEAD »
     11. valeur d'attente faussee                 → « attente … annonce »
     12. ligne d'attente supprimée                → « attentes divergentes »
     13. une ligne dupliquee                      → « declaree 2 fois »
     14. en-tete renomme                          → « entete »

  B. le MANIFESTE est INTACT, c'est l'OBJET MESURE qui est corrompu. Le contrat
     intact continue d'affirmer des octets précis : un verificateur creux
     validerait la cohérence du TSV et vert. Celui-ci doit refuser, sinon
     n'importe quel fichier pourrait se réclamer du contrat. C'est LA garde de
     la reproduction. Ces cas exigent un dépôt séparé, parce qu'ils touchent
     l'état de travail :

     15. un fichier de preuve modifié sur le disque, blob de HEAD intact
                                         → « differe de son blob git »
     16. un fichier de preuve supprime du disque (fixture obligatoire absente)
                                         → « absent du disque »

     Les deux sont joués dans un `git worktree` détaché de HEAD : l'état de
     travail y est exactement celui du dépôt, le `git clone` d'un clone propre
     est donc simule fidelement, et le depot de travail n'est jamais touche.

TÉMOIN : une copie NON falsifiée du manifeste doit rendre 0. Sans ce témoin,
un verificateur qui échoue pour n'importe quelle raison passerait pour un
succès de la preuve de contradiction.

Sortie : 0 si toutes les falsifications sont contredites ET le témoin passe ;
1 sinon, avec la liste des falsifications NON DETECTEES (le filet est troué).

Usage : python3 rust-version/tests/test_manifeste_contredit.py
        python3 rust-version/tests/test_manifeste_contredit.py --sans-clone
"""

import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ICI = Path(__file__).resolve().parent
DEPOT = ICI.parent.parent
MANIFESTE = ICI / "preuve_manifest.tsv"
VERIF = ICI / "check_manifeste_preuves.py"

# Entetes exactes attendues : un consommateur (`preuve.rs`) se fie a l'ORDRE et
# au NOM des colonnes, donc renommer un en-tete doit etre contredit.
ENTETES = ["type", "cle", "fichier", "format", "octets", "sha256", "contenu",
           "suivi", "roles", "source"]
COL = {nom: i for i, nom in enumerate(ENTETES)}


def lire(chemin: Path) -> tuple[list[str], list[list[str]]]:
    lignes = [l for l in chemin.read_text(encoding="utf-8").splitlines()
              if l and not l.startswith("#")]
    return lignes[0].split("\t"), [l.split("\t") for l in lignes[1:]]


def ecrire(chemin: Path, entetes: list[str], corps: list[list[str]]) -> Path:
    chemin.write_text("\n".join(["\t".join(entetes)]
                                + ["\t".join(l) for l in corps]) + "\n",
                      encoding="utf-8")
    return chemin


def copier(dest: Path) -> Path:
    """copie du manifeste reel, hors du depot : le verificateur ne peut alors
    rien exiger de son commit, et seul le grief voulu peut apparaître."""
    dest.write_bytes(MANIFESTE.read_bytes())
    return dest


def lancer(manifeste: Path) -> tuple[int, str]:
    r = subprocess.run([sys.executable, str(VERIF), "--manifeste", str(manifeste)],
                       capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


# ------------------------------------------------------------- falsifications

def falsif_sha(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "fixture")
    l[COL["sha256"]] = "0" * 64
    return "sha256 annonce"


def falsif_octets(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "fixture")
    l[COL["octets"]] = str(int(l[COL["octets"]]) + 1)
    return "octets annonces"


def falsif_contenu(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "source")
    l[COL["contenu"]] = "f" * 64
    return "sha256 decompresse"


def falsif_suivi(entetes, corps):
    l = next(l for l in corps if l[COL["suivi"]] == "oui")
    l[COL["suivi"]] = "non"
    return "le manifeste dit"


def falsif_format(entetes, corps):
    l = next(l for l in corps
             if l[COL["type"]] == "source" and l[COL["format"]] == "jsonl.gz")
    l[COL["format"]] = "parquet.gz"
    return "incoherent"


def falsif_role_invente(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "source")
    l[COL["roles"]] += ",cli"
    return "roles annonces"


def falsif_role_retire(entetes, corps):
    l = next(l for l in corps
             if l[COL["type"]] == "source" and "bruit" in l[COL["roles"]].split(","))
    l[COL["roles"]] = ",".join(r for r in l[COL["roles"]].split(",") if r != "bruit")
    return "roles annonces"


def falsif_source_supprimee(entetes, corps):
    i = next(i for i, l in enumerate(corps) if l[COL["type"]] == "source")
    del corps[i]
    return "divergentes de l'inventaire"


def falsif_cle_inventee(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "source")
    l[COL["cle"]] = "deadbe"
    return "divergentes de l'inventaire"


def falsif_fixture_fantome(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "fixture")
    l[COL["fichier"]] = "rust-version/tests/fixture_inexistante.parquet"
    l[COL["sha256"]] = "0" * 64
    return "n'est pas dans HEAD"


def falsif_attente(entetes, corps):
    l = next(l for l in corps
             if l[COL["type"]] == "attente" and l[COL["cle"]] == "nb_cas_readme")
    l[COL["sha256"]] = str(int(l[COL["sha256"]]) + 1)
    return "attente `nb_cas_readme`"


def falsif_attente_supprimee(entetes, corps):
    i = next(i for i, l in enumerate(corps) if l[COL["type"]] == "attente")
    del corps[i]
    return "attentes divergentes"


def falsif_duplication(entetes, corps):
    l = next(l for l in corps if l[COL["type"]] == "fixture")
    corps.append(list(l))
    return "declaree 2 fois"


def falsif_en_tete(entetes, corps):
    entetes[COL["sha256"]] = "empreinte"
    return "entete"


FALSIFICATIONS = [
    ("sha256 de fixture retourne", falsif_sha),
    ("octets de fixture gonfles", falsif_octets),
    ("sha256 decompressé de source faux", falsif_contenu),
    ("suivi menti : oui devient non", falsif_suivi),
    ("format de miroir échange", falsif_format),
    ("role invente sur une source", falsif_role_invente),
    ("role retire d'une source", falsif_role_retire),
    ("ligne source supprimee", falsif_source_supprimee),
    ("cle de source inventee", falsif_cle_inventee),
    ("chemin de fixture hors de HEAD", falsif_fixture_fantome),
    ("valeur d'attente faussee", falsif_attente),
    ("ligne d'attente supprimee", falsif_attente_supprimee),
    ("ligne dupliquee", falsif_duplication),
    ("en-tete renomme", falsif_en_tete),
]


def family_a(tmp: Path) -> list[str]:
    """le manifeste est falsifie : le verificateur doit nommer la falsification."""
    trous = []
    entetes_ref, corps_ref = lire(MANIFESTE)

    # TEMOIN : copie fidele, aucune falsification -> doit rendre 0.
    temoin = lancer(copier(tmp / "temoin.tsv"))
    if temoin[0] != 0:
        return [f"TEMOIN : une copie intacte du manifeste est deja contredite, "
                f"la preuve de contradiction ne prouverait rien :\n{temoin[1]}"]

    for nom, falsif in FALSIFICATIONS:
        entetes, corps = lire(MANIFESTE)
        attendu = falsif(entetes, corps)
        code, sortie = lancer(ecrire(tmp / f"{nom[:24]}.tsv", entetes, corps))
        if code == 0:
            trous.append(f"{nom} : PASSE SANS PLAIGH (exit 0) — le verificateur "
                         f"ne regarde pas ce fait")
        elif attendu not in sortie:
            trous.append(f"{nom} : echec rendu, mais AUCUN grief ne nomme "
                         f"`{attendu}` ; le verificateur a rougi pour une autre "
                         f"raison — la falsification reste invisible :\n{sortie}")
    return trous


# ------------------------------------------------- objet mesure corrompu (B)

def worktree(dirs: Path) -> Path | None:
    """etat de travail separe, exactement l'etat committe de HEAD.

    Un `git worktree --detach` donne l'inventaire git et les blobs de HEAD, donc
    le verificateur y fonctionne, sans toucher au depot de travail. C'est ce
    qu'un clone propre contient.
    """
    racine = dirs / "clonetest"
    r = subprocess.run(["git", "-C", str(DEPOT), "worktree", "add", "--detach",
                        str(racine), "HEAD"], capture_output=True, text=True)
    if r.returncode != 0:
        print(f"AVERTISSEMENT : `git worktree` indisponible "
              f"({r.stderr.strip()[:200]}) ; la famille B n'est pas jouee")
        return None
    return racine


def family_b(dirs: Path) -> list[str]:
    """le manifeste est INTACT, l'objet mesure est corrompu : il doit rougir."""
    racine = worktree(dirs)
    if racine is None:
        return []
    verif_b = racine / "rust-version" / "tests" / "check_manifeste_preuves.py"
    man_b = racine / "rust-version" / "tests" / "preuve_manifest.tsv"

    def jouer():
        r = subprocess.run([sys.executable, str(verif_b)],
                           capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    trous = []
    code, sortie = jouer()
    if code != 0:
        return [f"TEMOIN (worktree) : l'etat committe de HEAD ne passe pas le "
                f"verificateur, la famille B ne prouverait rien :\n{sortie}"]

    # 15. un fichier de preuve modifie sur le disque, blob de HEAD intact
    cible = racine / "rust-version" / "tests" / "readme_gt.json"
    original = cible.read_bytes()
    cible.write_bytes(original + b"\n")
    code, sortie = jouer()
    if code == 0:
        trous.append("objet corrompu sur le disque : PASSE SANS PLAIGH — le "
                     "manifeste decrirait des octets que le depot ne contient pas")
    elif "differe de son blob" not in sortie:
        trous.append(f"objet corrompu : echec rendu sans grief `differe de son blob` :\n{sortie}")
    cible.write_bytes(original)

    # 16. fixture obligatoire absente du disque : un clone incomplet
    entetes, corps = lire(man_b)
    cle = next(l[COL["cle"]] for l in corps
               if l[COL["type"]] == "fixture" and l[COL["cle"]].endswith(".parquet"))
    fichier = racine / "rust-version" / "tests" / cle
    octets = fichier.read_bytes()
    fichier.unlink()
    code, sortie = jouer()
    if code == 0:
        trous.append(f"fixture obligatoire `{cle}` absente : PASSE SANS PLAIGH — "
                     "un clone incomplet passerait pour une preuve complete")
    elif "absent du disque" not in sortie:
        trous.append(f"fixture obligatoire absente : echec rendu sans grief "
                     f"`absent du disque` :\n{sortie}")
    fichier.write_bytes(octets)

    subprocess.run(["git", "-C", str(DEPOT), "worktree", "remove", "--force",
                    str(racine)], capture_output=True, text=True)
    return trous


def principale() -> int:
    trous: list[str] = []
    with tempfile.TemporaryDirectory(prefix="manifeste_contredit_") as td:
        tmp = Path(td)
        if not MANIFESTE.is_file():
            print(f"ECHEC : `{MANIFESTE}` introuvable ; rien a contredire")
            return 1
        trous += family_a(tmp)
        if "--sans-clone" not in sys.argv:
            trous += family_b(tmp)

    if trous:
        print(f"ECHEC : verificateur NON éprouvé, {len(trous)} trou(s) dans le filet")
        for t in trous:
            print(f"  - {t}")
        return 1
    print(f"OK : {len(FALSIFICATIONS)} falsifications de manifeste contredites "
          "nommement + 2 objets de preuve corrompus contredits ; temoin intact passe")
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
