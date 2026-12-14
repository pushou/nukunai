#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Preuve que le verificateur n'est pas creux : il CONTREDIT un contrat corrompu.

Les injections sont faites sur des copies de `parite_rust_nu.tsv` (le vrai
contrat n'est jamais touche). Elles sont de deux familles, et la separation
entre les deux est une mesure, pas une supposition :

  A. contredites en lecture statique (sans rejouer) :
     1. un statut de `cas` menti : un non-endpoint rendu `equivalente` ;
     2. un sha256 de provenance retourne dans le bloc d'en-tete ;
     3. une cle de `cas` dupliquee : la meme identite portee deux fois ;
     4. une hauteur d'echantillon faussee dans la colonne `attendu` : le
        chiffre consigne n'est plus ce que la truth table porte ;
     5. une note remplacee par une note etrangere au cas : le fait nomme
        exige par la preuve a disparu ;

  B. INVISIBLES en lecture statique, contredites seulement avec --rejouer :
     6. un code de sortie mesure falsifie (0 devient 777) : la ligne reste
        structurellement legale, toutes les colonnes restent coherentes entre
        elles ; seule la reexecution du cas montre le mensonge ;
     7. un message d'erreur invente dans la note : la note garde le fait nomme
        exige par la preuve, mais cite un « premier message mesure » que le
        binaire n'a jamais emis.

  C. le CONTRAT est intact, c'est l'OBJET MESURE qui est corrompu :
     8. le binaire est remplace par une copie a laquelle un octet a ete ajoute.
        Le TSV n'est pas touche : il continue d'affirmer la provenance
        `binaire <sha256>` de l'original. Un verificateur creux verifierait la
        coherence interne du TSV et passerait ; celui-ci doit refuser, sinon
        n'importe quel binaire pourrait se reclamer du contrat. C'est LA
        garde de la reproduction : sans elle, « le contrat est valide » ne dit
        rien de ce qui a produit les chiffres.

Le mode sans --rejouer rend donc exit 0 sur 6 et 7 : c'est une limite mesuree
du mode statique, pas une victoire du contrat. Sans --rejouer, ces deux
injections sont signalees NON TESTEES (le script ne pretend pas les avoir
contredites) ; avec --rejouer, elles doivent etre contredites.

A chaque injection adressee, le verificateur doit rendre un code de sortie
NON NUL et « ECHEC ». Si une injection adressee passe sans plainte, ce script
sort en echec : la preuve de contradiction est inoperante.

Usage : python3 rust-version/tests/test_verificateur_contredit.py [--rejouer]
"""

import hashlib
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ICI = Path(__file__).resolve().parent
CONTRAT = ICI / "parite_rust_nu.tsv"
VERIF = ICI / "check_parite_rust_nu.py"
# le binaire dont le contrat temoigne (le meme que celui du verify par defaut)
BIN = ICI.parent / "target" / "release" / "nukunai_rust"


def fsha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()

# colonnes du contrat (le contrat est relu, pas suppose)
COL = {"script": 0, "role": 1, "inv": 2, "opt": 3, "statut": 4,
       "preuve": 5, "attendu": 6, "code": 7, "cle": 8, "notes": 9}


def copier_corrompu(retouche):
    """Copie le contrat dans un fichier temporaire, y applique `retouche`
    (appelee ligne par ligne), rend le chemin du fichier corrompu."""
    fichier = Path(tempfile.mkstemp(prefix="tsv_corrompu_", suffix=".tsv")[1])
    lignes = CONTRAT.read_text(encoding="utf-8").split("\n")
    fichier.write_text("\n".join(retouche(l) for l in lignes), encoding="utf-8")
    return fichier


def lancer(chemin, rejouer=False):
    cmd = [sys.executable, str(VERIF), "--tsv", str(chemin)]
    if rejouer:
        cmd.append("--rejouer")
    return subprocess.run(cmd, capture_output=True, text=True,
                          timeout=7200 if rejouer else 300)


# --- famille A : visibles en lecture statique -------------------------------

def injecter_statut_menteur(line):
    if "\tcas\t" in line and not globals().get("marque"):
        f = line.split("\t")
        if f[COL["statut"]] == "absente" and "rust_mesure_rejet" in f[COL["preuve"]]:
            globals()["marque"] = True
            f[COL["statut"]] = "equivalente"   # mensonge : rejet rendu fidele
            return "\t".join(f)
    return line


def injecter_provenance_fausse(line):
    m = re.match(r"^#\s+binaire\s+([0-9a-f]{64})$", line)
    if m and not globals().get("marque"):
        globals()["marque"] = True
        return f"#   binaire {'0' * 64}"
    return line


def injecter_doublon_de_cle(line):
    if "\tcas\t" in line and not globals().get("marque"):
        globals()["marque"] = True
        return line + "\n" + line       # identite portee deux fois
    return line


def injecter_hauteur_faussee(line):
    # la colonne `attendu` porte « hauteurs=<produit>:<hauteur> » : on change
    # le nombre de lignes sans changer le nom du produit
    if "\tcas\t" in line and not globals().get("marque"):
        f = line.split("\t")
        m = re.search(r"hauteurs=(\S+?):(\d+)", f[COL["attendu"]])
        if m:
            globals()["marque"] = True
            f[COL["attendu"]] = f[COL["attendu"]].replace(
                m.group(0), f"hauteurs={m.group(1)}:{int(m.group(2)) + 1}")
            return "\t".join(f)
    return line


def injecter_note_etrangere(line):
    # la note n'est plus celle du cas : le fait nomme attendu disparait
    if "\tcas\t" in line and not globals().get("marque"):
        globals()["marque"] = True
        f = line.split("\t")
        f[COL["notes"]] = "le binaire rend ce travail a l'identique, produit conforme"
        return "\t".join(f)
    return line


# --- famille B : invisibles sans rejouer -----------------------------------

def injecter_code_menteur(line):
    # code de sortie falsifie ; toutes les autres colonnes restent coherentes
    if "\tcas\t" in line and not globals().get("marque"):
        f = line.split("\t")
        if f[COL["preuve"]].startswith("rust_mesure"):
            globals()["marque"] = True
            f[COL["code"]] = "777"
            return "\t".join(f)
    return line


def injecter_message_invente(line):
    # la note garde le fait nomme mais cite un message que le binaire n'a
    # jamais emis : seule la reexecution du cas peut le savoir
    if "\tcas\t" in line and not globals().get("marque"):
        f = line.split("\t")
        notes = f[COL["notes"]]
        if f[COL["preuve"]].startswith("rust_mesure") and "premier message" in notes:
            globals()["marque"] = True
            f[COL["notes"]] = (notes[:notes.index("premier message")]
                               + "premier message mesure : (message invente)")
            return "\t".join(f)
    return line


# --- famille C : contrat intact, objet mesure corrompu --------------------

def binaire_corrompu():
    """Copie le binaire consigne et lui ajoute un octet en fin de fichier.

    Le contrat, lui, reste celui genere pour l'original : c'est la situation
    d'un `cargo build` qui a produit autre chose que ce dont le contrat
    temoigne (rebuild, outil different, source modifiee apres generation)."""
    src = BIN
    dst = Path(tempfile.mkdtemp(prefix="binaire_corrompu_")) / "nukunai_rust"
    dst.write_bytes(src.read_bytes() + b"\x00")
    dst.chmod(0o755)
    return dst


def lancer_binaire(binp, rejouer=False):
    cmd = [sys.executable, str(VERIF), str(binp)]
    if rejouer:
        cmd.append("--rejouer")
    return subprocess.run(cmd, capture_output=True, text=True, timeout=600)


def main():
    rejouer = "--rejouer" in sys.argv[1:]
    essais = [
        # (nom, retouche, exige_rejouer)
        ("statut menteur", injecter_statut_menteur, False),
        ("provenance fausse", injecter_provenance_fausse, False),
        ("cle dupliquee", injecter_doublon_de_cle, False),
        ("hauteur faussee", injecter_hauteur_faussee, False),
        ("note etrangere au cas", injecter_note_etrangere, False),
        ("code de sortie menteur", injecter_code_menteur, True),
        ("message d'erreur invente", injecter_message_invente, True),
    ]
    echecs = 0
    non_testees = 0
    vues = 0
    somme_rejouer = sum(1 for e in essais if e[2])
    for nom, retouche, exige_rejouer in essais:
        globals().pop("marque", None)
        c = copier_corrompu(retouche)
        if globals().get("marque") is None:
            # l'injection n'a rien trouve : elle serait une fausse preuve
            print(f"injection « {nom} » : ECHEC DE L'INJECTION, "
                  f"aucune ligne du contrat ne s'est laissé retoucher")
            echecs += 1
            continue
        if exige_rejouer and not rejouer:
            non_testees += 1
            print(f"injection « {nom} » : NON TESTEE ici (le mode statique ne "
                  f"peut pas la voir ; relancez avec --rejouer)")
            continue
        # une injection de famille B n'est adressee qu'avec --rejouer ; les
        # autres restent en lecture statique, plus rapide et suffisante
        p = lancer(c, rejouer=exige_rejouer)
        ok = (p.returncode != 0) and ("ECHEC" in p.stdout)
        vues += 1 if ok else 0
        print(f"injection « {nom} » : retour {p.returncode}, "
              f"verdict = {'CONTREDIT' if ok else 'PAS VUE'}"
              + ("  [attaque avec --rejouer]" if exige_rejouer else ""))
        if not ok:
            echecs += 1
            print("  stdout du verificateur :")
            print("  " + p.stdout.replace("\n", "\n  "))
            print("  stderr : " + p.stderr[:300])
    if echecs:
        print(f"ECHEC : {echecs} probleme(s) de preuve de contradiction.")
        return 1

    # --- famille C : le contrat est intact, l'objet mesure est corrompu ----
    if not BIN.exists():
        print(f"injection « binaire corrompu » : ECHEC DE L'INJECTION, "
              f"binaire de reference absent ({BIN})")
        return 1
    avant = fsha(BIN)
    corrompu = binaire_corrompu()
    p = lancer_binaire(corrompu, rejouer=False)
    vu = (p.returncode != 0) and ("ECHEC" in p.stdout) and ("provenance" in p.stdout)
    print(f"injection « binaire corrompu » (contrat intact) : retour "
          f"{p.returncode}, verdict = {'CONTREDIT' if vu else 'PAS VUE'}")
    if not vu:
        print("  stdout du verificateur :")
        print("  " + p.stdout.replace("\n", "\n  "))
        print("  stderr : " + p.stderr[:300])
        print("ECHEC : le verificateur accepte un binaire qui ne correspond "
              "pas au sha256 consigne. La reproduction n'est pas gardee : "
              "n'importe quel executable pourrait se reclamer du contrat.")
        return 1
    # garde de l'injection elle-meme : le contrat n'a pas bouge, seul l'objet
    if fsha(BIN) != avant:
        print("ECHEC : l'injection a modifie le binaire de reference.")
        return 1

    if not rejouer:
        print(f"OK : {vues} corruptions du CONTRAT sont contredites en lecture "
              f"statique (exit 1, « ECHEC ») ; {non_testees} corruptions "
              f"mesurees ne peuvent pas etre vues sans --rejouer et ne sont "
              f"pas revendiquees ; 1 corruption de l'OBJET MESURE (binaire) "
              f"est contredite contrat intact.")
        return 0
    print(f"OK : les {len(essais)} corruptions injectees sont contredites, y "
          f"compris les {somme_rejouer} que seul le mode --rejouer voit. "
          f"Plus 1 corruption de l'objet mesure (binaire remplace, contrat "
          f"intact). Le verificateur peut contredire le generateur sur les "
          f"faits mesures, et refuse un objet qui ne les a pas produits.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
