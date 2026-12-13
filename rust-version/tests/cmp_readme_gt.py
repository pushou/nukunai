#!/usr/bin/env python3
"""Compare DEUX editions d'une verite terrain README, cas par cas.

Outil d'AUDITERIE, distinct du manifesteur : il ne regenerate rien, il dit si
une nouvelle edition contredit la precedente. Il sert a la promotion
(`rust-version/tests/readme_gt.json`) et repond a la seule question qui vaille :

    les 208 cas deja figes ont-ils change de comportement ?

REGLES :
  * Cas JSON : comparaison sur le MULTISET canonique (`sha256_multiset` quand il
    existe, sinon `sha256`). L'ORDRE des lignes n'est PAS compare : le plugin
    polars laisse les egalites de comptage dans l'ordre d'un hash interne, donc
    deux executions des memes octets peuvent permuter des lignes. Comparer
    l'ordre ferait apparaitre des differences qui ne sont pas des changements de
    comportement ; les masquer en supprimant des cas serait encore pire.
  * Cas texte : comparaison sur `sha256_stdout`/`sha256_stderr` (texte avec les
    seuls prefixes declares remplaces) et sur `code_sortie`. Les hashes BRUTS
    sont compares separement : une difference uniquement sur le brut signifie
    que le rendu nomme un chemin de travail different, ce qui est normal entre
    deux repertoires et n'est PAS un changement de comportement.
  * Cas d'erreur : comparaison sur `erreur.empreinte` + `code_sortie`.
  * Cas de CONVERSION : comparaison du CONTRAT portable (contrat declare,
    produits attendus, puis par produit: nom + schema + hauteur + code de
    sortie + hashes des messages) et du code du cas. Les OCTETS des produits
    sont compares separement, comme le brut d'un cas texte : une autre version
    du plugin polars peut les deplacer sans que le comportement change.
    Sans cette branche, `contrat()` retournait `("inconnu", None)` pour TOUTES
    les conversions: deux editions aux produits completement differents y
    passaient comme « identiques ». C'est exactement le faux vert que cet
    outil existe pour pecher.
  * Les meta (`_entrees`, `_sources`, `_provenance`, `_edition`, `_regles`) sont
    signalees separement : elles DOIVENT bouger entre deux editions (le commit,
    le harnais, les sha256 des outils changes). Un delta de meta n'est pas une
    regression ; un delta de CAS en est une.

Sortie : rapport lisible, et code de retour 0 si aucun cas commun n'a change de
contenu, 1 sinon.
"""

import argparse
import hashlib
import json
import sys


def sha_file(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()


# Ce que compare la comparaison d'edition, pour un cas de CONVERSION.
#
# Ces listes sont la SOURCE DE VERITE DU CODE: `contrat()` et `brut()` lisent les
# champs EN LES PARCOURANT, ils ne les nomment pas a la main. Une liste
# d'attente ecrite a cote d'un code qui relit les champs a la main est un second
# document qui peut mentir: constatait a l'usage, `brut()` demandait
# `taille_octets` (cle inexistante) alors que la liste disait `taille` - le
# controle de couverture passait, la taille des produits n'etait pas comparee.
# Ici, un nom de champ faux est donc impossible: il n'y a qu'une seule liste.
#
# Chaque nom doit exister dans le manifeste (verifie par `controler_couverture`);
# tout champ du manifeste absent d'ici ET non justifie fait ECHEUER la
# comparaison: une reference dont on compare silencieusement une partie des champs
# est un faux vert, exactement ce que cet outil existe pour pecher.
CONVERSION = {
    "contrat": [                      # ce qui definit le COMPORTEMENT
        "commande", "commande_portee", "contrat", "motif_contrat",
        "code_sortie", "code_script_porte", "autres_fichiers",
        "source_sur_place", "source_verifiee_presente",
        "sha256_messages_stdout", "sha256_messages_stderr",
        "messages_stdout", "messages_stderr", "messages_portables",
        "deterministe", "erreur",
    ],
    "temoin": [],                     # octets: portes par les produits
    "produit_contrat": ["nom", "nom_annonce", "nom_attendu_verifie", "schema",
                        "hauteur"],
    "produit_temoin": ["sha256_octets", "taille"],
    # Champs que la comparaison ne peut pas couvrir par nature: explications
    # recopies d'un champ deja compare, ou constantes declarees. Chacun doit se
    # JUSTIFIER: un justificatif vide est une faute.
    "non_compare": {
        "type": 'discriminant: la branche "conversion" le consomme',
        "note_octets": "explication; ce qu'elle explique (octets) est compare",
        "octets_messages_stdout": "longueur du texte compare en entier",
        "octets_messages_stderr": "longueur du texte compare en entier",
        "sha256_messages_stdout_brut": "temoin: rendu par messages_portables",
        "sha256_messages_stderr_brut": "temoin: rendu par messages_portables",
        "chemin_canonicalise": ("explication, presente quand messages_portables "
                                "est faux"),
        "erreur_attendue": "motif: compare sous motif_contrat",
    },
    "produit_non_compare": {
        "note": "explication de l'origine du nom attendu",
        "octets_contrat": "constante declaree par le manifesteur",
        "signature_contrat": "constante declaree par le manifesteur",
    },
}

# Certains champs ne sont ecrits que dans un cas precis. Les declarer par un
# PREDICAT (pas par une phrase) rend l'optionnalite VERIFIABLEE: un champ absent
# ALORS QUE son absence est admise par la regle: c'est le PREDICAT d'absence
# admise, pas celui de presence. Un champ absent alors que sa regle dit qu'il
# devrait exister est une faute et fait echouer la comparaison. Sans ca, la
# disparition de `motif_contrat` sur un cas `RIEN` (le motif obligatoire d'un
# « rien ») passerait inapercue, comme la disparition de la signature de
# `PANIQUE`.
ABSENCE_ADMISE = {
    "motif_contrat": (
        lambda v: v.get("contrat") not in ("RIEN", "PANIQUE"),
        "un contrat qui promet des produits n'a pas de « rien » a justifier"),
    "erreur": (
        lambda v: v.get("contrat") != "PANIQUE",
        "une signature d'erreur n'existe que pour une panique"),
    "messages_stdout": (
        lambda v: v.get("octets_messages_stdout", 0) == 0,
        "le script n'a rien ecrit sur stdout: aucun texte a consigner"),
    "messages_stderr": (
        lambda v: v.get("octets_messages_stderr", 0) == 0,
        "le script n'a rien ecrit sur stderr: aucun texte a consigner"),
    "autres_fichiers": (
        lambda v: True,
        "le repertoire de travail peut ne rien laisser d'autre qu'au produit"),
    "produits": (
        lambda v: v.get("contrat") in ("RIEN", "PANIQUE"),
        "un contrat qui ne promet aucun produit n'a rien a signer"),
}


def _plat(v, champs):
    """Valeurs normalisees de ces champs: une liste triee, un dict en JSON trie."""
    r = []
    for c in champs:
        x = v.get(c)
        r.append(json.dumps(x, sort_keys=True)
                 if isinstance(x, (dict, list)) else x)
    return tuple(r)


def controler_couverture(entries):
    """Refuse de comparer une conversion dont un champ serait IGNORE en silence,
    et refuse qu'on compare un champ que le manifeste ne fournit PAS."""
    souci = []
    # `produits` est le seul champ NESTE: il est couvert par les listes
    # `produit_*`, pas par un nom plat.
    attendu = (set(CONVERSION["contrat"]) | set(CONVERSION["temoin"])
               | {"produits"})
    for k, v in entries.items():
        if v.get("type") != "conversion":
            continue
        for c in sorted(attendu - set(v)):
            if c in ABSENCE_ADMISE:
                ok, why = ABSENCE_ADMISE[c]
                if not ok(v):
                    souci.append(
                        "%s: champ %r ABSENT alors que son absence n'est pas "
                        "admise (%s) [contrat=%r, octets stdout=%s stderr=%s]"
                        % (k, c, why, v.get("contrat"),
                           v.get("octets_messages_stdout"),
                           v.get("octets_messages_stderr")))
                continue
            souci.append("%s: champ attendu %r ABSENT du manifeste "
                         "(nom invente ou champ supprime)" % (k, c))
        for c in sorted(set(v) - attendu - set(CONVERSION["non_compare"])):
            souci.append("%s: champ %r jamais compare" % (k, c))
        for p in (v.get("produits") or []):
            pu = (set(CONVERSION["produit_contrat"])
                  | set(CONVERSION["produit_temoin"]))
            for c in sorted(pu - set(p)):
                souci.append("%s: champ de produit %r ABSENT" % (k, c))
            for c in sorted(set(p) - pu - set(CONVERSION["produit_non_compare"])):
                souci.append("%s: champ de produit %r jamais compare" % (k, c))
    for c, j in CONVERSION["non_compare"].items():
        if not j:
            souci.append("champ non compare %r sans justificatif" % c)
    for c, j in CONVERSION["produit_non_compare"].items():
        if not j:
            souci.append("champ de produit non compare %r sans justificatif" % c)
    return souci


def contrat(v):
    """Identite de CONTENU d'un cas, independante de l'ordre des lignes."""
    if v.get("type") == "texte":
        return ("texte", v.get("sha256_stdout"), v.get("sha256_stderr"),
                v.get("code_sortie"))
    if v.get("type") == "conversion":
        return (("conversion",) + _plat(v, CONVERSION["contrat"])
                + tuple(sorted(_plat(p, CONVERSION["produit_contrat"])
                               for p in (v.get("produits") or []))))
    if "sha256_multiset" in v:
        return ("json_multiset", v["sha256_multiset"], v.get("rows"))
    if "sha256" in v:
        return ("json", v["sha256"], v.get("rows"))
    if "erreur" in v:
        return ("erreur", v["erreur"].get("empreinte"), v.get("code_sortie"))
    if "note" in v:
        return ("vide", hashlib.sha256(
            v["note"].encode()).hexdigest()[:32], 0)
    return ("inconnu", None)


def brut(v):
    if v.get("type") == "texte":
        return (v.get("sha256_stdout_brut"), v.get("sha256_stderr_brut"))
    if v.get("type") == "conversion":
        # Les OCTETS des produits, comme temoin: differer entre deux editions
        # n'est pas un changement de comportement si le contrat au-dessus tient.
        return tuple(sorted(_plat(p, ["nom"] + CONVERSION["produit_temoin"])
                            for p in (v.get("produits") or [])))
    return (v.get("sha256"), None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("ancienne")
    ap.add_argument("nouvelle")
    ap.add_argument("--json", default="", help="rapport JSON ecrit a ce chemin")
    # Un cas AJOUTE elargit la portee 1:1 de la reference : ce n'est pas un non-
    # evenement. Le declarer (comme `--nouvelle-chaine` decline l'absence de
    # devanciere) empeche qu'un cas ajoute PAR ERREUR, ou un cas dont la cle a
    # change, se lise comme une edition propre.
    ap.add_argument("--attendu-ajoutes", type=int, default=None,
                    help="nombre de cas ajoutes attendu (promotion: explicite)")
    a = ap.parse_args()

    old = json.load(open(a.ancienne, encoding="utf-8"))
    new = json.load(open(a.nouvelle, encoding="utf-8"))
    oc = {k: v for k, v in old.items() if not k.startswith("_")}
    nc = {k: v for k, v in new.items() if not k.startswith("_")}

    ajoutes = sorted(set(nc) - set(oc))
    retires = sorted(set(oc) - set(nc))
    modif, identiques, seul_brut = [], 0, []
    # AVANT de comparer: verifier que la comparaison ne passe RIEN du contrat de
    # conversion sous silence. Un outil qui compare une partie des champs sans le
    # dire est un faux vert.
    non_couverts = (controler_couverture(oc) + controler_couverture(nc))
    for k in sorted(set(oc) & set(nc)):
        if contrat(oc[k]) == contrat(nc[k]):
            identiques += 1
            if brut(oc[k]) != brut(nc[k]):
                seul_brut.append(k)
        else:
            modif.append({"cle": k, "avant": contrat(oc[k]),
                          "apres": contrat(nc[k]),
                          "avant_brut": brut(oc[k]), "apres_brut": brut(nc[k])})

    meta = {}
    for m in ("_entrees", "_sources", "_provenance", "_regles"):
        meta[m] = ("identique" if old.get(m) == new.get(m) else "MODIFIEE")

    rpt = {
        "ancienne": {"sha256": sha_file(a.ancienne),
                     "cas": len(oc),
                     "provenance": old.get("_provenance", {})},
        "nouvelle": {"sha256": sha_file(a.nouvelle),
                     "cas": len(nc),
                     "provenance": new.get("_provenance", {})},
        "regle": ("comparaison de MULTISET canonique (et des octets neutralises "
                  "pour le texte) : l'ordre des lignes compte pas"),
        "cas_communs_identiques": identiques,
        "cas_ajoutes": ajoutes,
        "cas_retires": retires,
        "cas_modifies": modif,
        "identiques_mais_brut_different": seul_brut,
        "meta": meta,
        "champs_de_conversion_non_couverts": non_couverts,
    }
    if a.json:
        json.dump(rpt, open(a.json, "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)

    print("ancienne: %s  %d cas  commit %s"
          % (sha_file(a.ancienne)[:12], len(oc),
             str(old.get("_provenance", {}).get("commit_depot", "?"))[:12]))
    print("nouvelle: %s  %d cas  commit %s"
          % (sha_file(a.nouvelle)[:12], len(nc),
             str(new.get("_provenance", {}).get("commit_depot", "?"))[:12]))
    print("communs identiques (multiset/octets neutralises): %d" % identiques)
    print("ajoutes: %d   retires: %d   MODIFIES: %d"
          % (len(ajoutes), len(retires), len(modif)))
    if non_couverts:
        print("ERREUR: des champs de CONVERSION ne sont compares par personne:")
        for s in non_couverts[:20]:
            print("   %s" % s)
        print("   Ajouter le champ a CHAMPS_CONTRAT_CONVERSION/CHAMPS_PRODUIT_* "
              "ou a la liste des champs volontairement non compares.")
    for m in modif[:40]:
        print("   %s\n      avant %s\n      apres %s"
              % (m["cle"], m["avant"], m["apres"]))
    if seul_brut:
        print("identiques mais octets BRUTS differents: %d"
              " (chemin de travail different, attendu)" % len(seul_brut))
        for k in seul_brut[:10]:
            print("   %s" % k)
    for m, s in meta.items():
        print("  meta %-12s %s" % (m, s))
    if retires:
        print("ATTENTION: %d cas ont DISPARU. Une reference qui perd des cas "
              "casse la portee 1:1 du portage." % len(retires))
    # `AUCUN CHANGEMENT` ne doit pas vouloir dire « rien n'a bouge » alors qu'un
    # cas est apparu : les ajouts sont un elargissement de la portee 1:1, ils
    # sont declares et comptent dans le verdict.
    ajouts_ok = (a.attendu_ajoutes is None or len(ajoutes) == a.attendu_ajoutes)
    if ajoutes and a.attendu_ajoutes is None:
        print("ATTENTION: %d cas AJOUTES (portee 1:1 elargie). Preciser "
              "--attendu-ajoutes %d pour le declarer." % (len(ajoutes), len(ajoutes)))
    ok = (not modif and not retires and not non_couverts
          and ajouts_ok and not (ajoutes and a.attendu_ajoutes is None))
    # Un cas ajoute declare n'est pas un changement de COMPORTEMENT (rien de ce
    # qui etait mesure n'a bouge) mais il elargit la PORTEE : les deux mots sont
    # distincts et le verdict doit dire lequel. La chaine de ternaires qui
    # rendait ce verdict avait ete ecrite a l'envers et pouvait imprimer
    # « AUCUN CHANGEMENT » pendant que la couverture des champs laissait des
    # champs de conversion compares par personne. Distinguer les quatre etats :
    if modif or retires:
        verdict = "CHANGEMENTS DE COMPORTEMENT"
    elif non_couverts:
        verdict = ("COMPARAISON INCOMPLETE : des champs de conversion ne sont "
                   "comparises par personne, le verdict ne vaut rien")
    elif not ajouts_ok:
        verdict = ("AJOUTS NON DECLARES : %d ajoutes, %d attendus "
                   "(portee 1:1 elargie sans declaration)"
                   % (len(ajoutes), a.attendu_ajoutes))
    elif ajoutes and a.attendu_ajoutes is None:
        verdict = ("AJOUTS NON DECLARES : %d cas ajoutes, %s. Un ajout elargit "
                   "la portee 1:1 : il se declare avec --attendu-ajoutes."
                   % (len(ajoutes), "rien n'etait attendu"))
    elif ajoutes:
        verdict = ("AUCUN CHANGEMENT DE COMPORTEMENT sur %d cas communs, "
                   "portee elargie de %d cas declares" % (identiques, len(ajoutes)))
    else:
        verdict = "AUCUN CHANGEMENT DE COMPORTEMENT"
    print("VERDICT: %s" % verdict)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
