#!/usr/bin/env python3
"""Audite UNE edition de la verite terrain README: la promotion est-elle licite ?

Outil distinct des deux autres, et pour une raison precise :

  * `gen_readme_gt_manifest.py` construit l'edition et refuse d'ecrire gt.json
    s'il detecte une faute. C'est un garde-fou a LA GENERATION.
  * `cmp_readme_gt.py` compare DEUX editions entre elles. C'est un garde-fou a
    la CHAINE.
  * cet auditeur relit le FICHIER PROMOUVABLE, seul, contre le CONTRAT
    D'ACCEPTATION. Une fois `rust-version/tests/readme_gt.json` versionne, plus
    personne ne le regenere : un test Rust le relit. Sans auditeur, un fichier
    promoted dont un champ obligatoire a disparu (editeur, rebase, troncature)
    serait accepte silencieusement.

Le contrat d'acceptation est ECRIE ici, en clair, champ par champ. Chaque faute
est FATALE (retour 1) : la GT n'est pas « meilleure », elle est promouvable ou
ne l'est pas. Les avertissements, eux, sont des faits assumes par le projet
(`messages_portables: false` quand un diagnostic cite un chemin, cas sensible a
la largeur) : ils sont COMPTES et expliques, jamais tus.

Il verifie aussi ce qu'un manifesteur ne peut pas savoir seul : la presence de
L'EXEMPLE LITERAL du README, le nom du produit qu'il annonce, et le fait que la
classification des cas est explicite (aucun cas sans `type`).
"""

import argparse
import json
import re
import hashlib
import os
import sys

TYPES = {"donnees", "texte", "conversion"}
HEX = re.compile(r"\A[0-9a-f]{64}\Z")

# Champs obligatoires d'un cas de conversion, quel que soit son contrat.
CONV_REQUIS = ["type", "commande", "commande_portee", "contrat", "code_sortie",
               "code_script_porte", "source_sur_place",
               "source_verifiee_presente", "octets_messages_stdout",
               "octets_messages_stderr", "sha256_messages_stdout",
               "sha256_messages_stderr", "sha256_messages_stdout_brut",
               "sha256_messages_stderr_brut", "messages_portables",
               "deterministe"]
# Ce que doit porter chaque produit d'une conversion reussie.
PRODUIT_REQUIS = ["nom", "nom_attendu_verifie", "sha256_octets", "taille",
                  "schema", "hauteur", "signature_contrat"]

META_REQUISES = ["_entrees", "_sources", "_provenance", "_edition", "_regles"]

# L'exemple literal du README, verifie nom pour nom. Un harness qui ne
# reproduirait pas exactement ce que le README ecrit ne documente rien.
EXEMPLES_LITERAUX = [
    # (sous-chaine de cle, contrat attendu, produit attendu)
    ("filter_events", "-e 1,2,61 -s", "kunai.jsonl_1_2_61.parquet"),
]

CHEMINS_INACCEPTABLES = ["/home/", "/root/dev", "Nextcloud", ".jcode"]
# /root/bin est un chemin DOCUMENTE par le README (exemple d'installation), ce
# n'est pas une fuite du lieu de capture : la liste ci-dessus ne le contient pas.

# Les REGLES DE CONVERSION, lues dans le fichier versionne du depot. L'auditeur
# ne fait PAS confiance au manifeste pour la liste des regles : il relit le
# fichier, verifie que le manifeste en cite le bon sha256, et rededuit de la CLE
# de chaque cas la regle qu'il exerce. Une regle affirmee et jamais exercee est
# une affirmation sur le code porte qui n'a jamais ete verifiee ; un cas qui
# exerce une regle absente du fichier est une mesure sans lecture du code porte.
REGLES_CHEMIN = "rust-version/tests/regles_conversion.tsv"
ROLE_SCRIPT = {"to_parquet": "toparquet", "to_flatten_parquet": "flatten",
               "filter_events": "filter"}


def sha_regles(depot):
    import os
    return hashlib.sha256(open(os.path.join(depot, REGLES_CHEMIN), "rb").read()).hexdigest()


def lire_regles(depot):
    """(regles, message_erreur). regles = {role:ext: {verdict, code_porte}}."""
    chemin = os.path.join(depot, REGLES_CHEMIN)
    if not os.path.exists(chemin):
        return None, "fichier de regles introuvable: " + REGLES_CHEMIN
    regles = {}
    for ln, ligne in enumerate(open(chemin, encoding="utf-8"), 1):
        if ligne.startswith("#") or not line_ok(ligne):
            continue
        f = ligne.rstrip("\n").split("\t")
        if f[0] == "role":
            continue
        if len(f) < 3:
            return None, "%s:%d: regle incomplete (%d colonnes)" % (
                REGLES_CHEMIN, ln, len(f))
        if f[2] not in ("produit", "RIEN", "PANIQUE"):
            return None, "%s:%d: verdict inconnu %r" % (REGLES_CHEMIN, ln, f[2])
        if f[2] in ("RIEN", "PANIQUE") and not (f[3] if len(f) > 3 else "").strip():
            return None, ("%s:%d: %s sans code_porte : un « rien » sans "
                          "justification n'est pas une reference"
                          % (REGLES_CHEMIN, ln, f[2]))
        regles[f[0] + ":" + f[1]] = {"verdict": f[2],
                                     "code_porte": f[3] if len(f) > 3 else ""}
    if not regles:
        return None, "aucune regle de conversion dans " + REGLES_CHEMIN
    return regles, None


def line_ok(ligne):
    return bool(ligne.strip())


def cle_regle(key):
    """Cle <role>:<ext> exercee par un cas, déduite de sa CLE.

    Une cle de cas est `<script>@@<sha source>@@<basename>@@<options>`. La
    deduction est volontairement faite ICI, sans relire le journal du harnais :
    l'auditeur doit pouvoir contredire le harnais.
    """
    f = key.split("@@")
    if len(f) < 3 or f[0] not in ROLE_SCRIPT:
        return None
    role, basename, opts = ROLE_SCRIPT[f[0]], f[2], (f[3] if len(f) > 3 else "")
    ext = basename.rsplit(".", 1)[-1] if "." in basename else basename
    if role == "toparquet" and "--output" in opts:
        return role + ":output"
    return role + ":" + ext


def fautes_promotion(manifest, racines_machine=(), depot=None):
    """Retourne (fautes, avertissements, compte) sur un manifeste charg."""
    F, W = [], []

    # --- 0. meta : une GT sans provenance n'est pas auditable ---------------
    for m in META_REQUISES:
        if m not in manifest:
            F.append("meta: cle %s absente (une GT sans provenance complete "
                     "n'est pas verifiable)" % m)
    prov = manifest.get("_provenance") or {}
    for cle in ("nu_version", "plugin_polars", "commit_depot", "harnais",
                "manifesteur", "script_nushell_portes"):
        if not prov.get(cle):
            F.append("provenance: %s absent ou vide" % cle)

    cas = {k: v for k, v in manifest.items() if not k.startswith("_")}
    compte = {"donnees": 0, "texte": 0, "conversion": 0, "sans_type": 0}

    for k, v in cas.items():
        if not isinstance(v, dict):
            F.append("%s: entree non objet" % k)
            continue
        t = v.get("type")
        if t not in TYPES:
            compte["sans_type"] += 1
            F.append("%s: `type` absent ou inconnu (%r) : la classification "
                     "est DECLAREE, jamais devinee" % (k, t))
            continue
        compte[t] += 1

        # --- 1. conversions : la valeur est le FICHIER, pas la stdout -------
        if t == "conversion":
            for champ in CONV_REQUIS:
                if champ not in v:
                    F.append("%s: champ conversion obligatoire absent: %s"
                             % (k, champ))
            if not isinstance(v.get("code_sortie"), int):
                F.append("%s: code_sortie non entier" % k)
            if v.get("code_sortie") != v.get("code_script_porte"):
                F.append("%s: code du cas != code du script porte : un "
                         "garde-fou a masque le script" % k)
            if v.get("source_verifiee_presente") is not True:
                F.append("%s: la source n'est pas posee en place apres la "
                         "conversion" % k)
            for champ in ("sha256_messages_stdout", "sha256_messages_stderr",
                          "sha256_messages_stdout_brut",
                          "sha256_messages_stderr_brut"):
                if champ in v and not HEX.match(str(v[champ])):
                    F.append("%s: %s n'est pas un sha256" % (k, champ))
            if v.get("deterministe") is not True:
                F.append("%s: messages du script porte non reproductibles" % k)
            # Le drapeau n'est pas une opinion : il doit rendre compte des
            # hashes qu'il resume. Un `true` menteur rendrait un contrat
            # non portable pour un contrat portable, et ferait croire a un
            # port Rust qu'un texte de diagnostic dependant du repertoire est
            # reproductible ailleurs.
            brut_couple = ((v.get("sha256_messages_stdout") ==
                            v.get("sha256_messages_stdout_brut")) and
                           (v.get("sha256_messages_stderr") ==
                            v.get("sha256_messages_stderr_brut")))
            if v.get("messages_portables") is not brut_couple:
                F.append("%s: messages_portables=%r alors que les hashes "
                         "neutralises %s les hashes bruts"
                         % (k, v.get("messages_portables"),
                            "coincident avec" if brut_couple else "different de"))
            if v.get("messages_portables") is False:
                if not v.get("chemin_canonicalise"):
                    F.append("%s: messages non portables sans justification "
                             "(le motif doit etre ecrit)" % k)
                else:
                    W.append("%s: messages non portables (diagnostic citant un "
                             "chemin) - contrat = sha neutralise" % k)

            contrat = v.get("contrat")
            produits = v.get("produits")
            if contrat in ("RIEN", "PANIQUE"):
                if produits:
                    F.append("%s: contrat %s avec des produits" % (k, contrat))
                if not v.get("motif_contrat"):
                    F.append("%s: contrat %s sans motif : un « rien » non "
                             "justifie n'est pas une reference" % (k, contrat))
                if contrat == "PANIQUE":
                    if not v.get("erreur"):
                        F.append("%s: contrat PANIQUE sans signature d'erreur"
                                 % k)
                    if not v.get("erreur_attendue"):
                        F.append("%s: contrat PANIQUE sans bug 1:1 nomme" % k)
                    if not v.get("code_sortie"):
                        F.append("%s: contrat PANIQUE avec code_sortie 0 : une "
                                 "panique au code travesti en succes" % k)
                    if not v.get("octets_messages_stderr"):
                        F.append("%s: contrat PANIQUE sans stderr annexe" % k)
            else:
                if not produits:
                    F.append("%s: contrat produit (%s) sans liste de produits"
                             % (k, contrat))
                    continue
                if sorted(str(contrat).split()) != sorted(
                        p.get("nom") or "" for p in produits):
                    F.append("%s: contrat (%s) != produits (%s)"
                             % (k, contrat,
                                " ".join(sorted(p.get("nom") or ""
                                                for p in produits))))
                for p in produits:
                    for champ in PRODUIT_REQUIS:
                        if champ not in p:
                            F.append("%s: produit %r sans champ %s"
                                     % (k, p.get("nom"), champ))
                    if p.get("nom_attendu_verifie") is not True:
                        F.append("%s: produit %r INATTENDU (nom calcule != nom "
                                 "mesure) : le contrat est faux" % (k, p.get("nom")))
                    if p.get("signature_contrat") is not True:
                        F.append("%s: produit %r sans signature structurelle"
                                 % (k, p.get("nom")))
                    if not isinstance(p.get("hauteur"), int):
                        F.append("%s: produit %r sans hauteur entiere"
                                 % (k, p.get("nom")))
                    if not isinstance(p.get("schema"), dict) or not p.get("schema"):
                        F.append("%s: produit %r sans schema" % (k, p.get("nom")))
                    if not HEX.match(str(p.get("sha256_octets"))):
                        F.append("%s: produit %r sans sha256 d'octets"
                                 % (k, p.get("nom")))
                    if not v.get("motif_contrat") and contrat not in (
                            "RIEN", "PANIQUE"):
                        pass  # un contrat produit n'a pas a se justifier

        # --- 2. texte : largeur et reproductibilite -------------------------
        if t == "texte":
            if v.get("deterministe") is not True:
                F.append("%s: cas texte non reproductible au second passage" % k)
            if v.get("largeur_invariante") is False:
                if not v.get("avertissement_largeur"):
                    F.append("%s: rendu sensible a la largeur sans avertissement"
                             % k)
                else:
                    W.append("%s: rendu sensible a la largeur (seule la largeur "
                             "de reference est un contrat)" % k)

        # --- 3. donnees : multiset quand l'ordre n'est pas garanti ----------
        if t == "donnees":
            if "sha256" not in v and "erreur" not in v and "note" not in v:
                F.append("%s: cas donnees sans sha256, sans erreur classee et "
                         "sans note : rien ne le compare" % k)
            if v.get("ordre_non_deterministe") and not v.get("sha256_multiset"):
                F.append("%s: ordre non deterministe sans sha256_multiset : "
                         "l'alea doit etre neutralise, pas le cas supprime" % k)

    # --- 3bis. produits homologues : une GT peut se contredire elle-meme ---
    # Un parquet est definit par ses octets. Si DEUX cas de cette edition
    # produisent des octets IDENTIQUES (même sha256_octets: le cache reellement
    # partage entre `--infer-schema 1000`, `--output`, relance), ils ont forcement
    # le meme schema et la meme hauteur. Ecrire 1331 lignes dans un cas et 999
    # dans l'autre pour les MEMES octets est une contradiction interne : l'une
    # des deux mesures est fausse. Sans ce controle, une hauteur alteree n'importe
    # ou dans une edition passerait pour une reference.
    #
    # La regle porte sur les OCTETS, pas sur le NOM du produit: `--noflat` ecrit
    # aussi `kunai.jsonl.parquet` mais avec un autre schema, et c'est legitime.
    # Croiser par nom produirait un faux positif, et un faux positif dans un
    # auditeur est pire qu'un trou: il apprend a ignorer l'auditeur.
    par_octets = {}
    for k, v in cas.items():
        if not isinstance(v, dict) or v.get("type") != "conversion":
            continue
        for p in v.get("produits") or []:
            if p.get("sha256_octets"):
                par_octets.setdefault(p["sha256_octets"], []).append(
                    (k, p.get("nom"), json.dumps(p.get("schema"), sort_keys=True),
                     p.get("hauteur")))
    for h, lst in par_octets.items():
        if len({(sch, hgt) for _, _, sch, hgt in lst}) > 1:
            F.append("octets identiques (%s..) partagent %s signatures "
                     "differentes: %s"
                     % (h[:10], len({(sch, hgt) for _, _, sch, hgt in lst}),
                        "; ".join("%s/%s h=%s"
                                  % (k.split("@@")[0], nom, hgt)
                                  for k, nom, _, hgt in lst)))

    # Reciprocite avec le registre des entrees lues: un produit dont les octets
    # sont CEUX d'une entree declaree doit porter SA signature. Une entree est
    # signee (schema+hauteur) a la lecture; un cas qui mesurerait autrement sur
    # les memes octets contredit le registre.
    sig_entrees = {}
    for ent, v in (manifest.get("_entrees") or {}).items():
        if v.get("kind") == "parquet" and v.get("signature"):
            sig_entrees[v["sha256"]] = (
                json.dumps(v["signature"].get("schema"), sort_keys=True),
                v["signature"].get("height"), ent)
    for h, lst in par_octets.items():
        if h in sig_entrees:
            sch_ref, hgt_ref, ent = sig_entrees[h]
            for k, nom, sch, hgt in lst:
                if (sch, hgt) != (sch_ref, hgt_ref):
                    F.append("%s: produit %s a des octets identiques a l'entree "
                             "declaree %s mais une signature differente "
                             "(cas h=%s, registre h=%s)"
                             % (k, nom, ent, hgt, hgt_ref))

    # --- 4. classification explicite ---------------------------------------
    if compte["sans_type"]:
        F.append("classification: %d cas sans type explicite"
                 % compte["sans_type"])
    if compte["conversion"] == 0:
        F.append("classification: 0 cas de conversion : les convertisseurs ne "
                 "sont pas modelises (la valeur d'un convertisseur est le "
                 "fichier qu'il ecrit)")

    # --- 5. exemples litteraux du README ----------------------------------
    for role, opt, attendu in EXEMPLES_LITERAUX:
        cles = [k for k in cas if k.startswith(role + "@@") and opt in k]
        if not cles:
            F.append("exemple README: aucun cas %s avec %r" % (role, opt))
            continue
        bons = [k for k in cles
                if any(p.get("nom") == attendu
                       for p in manifest[k].get("produits") or [])]
        if not bons:
            F.append("exemple README: %s avec %r ne produit pas %s (le README "
                     "annonce ce nom)" % (role, opt, attendu))

    # --- 6. fuite de chemin du lieu de capture ----------------------------
    # Balayage RELATIONNEL: un chemin est une fuite s'il est l'un des prefixes
    # declares de la capture, dans les deux sens. Une chaine comme `/root/bin`
    # documentee par le README n'en est pas une.
    racines = set(manifest.get("_racines", ())) | set(racines_machine or ())
    for r in racines:
        if r and r in json.dumps(manifest, ensure_ascii=False):
            F.append("fuite: la racine de capture %r apparait dans le manifeste"
                     % r)
    texte = json.dumps({k: v for k, v in manifest.items() if not k.startswith("_")},
                       ensure_ascii=False)
    for motif in CHEMINS_INACCEPTABLES:
        if motif in texte:
            F.append("fuite: le motif %r (lieu de capture) apparait dans un cas"
                     % motif)

    # --- 6.5 REGLES DE CONVERSION ----------------------------------------
    # L'auditeur relit le fichier versionne des regles de conversion, verifie que
    # le manifeste en cite le sha256 du FICHIER QU IL A LU, puis rededuit des CLES
    # de cas la regle que chacun exerce. Les deux sens du recoupement sont des
    # fautes : une regle affirmee que rien n'exerce, et un cas qui exerce une
    # regle que le code porte n'affirme pas.
    regles, err = lire_regles(depot) if depot else (None, "depot non indique")
    if regles is None:
        F.append("regles: " + err)
    else:
        rc = (manifest.get("_regles") or {}).get("regles_conversion") or {}
        if not rc:
            F.append("regles: _regles.regles_conversion absent : le manifeste ne "
                     "rend pas compte des regles de conversion exercees")
        elif rc.get("fichier") != REGLES_CHEMIN:
            F.append("regles: le manifeste cite %r, le depot contient %s"
                     % (rc.get("fichier"), REGLES_CHEMIN))
        elif rc.get("sha256") != sha_regles(depot):
            F.append("regles: le sha256 cite ne correspond pas au fichier "
                     "versionne : le manifeste a ete produit avec d'autres "
                     "regles que celles du depot")
        for cle in sorted(regles):
            if rc and cle not in (rc.get("affirmees") or []):
                F.append("regles: %s declaree dans le depot mais pas dans le "
                         "manifeste" % cle)
        exercees = {}
        for k in cas:
            cle = cle_regle(k)
            if cle:
                exercees.setdefault(cle, []).append(k)
        for cle in sorted(regles):
            if not exercees.get(cle):
                F.append("regles: %s (%s) n'exercee par AUCUN cas%s"
                         % (cle, regles[cle]["verdict"],
                            (" (le manifeste les decline: %s)"
                             % ", ".join(rc.get("non_exercees") or []))
                            if (rc.get("non_exercees")) else ""))
        for cle in sorted(exercees):
            if cle not in regles:
                F.append("regles: %s exercee par %d cas mais absente du fichier "
                         "de regles : mesure sans lecture du code porte"
                         % (cle, len(exercees[cle])))
                continue
            # Un cas qui exerce une regle doit en tenir le verdict. Le
            # manifesteur le verifie a la capture ; l'auditeur le rev erifie
            # ici, sans relire ses journaux.
            for k in exercees[cle]:
                verdict, obt = regles[cle]["verdict"], cas[k].get("contrat")
                ok = (obt not in (None, "RIEN", "PANIQUE")) if verdict == "produit" \
                     else (obt == verdict)
                if not ok:
                    F.append("regles: %s affirme %s, le cas %s mesure %r"
                             % (cle, verdict, k, obt))
        for cle, reg in sorted(regles.items()):
            if reg["verdict"] in ("RIEN", "PANIQUE") and not reg["code_porte"].strip():
                F.append("regles: %s = %s sans code_porte : un « rien » sans "
                         "justification n'est pas une reference"
                         % (cle, reg["verdict"]))

    # --- 7. chaine d'editions : pas de chaine ouverte douteuse ------------
    ed = manifest.get("_edition") or {}
    if "sha256_precedent" not in ed and not ed.get("chaine_declinee_explicitement"):
        F.append("edition: ni devanciere (`sha256_precedent`) ni declaration "
                 "explicite d'ouverture de chaine : l'edition ne peut pas "
                 "pretendre etre comparee")
    if "sha256_precedent" in ed and not HEX.match(str(ed["sha256_precedent"])):
        F.append("edition: sha256_precedent n'est pas un sha256")

    # --- 8. sources contractuelles ----------------------------------------
    srcs = manifest.get("_sources") or {}
    if not srcs:
        F.append("sources: aucune source contractuelle consignee")
    for p, s in srcs.items():
        if not HEX.match(str(s.get("sha256"))):
            F.append("sources: %s sans sha256" % p)
        # la taille est recopiee telle quelle du registre versionne: texte ou
        # entier, mais elle doit etre une quantit&eacute;, pas un tiret.
        if not str(s.get("taille", "")).isdigit():
            F.append("sources: %s sans taille" % p)
        if s.get("verifie_sur_disque") is not True:
            F.append("sources: %s non reverifie sur les octets lus ici" % p)
    entrees = manifest.get("_entrees") or {}
    if not entrees:
        F.append("entrees: aucune entree lue consignee")
    for h in entrees:
        # une cle d'entree est `<sha256 de la source>/<basename lu>`
        if not re.match(r"\A[0-9a-f]{64}/[^/]+\Z", h):
            F.append("entrees: %s n'est pas de la forme <sha256>/<fichier>" % h)

    return F, W, compte


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("gt", help="gt.json (ou readme_gt.json) a auditer")
    ap.add_argument("--racine", action="append", default=[],
                    help="racine du lieu de capture a refuser (repetable)")
    ap.add_argument("--attendu", type=int, default=None,
                    help="nombre total de cas attendu (promotion: fixe)")
    ap.add_argument("--min-conversions", type=int, default=1,
                    help="nombre minimal de cas de conversion")

    # Le depot se devine depuis l'endroit ou vit l'auditeur, mais il reste
    # ecrasable : un audit d'une GT d'archive doit pouvoir relire LES REGLES DE
    # CETTE ARCHIVE, pas celles de la tete du depot.
    ap.add_argument("--depot", default=os.path.dirname(os.path.dirname(
                        os.path.dirname(os.path.abspath(__file__)))),
                    help="racine du depot dont on relit le fichier de regles")
    a = ap.parse_args()

    manifest = json.load(open(a.gt, encoding="utf-8"))
    F, W, compte = fautes_promotion(manifest, a.racine, a.depot)

    cas_total = sum(1 for k in manifest if not k.startswith("_"))
    if a.attendu is not None and cas_total != a.attendu:
        F.append("nombre de cas: %d != %d attendu" % (cas_total, a.attendu))
    if compte["conversion"] < a.min_conversions:
        F.append("conversions: %d < %d attendu"
                 % (compte["conversion"], a.min_conversions))

    print("audit: %s" % a.gt)
    print("  cas: %d   donnees=%d texte=%d conversion=%d"
          % (cas_total, compte["donnees"], compte["texte"], compte["conversion"]))
    conv = [k for k, v in manifest.items()
            if isinstance(v, dict) and v.get("type") == "conversion"]
    for c in ("RIEN", "PANIQUE"):
        sel = [k for k in conv if manifest[k].get("contrat") == c]
        print("  contrats %s: %d%s" % (c, len(sel),
                                       "" if not sel else
                                       "  (" + "; ".join(k[:60] for k in sel) + ")"))
    prods = sum(len(manifest[k].get("produits") or []) for k in conv)
    print("  produits signes: %d (schema+hauteur+sha256+taille)" % prods)
    print("  avertissements assumes: %d" % len(W))
    for w in W:
        print("     %s" % w)
    if F:
        print("FAUTES (%d):" % len(F))
        for f in F:
            print("   - %s" % f)
        print("PROMOTION REFUSEE")
        return 1
    print("contrat d'acceptation satisfait")
    return 0


if __name__ == "__main__":
    sys.exit(main())
