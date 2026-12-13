#!/usr/bin/env bash
# gen_readme_gt.sh — régénère la vérité terrain NUSHELL de la surface README.
#
# Le README initial de nukunai documente une surface grand public qui ne se
# réduit pas au moteur de détection : `kunai_queries.nu` (19 sous-commandes),
# `kunai_events_analysis.nu`, `kunai_filter_events.nu`, `kunai_to_parquet.nu`,
# `kunai_to_flatten_parquet.nu`, `kunai_print_events_table.nu`. Ce script
# capture la sortie de ces outils Nushell pour que les tests Rust comparent
# leurs propres sorties à cette référence, pas à un compteur décrété.
#
# Usage :
#   tests/gen_readme_gt.sh                                # GT dans le scratch
#   tests/gen_readme_gt.sh --ecrire tests/readme_gt.json  # + manifeste git
#   tests/gen_readme_gt.sh --out DIR                      # GT ailleurs
#
# PIÈGES CONSTANTS (constatés à l'usage, ne pas les « corriger » au hasard) :
#  1. NE PAS utiliser `nu -n` : `-n` désactive les plugins, donc `polars` est
#     introuvable et toute la surface échoue en « Command `polars` not found ».
#  2. `$env.FILE_PWD` est ABSENT sous `nu -c "source kunai_queries.nu; ..."`.
#     Si `ensure_parquet` devait convertir (cache absent, corrompu, ou PLUS
#     VIEUX que la source), il évalue `$env.FILE_PWD | path join
#     kunai_to_parquet.nu` et meurt sur « Cannot find column FILE_PWD » après
#     avoir SUPPRIMÉ le parquet (rm -f). D'où :
#       a. les sources sont copiées SANS préserver les horodatages (`cp -a`
#          ferait du cache du dépôt un fichier plus vieux que sa source :
#          c'était la cause exacte de la perte de
#          sources/fa0defda…/kunai.jsonl.parquet) ;
#       b. le cache convergent de chaque source non-parquet est pré-généré
#          (lancement en tant que SCRIPT, donc FILE_PWD défini) puis TOUCHÉ :
#          il est ainsi strictement plus récent que sa source ;
#       c. un garde-fou vérifie avant les requêtes que tout cache est présent,
#          a un pied `PAR1` et un mtime >= celui de sa source.
#     Aucun cas ne doit donc contenir « FILE_PWD » : le manifeste le refuse.
#  3. Une sortie vide est légitime (« ✗ no ... ») : on consigne le TEXTE du
#     message (clé note), jamais un compteur inventé.
#  4. `kunai_to_flatten_parquet.nu` (script original, non corrigé) casse sur les
#     noms `.gz` à 3 champs : `setFilename` indice `column3` d'un
#     `split column '.'` qui n'en produit que 3 (« kunai.jsonl.gz »). Ce n'est
#     PAS une defaillance du harnais mais un CONTRAT `PANIQUE` : le code reel du
#     script est conserve et son bloc de diagnostic est annexe (voir 10).
#  5. Les convertisseurs écrivent PRES DE LA SOURCE (`<stem>_<ids>.parquet`,
#     `<fichier>.parquet`) : ils sont lancés dans un répertoire de travail
#     JETABLE hors dépôt, sinon ils polluent `sources/` et peuvent réécrire un
#     cache que les requêtes sont en train de réutiliser.
#  6. Signer un parquet par `polars into-nu | length` ÉCHOUE sur les colonnes
#     Int128 (« Value not supported in nushell: Int128 »). La signature
#     structurelle passe par le lazy : {schema: (polars open F | polars schema),
#     height: (polars open F | polars shape | get rows.0)}.
#  7. Le nom du parquet filtré vient de `path parse | get stem`, qui ne retire
#     qu'UNE extension : kunai.jsonl.gz -> stem `kunai.jsonl` ->
#     `kunai.jsonl_1_61.parquet`, alors que kunai.jsonl -> `kunai_1_61.parquet`.
#     Le nom est donc CALCULE d'apres cette regle LUE dans le script porte, puis
#     VERIFIE contre le nom que le script annonce lui-meme. Un glob ne vaut rien
#     comme attente : `ls *_1_61.parquet` ne trouve pas
#     `kunai.jsonl_1_2_61.parquet` (l'exemple litteral du README) et ferait
#     passer une reussite pour une erreur.
#  8. CERTAINES SORTIES NE SONT PAS REPRODUCTIBLES EN ORDRE. Les agrégations
#     polars `group-by` + `sort-by [count X] -r [true false]` laissent les
#     ÉGALITÉS de comptage dans l'ordre d'un hash interne : constaté sur
#     `mmap-execs --mprotect --all`, où 3 exécutions des MÊMES octets donnent
#     3 sha différents à nombre de lignes constant. Le harness relance donc
#     chaque cas DEUX FOIS (RUN2=1, défaut) ; si seul l'ordre bouge, le
#     manifeste consigne `ordre_non_deterministe` + `sha256_tri` (multiset).
#     Un désaccord de CONTENU entre les deux passages est une erreur fatale.
#  9. Une erreur Nushell n'est jamais travestie en « sortie vide ». Chaque cas
#     sans payload JSON porte son CODE DE SORTIE. Deux familles d'erreur sont
#     ASSUMÉES comme comportement 1:1 (bug `column3` de `to_flatten_parquet`
#     sur `.gz` ; `iocs` sur un schéma sans colonne `query`) et consignées avec
#     empreinte + colonnes valides. TOUTE AUTRE erreur fait échouer la
#     génération : c'est le harness qu'on corrige, pas la vérité terrain.
# 10. UN CONVERTISSEUR NE REND PAS DES DONNEES, IL REND DES MESSAGES. Sa valeur
#     est le FICHIER qu'il ecrit. Mettre la mesure structurelle dans la stdout du
#     cas produisait l'une des deux fautes classée comme l'autre : un
#     `filter_events -e 1,2,61` REUSSI tombait en « erreur » (son
#     `{schema, height}` lu comme une sortie d'erreur), un `to_flatten_parquet`
#     sur `.jsonl` tombait en « sortie vide legitime » sans signature. D'ou :
#       a. le cas est declare de TYPE `conversion` dans `cases.tsv` (le
#          manifesteur ne DEVINE pas le type a la stdout) ;
#       b. un CONTRAT est DECLARE avant d'executer (`contrat_attendu`) : noms
#          calcules d'apres la regle de nommage du script porte, `RIEN` (entree
#          deja parquet refusee) ou `PANIQUE` (bug `column3`), chacun avec son
#          MOTIF ;
#       c. les messages du script porte sont ANNEXES (`.msg1.out` / `.msg1.err`)
#          et la mesure est un JSON annexe (`.msg1`) : la stdout/stderr du cas
#          sont VIDES PAR CONSTRUCTION, et le manifesteur le VERIFIE ;
#       d. le code reel du script porte est le code du cas : un garde-fou du
#          harnais ne le masque jamais (`porte()` + `exit "$rc"`).
#
# NON FALSIFIABILITE (une GT doit pouvoir etre rejouee ET auditee) :
#  A. REGISTRE DES SOURCES (`tests/readme_gt_sources.tsv`, versionne) : chaque
#     source contractuelle y porte son sha256, sa taille, son blob git (si elle
#     est versionnee) et eventuellement un MIROIR `.gz` versionne dont le
#     decompactage rend exactement ces octets. Le harness verifie ce registre
#     AVANT la premiere capture et le croise avec `git ls-tree HEAD` : une GT ne
#     se construit pas sur des octets qu'on ne peut pas nommer. Indispensable
#     pour `22e4a57a…/kunai.jsonl` (24 Mo, exclu par `logs/` de .gitignore) :
#     sans miroir versionne, son sha256 ne serait verifiable que sur la machine
#     qui l'a generee.
#  B. PROVENANCE (`_provenance`) : version de nushell, version du plugin polars,
#     commit du depot, sha256 des scripts .nu portes, du harness et du
#     manifesteur, horodatage. Une GT sans provenance n'est qu'une collecte de
#     nombres.
#  C. CHAINE D'EDITIONS (`_edition`) : si une GT precedente existe
#     (`readme_gt.prev/gt.json`), le manifeste la hache et compare les MULTISETS
#     cas par cas. Une reference qui change en silence n'est pas une reference.
#  D. COMMANDE DE CHAQUE CAS (`commande`) : l'appel exact, chemins neutralises en
#     `<REPO>`/`<OUT>`. FUITES : le manifeste refuse `/home/`, `/root/`, `FILE_PWD`.
#     CONTRAINTE METHODOLOGIQUE : les erreurs Nushell de type parser/shell citent
#     le CHEMIN DU SCRIPT (`,-[/home/.../kunai_filter_events.nu:34:24]`). Pour que
#     les vraies erreurs d'appel soient capturables sans fuite personnelle, les
#     scripts sont COPIES dans `$OUT/scripts/` et APPELES EN CHEMIN RELATIF. Le
#     nom affiche dans l'aide reste `kunai_queries.nu` (nushell n'affiche que le
#     basename) : l'aide ne change donc pas, mais les diagnostics deviennent
#     `<OUT>/scripts/...`, neutralisables. Sans cela, toute erreur de shell
#     rendrait le manifeste non portable.
#  E. CONTEXTE MACHINE (`contexte.json`, hors depot) : version nushell, plugin
#     polars (nom, version, chemin), version noyau. La sortie du plugin polars
#     depend de sa version : sans ces octets, un chiffre de la GT est
#     ininterpretable. Le manifeste les recopie dans `_provenance`.
#
# Chaque cas est écrit dans raw/NN.out + raw/NN.err (jamais par argv : les
# requêtes `--all` dépassent ARG_MAX). Une seule passe Python à la fin construit
# le manifeste {rows, sha256, json?, note?, keys?} : c'est le module versionné
# tests/gen_readme_gt_manifest.py, que le test Rust doit respecter à l'identique.
# Le sha256 est celui d'une
# forme CANONIQUE (clés triées, séparateurs ","/":"), donc le test Rust doit
# canoniquer sa sortie de la même façon. Un bloc `entrees` consigne le sha256 de
# chaque fichier lu (source ou cache) : le test Rust doit prouver qu'il lit les
# mêmes octets.

set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${JCODE_SCRATCH_DIR:-$HOME/.jcode/scratch}/readme_gt"
WRITE=""
PREV=""
while [ $# -gt 0 ]; do
    case "$1" in
        --ecrire) WRITE="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        --prev) PREV="$2"; shift 2 ;;
        # --smoke : la source la plus SEULE (80 Ko). Valide la plomberie du
        # harnais et du manifesteur en secondes, sans lire les 24 Mo. Un run
        # complet reste requis pour produire une GT complete : --smoke ne produit
        # JAMAIS un manifeste destine a etre versionne (refuse par --ecrire).
        --smoke) SMOKE=1; shift ;;
        # Un cas AJOUTE elargit la portee 1:1 de la reference. Le harnais le
        # transmet au manifesteur, qui refuse tout ajout non declare : une cle
        # qui change d'aspect (source renommee, option reformulee) ne doit pas
        # passer pour un ajout neutre.
        --attendu-ajoutes) ATTENDU_AJOUTES="$2"; shift 2 ;;
        *) echo "option inconnue: $1" >&2; exit 2 ;;
    esac
done

# PROMOTION : les comptes que l'audit doit retrouver se DECLARENT avant de
# capturer, pas au moment d'ecrire. Une capture complete coute des minutes :
# decouvrir a la fin qu'aucun total n'etait assume gaspille le travail et
# encourage a relancer sans reflechir. Exiger ces nombres avant de commencer
# fait de la promotion une decision prise d'avance.
if [ -n "$WRITE" ]; then
    for v in GT_CAS_ATTENDUS GT_CONV_ATTENDUES; do
        if [ -z "${!v:-}" ]; then
            echo "ERREUR: --ecrire exige $v (le total que l'audit doit retrouver)." >&2
            echo "   Une verite terrain versionnee se promote avec des comptes" >&2
            echo "   declares, pas avec un total decouvert a la fin." >&2
            exit 2
        fi
        case "${!v}" in (*[!0-9]*|"") echo "ERREUR: $v doit etre un entier, lu « ${!v} »." >&2; exit 2 ;; esac
    done
    if [ -e "$REPO/rust-version/$WRITE" ]; then
        echo "ERREUR: $REPO/rust-version/$WRITE existe deja." >&2
        echo "   Retirez-le explicitement si le remplacement est voulu." >&2
        exit 4
    fi
fi

HASHES=(15e67237cfda7a9b6cd6d27af76b315c79ad65daeec127f84128904b8c7757dd
        22e4a57ac560ebe1eff8957906589f4dd5934ee555ebcc0f7ba613b07fad2c13
        fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73)
SMOKE="${SMOKE:-}"
if [ -n "$SMOKE" ]; then
    HASHES=(fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73)
fi
# Les 3 formats annoncés par le README : .jsonl.gz, .jsonl brut, .parquet aplati.
EXTS=(kunai.jsonl.gz kunai.jsonl kunai.jsonl.parquet)
REGISTRE="$REPO/rust-version/tests/readme_gt_sources.tsv"

# --- garde-fou 0 : registre des sources contractuelles -----------------------
# AVANT toute capture, chaque source doit avoir exactement les octets que le
# depot declare. Un ecart arrete tout : la verite terrain ne veut plus rien dire.
verif_registre() {
    local n=0 want size depot blob mirror msha mblob p got ann m
    [ -f "$REGISTRE" ] || { echo "GARDE-FOU: registre absent $REGISTRE" >&2; return 1; }
    while IFS=$'\t' read -r want size depot blob mirror msha mblob; do
        case "$want" in ''|\#*) continue ;; esac
        n=$((n + 1))
        p="$REPO/$depot"
        if [ ! -f "$p" ]; then
            echo "GARDE-FOU: source du registre introuvable: $depot" >&2; return 1; fi
        got=$(sha256sum "$p" | cut -d' ' -f1)
        if [ "$got" != "$want" ]; then
            echo "GARDE-FOU: sha256 != contrat pour $depot" >&2
            echo "   attendu $want" >&2; echo "   lu      $got" >&2; return 1; fi
        if [ "$(stat -c%s "$p")" != "$size" ]; then
            echo "GARDE-FOU: taille != contrat pour $depot" >&2; return 1; fi
        if [ "$blob" != "-" ]; then
            ann=$(git -C "$REPO" ls-tree HEAD -- "$depot" | awk '{print $3}')
            if [ "$ann" != "$blob" ]; then
                echo "GARDE-FOU: blob git != contrat pour $depot" >&2
                echo "   contrat $blob   HEAD annonce ${ann:-aucun}" >&2; return 1; fi
        fi
        if [ "$mirror" != "-" ]; then
            # Le miroir doit lui-metre etre nommable : sha256 declare, et blob
            # git des que le miroir est versionne. Autrement il pourrait etre
            # remplace sans trace et le contrat de la source ne prouverait rien.
            if [ "$msha" != "-" ]; then
                m=$(sha256sum "$REPO/$mirror" | cut -d' ' -f1)
                if [ "$m" != "$msha" ]; then
                    echo "GARDE-FOU: sha256 du miroir != contrat pour $mirror" >&2
                    echo "   attendu $msha   lu $m" >&2; return 1; fi
            fi
            if [ "$mblob" != "-" ]; then
                ann=$(git -C "$REPO" ls-tree HEAD -- "$mirror" | awk '{print $3}')
                if [ "$ann" != "$mblob" ]; then
                    echo "GARDE-FOU: blob git du miroir != contrat pour $mirror" >&2
                    echo "   contrat $mblob   HEAD annonce ${ann:-aucun}" >&2; return 1; fi
            fi
            m=$(gzip -dc "$REPO/$mirror" | sha256sum | cut -d' ' -f1)
            if [ "$m" != "$want" ]; then
                echo "GARDE-FOU: le miroir $mirror ne rend pas les octets contractuels" >&2
                echo "   attendu $want   lu $m" >&2; return 1; fi
        fi
    done < "$REGISTRE"
    # Le registre doit decrire EXACTEMENT les sources que le harness va lire.
    local attendu=$(printf '%s\n' "${HASHES[@]}" | sort | tr '\n' ' ')
    local declares=$(grep -v '^#' "$REGISTRE" | cut -f3 | sed 's#^logs/ngsoti/##;s#/[^/]*$##' | sort -u | tr '\n' ' ')
    # En --smoke, le harness ne lit qu'un SOUS-ENSEMBLE : chaque hash doit etre
    # declare, mais le registre peut decrire plus. L'egalite stricte reste
    # exigee en run complet, sans quoi un cas pourrait reposer sur une source
    # que personne n'a declaree.
    if [ -n "$SMOKE" ]; then
        local h
        for h in "${HASHES[@]}"; do
            case " $declares " in
                *" $h "*) : ;;
                *) echo "GARDE-FOU: source lue par le harness mais absente du registre: $h" >&2
                   return 1 ;;
            esac
        done
    elif [ "$attendu" != "$declares" ]; then
        echo "GARDE-FOU: registre et harness en desaccord sur les sources" >&2
        echo "   harness : $attendu" >&2; echo "   registre: $declares" >&2; return 1; fi
    echo "registre: $n source(s) contractuelle(s) verifiee(s) (sha256, taille, git, miroir)"
    return 0
}
verif_registre || exit 3

# La GT du scratch est régénérable, mais on ne la détruit pas en silence :
# l'ancienne édition est déplacée en readme_gt.prev (une seule copie).
if [ -e "$OUT" ]; then
    rm -rf "$OUT.prev"
    mv "$OUT" "$OUT.prev"
fi

# CHAINE D'EDITIONS : une edition qui ne connait pas sa devanciere ne peut pas
# etre auditee. Deux fautes etaient possibles, toutes deux constatées :
#   a. passer `--prev "$OUT/gt.json"` : le `mv` ci-dessus vient de deplacer ce
#      fichier en `$OUT.prev/gt.json`, donc le manifesteur ne le trouve plus et
#      la chaine s'ouvre en silence ;
#   b. ne rien passer du tout : la comparaison d'editions devient optionnelle.
# Le harnais donc RESOUT le chainage lui-meme : par defaut, l'edition en place
# avant deplacement devient la devanciere. Un `--prev` explicite dont le chemin
# passe sous `$OUT` est reecrit vers `$OUT.prev`. Un `--prev` explicite
# introuvable est une ERREUR FATALE : mieux vaut s'arreter que produire une GT
# dont on croit, a tort, qu'elle est chainee.
if [ -n "$PREV" ]; then
    case "$PREV" in
        "$OUT"/*) PREV="${PREV/#$OUT\//$OUT.prev\/}" ;;
    esac
    if [ ! -f "$PREV" ]; then
        echo "ERREUR: --prev pointe sur un fichier inexistant: $PREV" >&2
        echo "   Sans devanciere lisible, l'edition ne peut pas etre comparee:" >&2
        echo "   la chaine d'editions est une preuve, pas une option." >&2
        exit 3
    fi
elif [ -f "$OUT.prev/gt.json" ]; then
    PREV="$OUT.prev/gt.json"
    echo "chainage: edition devanciere = $(basename "$(dirname "$PREV")")/gt.json"
fi
# Pas de devanciere trouvable: la chaine s'ouvre reellement. Le manifesteur
# l'exige en DECLARATION explicite (`--nouvelle-chaine`) : une edition qui
# croit etre comparee alors qu'elle ne l'est pas est une fausse preuve.
AJOUTESARR=()
if [ -n "${ATTENDU_AJOUTES:-}" ]; then
    AJOUTESARR=(--attendu-ajoutes "$ATTENDU_AJOUTES")
fi
NOUVELLEARR=()
if [ -z "$PREV" ]; then
    NOUVELLEARR=(--nouvelle-chaine)
    echo "chainage: aucune devanciere trouvable => chaine OUVERTE explicitement"
fi
mkdir -p "$OUT/sources" "$OUT/raw" "$OUT/work" "$OUT/tpl" "$OUT/manifest"
NGS="$REPO/logs/ngsoti"
SRC="$OUT/sources"
# --- scripts portes en copie locale, appeles en CHEMIN RELATIF ---------------
# Voir bloc D : les diagnostics nushell citent le chemin du script. En gardant
# la copie sous `$OUT/scripts/` et en appellant `scripts/kunai_*.nu` depuis un
# workdir, le chemin rendu est `<OUT>/scripts/...` : neutralisable, sans
# fragment personnel. L'aide, elle, n'affiche que le basename : inchangee.
mkdir -p "$OUT/scripts"
cp "$REPO"/kunai_queries.nu "$REPO"/kunai_to_parquet.nu \
   "$REPO"/kunai_to_flatten_parquet.nu "$REPO"/kunai_events_analysis.nu \
   "$REPO"/kunai_filter_events.nu "$REPO"/kunai_print_events_table.nu "$OUT/scripts/"
# Le registre est recopie dans le scratch pour que le manifesteur croise les
# memes octets que ceux verifies ici (et pas une version modifiee depuis).
cp "$REGISTRE" "$OUT/manifest/readme_gt_sources.tsv"

# --- contexte machine : indispensable pour interpreter un chiffre ----------------
# `plugin list | get -i 0` n'existe pas en 0.112 (flag `-i` inconnu) : la
# commande doit etre ecrite avec `where` + `to json --raw`, sinon la sonde rend
# une ERREUR parser et la provenance serait un texte d'erreur.
{
  printf 'nu_version\t%s\n' "$(nu --version)"
  printf 'nu_plugin_polars\t%s\n' \
    "$(nu -c "plugin list | where name == polars | to json --raw" 2>/dev/null | tr -d '\n')"
  printf 'noyau\t%s\n' "$(uname -sr)"
  printf 'hote\t%s\n' "$(hostname -s 2>/dev/null || echo inconnu)"
} >"$OUT/contexte.json"
# grep ne connait pas \t: la verification passe par awk sur le deuxieme champ.
if ! awk -F'\t' '$1=="nu_plugin_polars" && $2 ~ /^\[/ {f=1} END{exit !f}' \
        "$OUT/contexte.json"; then
    # Pas de backticks ici: ils seraient une substitution de commande.
    echo "GARDE-FOU: plugin polars introuvable dans la liste des plugins" >&2
    echo "   (le harnais ne doit jamais lancer nushell avec -n: sans plugin," >&2
    echo "    aucune des requetes portees ne fonctionne, voir pige 1)" >&2
    exit 3
fi
echo "contexte: nushell $(nu --version), plugin polars $(sed -n 's/.*"version":"\([^"]*\)".*/\1/p' "$OUT/contexte.json" | head -1)"

FILES=()
for h in "${HASHES[@]}"; do
    mkdir -p "$SRC/$h"
    for n in "${EXTS[@]}"; do
        [ -f "$NGS/$h/$n" ] || continue
        # PAS de -a : l'horodatage de copie doit être celui de MAINTENANT, sinon
        # le cache du dépôt se retrouve plus vieux que sa source (piège 2.a).
        cp "$NGS/$h/$n" "$SRC/$h/$n"
        FILES+=("$SRC/$h/$n")
    done
done

# --- chemin de cache convergent (règle ensure_parquet / default_output) ------
# kunai.jsonl.gz -> kunai.jsonl.parquet ; kunai.jsonl -> kunai.jsonl.parquet
cache_of() {
    local f="$1"
    if [[ "${f##*.}" == "gz" ]]; then echo "${f%.gz}.parquet"; else echo "$f.parquet"; fi
}

# --- étape 1 : garantir le cache parquet de chaque source non-parquet --------
for f in "${FILES[@]}"; do
    [ "${f##*.}" = "parquet" ] && continue
    tgt=$(cache_of "$f")
    if [ ! -f "$tgt" ]; then
        timeout 900 nu "$REPO/kunai_to_parquet.nu" "$f" --output "$tgt" --infer-schema 200000 \
            >>"$OUT/log_convert.txt" 2>&1 || echo "ECHEC pré-conversion $f" >&2
    fi
    # mtime strictement plus récent que la source -> ensure_parquet réutilise.
    touch "$tgt"
done

# --- garde-fou : tout cache doit être présent, assaini, récent ---------------
guard=0
for f in "${FILES[@]}"; do
    [ "${f##*.}" = "parquet" ] && continue
    tgt=$(cache_of "$f")
    if [ ! -f "$tgt" ]; then
        echo "GARDE-FOU: cache absent $tgt (ensure_parquet convertirait -> FILE_PWD)" >&2
        guard=1; continue
    fi
    if [ "$(/usr/bin/tail -c 4 "$tgt")" != "PAR1" ]; then
        echo "GARDE-FOU: pied PAR1 absent pour $tgt" >&2; guard=1
    fi
    if [ "$tgt" -ot "$f" ]; then
        echo "GARDE-FOU: cache plus vieux que la source: $tgt" >&2; guard=1
    fi
done
[ "$guard" = 0 ] || { echo "ARRÊT: caches non conformes." >&2; exit 3; }

CASES="$OUT/cases.tsv"   # fichier_raw \t cle
: >"$CASES"

# run <cle> <sortie_raw> <commande...> : capture stdout/stderr séparément.
run() {
    local key="$1" raw="$2"; shift 2
    local n="$raw"
    # La commande EXACTE est consignee (chemins neutralises) : le manifeste
    # l'enregistre, donc un lecteur sait ce que le port Rust doit reproduire.
    printf '%q ' "$@" | sed "s#$REPO#<REPO>#g; s#$OUT#<OUT>#g" >"$OUT/raw/$n.cmdline"
    # PRE : commande optionnelle remise a l'etat INITIAL avant CHAQUE passage
    # (les convertisseurs laissent des parquet dans le workdir : sans remise a
    # zero, le 2e passage ne mesurerait plus le meme point de depart).
    if [ -n "${PRE:-}" ]; then eval "$PRE"; fi
    { "$@"; } >"$OUT/raw/$n.out" 2>"$OUT/raw/$n.err"
    echo "$?" >"$OUT/raw/$n.code"
    # ANNEXE (mesure) : les gabarits de conversion ecrivent leur MESURE
    # structurelle et les messages du script dans des fichiers annexes, pas sur
    # la stdout du cas. Chaque passage doit garder SA mesure : le 1er passage
    # est deplace en `.mesure1`/`.msg1.*`, le 2e passera en `.mesure2`/`.msg2.*`.
    # Sans ce deplacement, le second passage ecraserait la mesure du premier et
    # la preuve de reproductibilite porterait sur le MEME fichier.
    mv -f "$OUT/raw/$n.msg" "$OUT/raw/$n.msg1" 2>/dev/null
    mv -f "$OUT/raw/$n.msg.out" "$OUT/raw/$n.msg1.out" 2>/dev/null
    mv -f "$OUT/raw/$n.msg.err" "$OUT/raw/$n.msg1.err" 2>/dev/null
    # RUN2=1 (defaut pour les requetes/agregats) : MEMME cas lance DEUX FOIS.
    # C'est la preuve que la reference est reproductible ; le manifeste compare
    # les deux passages et consigne un sha TRIE quand seul l'ordre bouge.
    if [ "${RUN2:-1}" = 1 ]; then
        if [ -n "${PRE:-}" ]; then eval "$PRE"; fi
        { "$@"; } >"$OUT/raw/$n.out2" 2>"$OUT/raw/$n.err2"
        echo "$?" >"$OUT/raw/$n.code2"
        mv -f "$OUT/raw/$n.msg" "$OUT/raw/$n.msg2" 2>/dev/null
        mv -f "$OUT/raw/$n.msg.out" "$OUT/raw/$n.msg2.out" 2>/dev/null
        mv -f "$OUT/raw/$n.msg.err" "$OUT/raw/$n.msg2.err" 2>/dev/null
    fi
    # Le TYPE du cas est ecrit dans cases.tsv : le manifesteur ne doit pas
    # DEVINER si une sortie est une donnee ou la trace d une conversion.
    if [ -n "${CONV:-}" ]; then
        printf '%s\t%s\tconversion\n' "$raw" "$key" >>"$CASES"
    else
        printf '%s\t%s\n' "$raw" "$key" >>"$CASES"
    fi
}

# conv_run <cle> <raw> <commande...> : cas de CONVERSION. La sortie utile est
# une MESURE ANNEXEE (voir lib.sh) : le type consigne est `conversion`, jamais
# `donnees`.
conv_run() { CONV=1; run "$@"; CONV=""; }

# --- gabarits de cas de conversion (lancés dans un workdir jetable) ----------
cat >"$OUT/tpl/lib.sh" <<'LIB'
# ===========================================================================
# AIDES DES CAS DE CONVERSION
# ===========================================================================
# UN CONVERTISSEUR NE REND PAS DES DONNEES, IL REND DES MESSAGES. Sa sortie
# utile est le FICHIER qu'il ecrit. Melanger les deux dans la stdout du cas
# produisait l'une des deux fautes :
#   * la mesure structurelle (nom, schema, hauteur) passait pour un payload de
#     donnees kunai -> FAUX cas `donnees` ;
#   * ou la mesure etait annexe et le cas, a stdout vide, tombait en « sortie
#     vide legitime » -> cas PRIVE de signature, ce qui viole le contrat « tout
#     fichier lu par un cas est signe ».
# D'ou, par passage, trois fichiers ANNEXES que run() deplace en `.msg1/.msg2` :
#   $ANN      : la MESURE (JSON) des produits du passage
#   $ANN.out  : stdout DU SCRIPT PORTE (ses messages : « converting … »,
#               « parquet saved: … », « save filtered_events in: … »)
#   $ANN.err  : sa stderr (le texte d'une panique 1:1 est une reference)
# La stdout et la stderr DU CAS sont donc vides par construction : le
# manifesteur le VERIFIE au lieu de le supposer. Notre propre diagnostic va dans
# $DIAG, jamais dans la sortie du cas.
DIAG="${DIAG:-/dev/null}"
rc=0; PORTEE=""

json_str() { # <chaine> -> literal JSON ; vide -> null
    [ -z "$1" ] && { printf 'null'; return; }
    printf '"%s"' "$(printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' \
        -e 's/\t/\\t/g')"
}
liste_json() { local s="" n; for n in "$@"; do
    [ -n "$s" ] && s="$s, "; s="$s$(json_str "$n")"; done; printf '%s' "$s"; }

sign_parquet() { # signature structurelle : schema + hauteur, sans into-nu
    nu -c "{schema: (polars open '$1' | polars schema),
            height: (polars open '$1' | polars shape | get rows.0)} | to json --raw"
}

porte() { # lance le script porte, ses messages dans les annexes, rc conserve
    # Les seuls prefixes neutralises sont ceux que le harnais declare (REPO,
    # WORK) : `$OUT` n'est PAS exporte aux gabarits et, sous `set -u`, une
    # reference inexistante fit echouer la commande... et son message d'erreur
    # se deversait dans la stderr DU CAS (95 octets de « variable sans liaison »
    # par cas de conversion). Un bug du harnais ne doit jamais devenir une
    # reference : c'est exactement ce que la regle « stdout/stderr du cas de
    # conversion sont vides » sert a detecter.
    PORTEE=$(printf '%q ' "$@" | sed -e "s#$REPO#<REPO>#g" -e "s#$WORK#<WORK>#g")
    "$@" >"$ANN.out" 2>"$ANN.err"
    rc=$?
}

# Le nom que le script porte ANNONCE dans son propre message, pas un glob : un
# `ls *_1_61.parquet` ne trouvait pas `kunai.jsonl_1_2_61.parquet` (l'exemple
# litteral du README) alors que le script avait reussi. Le caractere initial
# DOIT etre alphanumerique : l'echo du code source par une panique nushell
# contient `+ '.parquet'}` et autoriser `.` produirait un faux nom announce.
annonce_produit() { # <fichiers...> -> premier BASENAME *.parquet rencontre
    local f a=""
    for f in "$@"; do
        [ -f "$f" ] || continue
        a=$(grep -oE '[A-Za-z0-9_][^[:space:]'"'"'"/()]*\.parquet' "$f" \
            2>/dev/null | head -1)
        [ -n "$a" ] && { printf '%s\n' "$a"; return 0; }
    done
    printf '\n'
}

# CE QUI DOIT SORTIR, declare AVANT l'execution. Une mesure qui ne fait que
# decrire ce qu'elle trouve ne peut jamais declarer le cas faux : c'est le
# defaut qui faisait passer un `filter_events -e 1,2,61` REUSSI en « erreur »,
# et un `to_flatten_parquet` sur `.jsonl` en cas sans signature.
#   RIEN    : le script porte ne doit pas produire de parquet.
#   PANIQUE : le script casse lui-meme (bug 1:1 consigne) et ne produit rien.
#   sinon   : noms SEPARES PAR ESPACES, calcules d'apres la regle que le script
#             porte ecrit dans son propre code (LUE, pas inventee) :
#   to_parquet (default_output)    : ne retire QUE `.gz` -> `X.jsonl.gz` et
#                                    `X.jsonl` convergent vers `X.jsonl.parquet`;
#                                    un `.parquet` est refuse (`skipping …`).
#   flatten    (setFilename)       : extension `gz` -> `split column '.'` puis
#                                    `column1 + "_" + column3`, or `kunai.jsonl.gz`
#                                    n'a que column0..column2 : column3 n'existe
#                                    PAS, le script PANIQUE. Sinon `$eventslog
#                                    + ".parquet"` -> `kunai.jsonl.parquet`;
#                                    un `.parquet` est refuse (`skipping …`).
#   filter (save_filtered_parquet) : `path parse | get stem` (UNE seule
#                                    extension retiree) + `_` + ids (virgules ->
#                                    soulignes) + `.parquet`
# REGLES DE CONVERSION : la source unique est le fichier VERSIONNE
# `rust-version/tests/regles_conversion.tsv` (role, ext, verdict, code_porte).
# Rien n'est codé en dur ici : le harnais, le manifesteur et l'auditeur lisent
# le MEME fichier, dont le sha256 est consigne dans `_provenance`. Modifier une
# regle change donc la signature de l'edition, ce qui est voulu : une regle est
# une affirmation sur le code porte.
#
# Partage des roles entre le fichier et le harnais : le fichier dit ce que le
# script porte DECIDE (`produit` / `RIEN` / `PANIQUE`) et POURQUOI ; le harnais
# seul sait CALCULER le nom attendu, parce que la formule de nommage depend des
# arguments de la ligne de commande (`--output`, liste d'evenements).
# `REPO` est exporte par le harnais : la regle vient du MEME fichier versionne
# que lit le manifesteur, jamais d'une copie locale au gabarit.
REGLES_FICHIER="${REGLES_FICHIER:-$REPO/rust-version/tests/regles_conversion.tsv}"
[ -f "$REGLES_FICHIER" ] || { printf 'GARDE-FOU: fichier de regles de conversion introuvable: %s\n' "$REGLES_FICHIER" >&2; exit 2; }
regle_champ() { # <role> <ext> <numero de colonne> -> champ, vide si inconnu
    awk -F'\t' -v r="$1" -v e="$2" -v c="$3" \
        '!/^#/ && $1==r && $2==e {print $c; exit}' "$REGLES_FICHIER"
}

contrat_attendu() { # <basename source> <role> [ids] -> RIEN|PANIQUE|noms...
    local b="$1" role="$2" ids="${3:-}" ext="${1##*.}" verdict
    # --output <FILE> force le nom : la regle du script ne s'applique plus,
    # c'est le nom demande qui devient attendu. La regle lue est alors
    # `role:output`, pas `role:<ext>` : un cas `--output` ne prouve pas la
    # regle de nommage par defaut.
    if [ "$role" = toparquet ] && [ -n "${ATTENDU_OUT:-}" ]; then
        printf '%s\n' "$ATTENDU_OUT"; return
    fi
    verdict=$(regle_champ "$role" "$ext" 3)
    case "$verdict" in
        RIEN|PANIQUE) printf '%s\n' "$verdict"; return ;;
        produit) ;;
        *) printf 'CONTRAT INCONNU\n'; return ;;
    esac
    # Formule de nommage (verdict `produit`) : c'est ce que le script porte
    # ecrit, verifie ensuite contre les produits MESURES.
    case "$role" in
        toparquet) printf '%s\n' "${b%.gz}.parquet" ;;
        flatten)   printf '%s\n' "${b}.parquet" ;;
        filter)
            [ -z "$ids" ] && { printf 'CONTRAT INCONNU\n'; return; }
            printf '%s\n' "${b%.*}_$(printf '%s' "$ids" | tr ',' '_').parquet" ;;
        *) printf 'CONTRAT INCONNU\n' ;;
    esac
}

# Un « rien » sans raison est une mesure abandonnee, pas un resultat : le motif
# vient de la colonne `code_porte` du fichier de regles, pas d'un commentaire.
raison_contrat() { # <role> <ext> -> motif, vide = garde-fou
    regle_champ "$1" "$2" 4
}


# Mesure : TOUT les parquets presents (pas le premier : deux options peuvent
# ecrire cote a cote), SAUF la source que le harnais a deposee lui-meme dans le
# workdir : sans cette exclusion, `to_parquet … kunai.jsonl.parquet` ferait
# compter la SOURCE comme produit. Les AUTRES fichiers restes sont listes : ce
# reste est une preuve (le `.gz` n'a pas ete detruit, le `.unzip.tmp` d'un
# `--eager` a bien ete supprime). Tout est en BASENAMES : un message
# `parquet saved: /chemin/x.parquet` ne doit pas injecter dans une donnee un
# chemin de travail que le manifesteur ne neutralise pas.
emit_produit() { # <workdir> <contrat> ; attendus globaux $ATTENDUS
    local w="$1" contrat="$2" a f prod verif sig json="" n
    declare -A att=()
    for n in ${ATTENDUS:-}; do att["$n"]=1; done
    a=$(annonce_produit "$ANN.out" "$ANN.err")
    for f in "$w"/*.parquet; do
        [ -f "$f" ] || continue
        prod=$(basename "$f")
        [ "$prod" = "$(basename "$SRC")" ] && continue
        verif=null
        if [ -n "${ATTENDUS:-}" ]; then
            if [ -n "${att[$prod]:-}" ]; then verif=true; else verif=false; fi
        fi
        # `nom_attendu_verifie: false` = produit INATTENDU. Le contrat est
        # evalue AUSSI par le manifesteur, qui a la liste des attendus : la
        # mesure reste descriptive, la decision est centralisee et verifiable
        # (le manifesteur compare les deux verdicts et casse s'ils divergent).
        sig=$(sign_parquet "$f") || { printf 'GARDE-FOU: signature impossible pour %s\n' "$f" >>"$DIAG"; return 3; }
        [ -n "$json" ] && json="$json, "
        json="$json{\"nom\": $(json_str "$prod"), \"nom_annonce\": $(json_str "${a:-}"), \"nom_annonce_ou_repli\": $( [ -n "${a:-}" ] && echo true || echo false), \"nom_attendu_verifie\": $verif, \"sha256_octets\": $(json_str "$(sha256sum "$f" | cut -d' ' -f1)"), \"taille\": $(stat -c%s "$f"), $(printf '%s' "$sig" | sed 's/^{\(.*\)}$/\1/')}"
    done
    local autres=""
    for f in "$w"/*; do
        [ -f "$f" ] || continue
        case "${f##*.}" in parquet) continue ;; esac
        [ -n "$autres" ] && autres="$autres, "
        autres="$autres$(json_str "$(basename "$f")")"
    done
    # La source doit être ENCORE LA, lisible, apres la conversion : « les
    # autres_fichiers » ne le prouvait pas pour une entree deja `.parquet` (les
    # parquet sont exclus de ce reste par definition). Une entree detruite par un
    # convertisseur est un comportement 1:1 qui doit être DIT, pas constate en
    # catimini trois champs plus loin.
    local surplace=false
    [ -f "$w/$(basename "$SRC")" ] && surplace=true
    printf '{"contrat": %s, "raison": %s, "attendus": [%s], "commande_portee": %s, "code_porte": %s, "source_sur_place": %s, "source_verifiee_presente": %s, "produits": [%s], "autres_fichiers": [%s]}\n' \
        "$(json_str "$contrat")" "$(json_str "${RAISON:-}")" \
        "$(liste_json ${ATTENDUS:-})" "$(json_str "$PORTEE")" "$rc" \
        "$(json_str "$(basename "$SRC")")" "$surplace" "$json" "$autres" >"$ANN"
    # La mesure doit touJOURS exister et etre lisible : un contrat RIEN ou
    # PANIQUE sans annexe serait une perte de preuve, donc un cas faux.
    [ -s "$ANN" ] || { printf 'GARDE-FOU: mesure vide pour %s\n' "$ANN" >>"$DIAG"; return 3; }
    return 0
}

mesure_conversion() { # <workdir> <role>
    local w="$1" role="$2" contrat ext
    ext="${SRC##*.}"
    # Cle de la REGLE exercee. `--output` court-circuite la regle de nommage du
    # script : la cle devient role:output, pour ne pas faire croire qu'un cas
    # `--output` exerce la regle par defaut.
    local cle="$role:$ext"
    if [ "$role" = toparquet ] && [ -n "${ATTENDU_OUT:-}" ]; then
        cle="toparquet:output"
    fi
    contrat=$(contrat_attendu "$(basename "$SRC")" "$role" "${IDS:-}")
    case "$contrat" in
        "CONTRAT INCONNU")
            printf 'GARDE-FOU: role de conversion inconnu: %s\n' "$role" >>"$DIAG"
            return 2 ;;
        RIEN|PANIQUE)
            printf '%s\t%s\t%s\n' "$cle" "$contrat" "$(basename "$SRC")" >>"$LOG_REGLES"
            RAISON=$(raison_contrat "$role" "$ext")
            if [ -z "$RAISON" ]; then
                printf 'GARDE-FOU: contrat %s sans raison pour %s/%s\n' \
                    "$contrat" "$role" "$(basename "$SRC")" >>"$DIAG"
                return 2
            fi
            export RAISON; ATTENDUS="" ;;
        # `*)` en DERNIER : un case bash essaie ses branches DANS L'ORDRE, donc
        # un `*)` place avant `RIEN|PANIQUE` hameconne les deux contrats et
        # enregistre un faux `produit` pour une entree refusee. C'est exactement
        # ce que le controle de couverture a denonce au premier smoke.
        *)
            # `produit` plutot que la liste des noms : la regle porte sur
            # l'EXISTENCE d'un produit, pas sur son nom (le nom est compare
            # entre contrat et mesure, ailleurs).
            printf '%s\tproduit\t%s\n' "$cle" "$(basename "$SRC")" >>"$LOG_REGLES"
            ATTENDUS="$contrat" ;;
    esac
    export ATTENDUS
    emit_produit "$w" "$contrat"
}

LIB

# filter_events : lit gz/jsonl/parquet DIRECTEMENT (pas de conversion), puis
# enregistre `<stem>_<ids>.parquet`. Ses messages vont dans les annexes.
cat >"$OUT/tpl/filter.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
porte nu "$REPO/kunai_filter_events.nu" "$(basename "$SRC")" $OPTS
# Le CODE REEL du script porte est le code du cas : un garde-fou du harnais ne
# doit jamais le masquer, et une panique 1:1 ne doit jamais devenir un 0.
mesure_conversion "$WORK" filter || exit 3
exit "$rc"
TPL

# to_parquet : règle de nommage par DÉFAUT (preuve de convergence des noms).
cat >"$OUT/tpl/toparquet.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
porte nu "$REPO/kunai_to_parquet.nu" "$(basename "$SRC")" $OPTS
mesure_conversion "$WORK" toparquet || exit 3
exit "$rc"
TPL

# to_flatten_parquet : le `.gz` doit PANIQUER (bug setFilename/column3), le
# `.jsonl` doit ecrire `kunai.jsonl.parquet` (double extension pour un `.gz`
# non gz), le `.parquet` doit etre refuse.
cat >"$OUT/tpl/flatten.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
porte nu "$REPO/kunai_to_flatten_parquet.nu" "$(basename "$SRC")" $OPTS
mesure_conversion "$WORK" flatten || exit 3
exit "$rc"
TPL

# Controle de couverture des REGLES DE CONTRAT, dans les DEUX sens.
#
# Une regle de contrat est une AFFIRMATION sur le script porte : « une entree
# deja parquet est refusee », « un .gz fait paniquer setFilename ». Ecrite et
# jamais exercee par un cas, l'affirmation reste NON VERIFIEE : le contrat RIEN
# de `flatten` etait declare depuis le debut sans qu'aucun cas ne le prenne, et
# l'edition passait quand meme. Inversement, des cas qui exercent une regle
# nulle part affirmee sont une mesure sans lecture du code porte. Les deux sont
# des fautes, comptees ici au lieu d'etre laissees a l'interpretation.
#
# Cle d'une regle : <role>:<extension de l'entree>, `toparquet:output` quand
# `--output` court-circuite la regle de nommage. Valeur : `produit` (la regle
# calcule un nom de parquet), `RIEN` ou `PANIQUE` (elle en declare l'absence).
# `log_regles.txt` (ce qui a ete exerce) et `log_regles_attendues.txt` (ce qui
# est affirme) restent sous $OUT pour qu'on relise l'audit sans rerelire le
# harnais.
# Liste des regles AFFIRMEES, derivee DU FICHIER versionne : ni le harnais ni
# le manifesteur n'en gardent une copie. `LOG_REGLES` est passe aux gabarits,
# qui y consignent ce qu'ils ont reellement exerce.
REGLES_FICHIER="$REPO/rust-version/tests/regles_conversion.tsv"
REGLES_DECLAREES=$(awk -F'\t' '!/^#/ && $1!="role" && NF>=3 {printf "%s:%s=%s ", $1,$2,$3}' "$REGLES_FICHIER")
LOG_REGLES="$OUT/log_regles.txt"
controle_regles() {
    local r cle attendu vu faute=0
    : >"$OUT/log_regles_attendues.txt"
    # `REGLES_DECLAREES` vient du fichier de regles sous la forme
    # `role:ext=verdict` ; le journal d'audit veut DEUX champs tabules.
    # `${r/=/\t}` ne rendrait qu'un `t` litteral : le `\t` n'est pas interprete
    # dans un patron de substitution, c'est printf qui l'imprime.
    for r in ${REGLES_DECLAREES}; do
        printf '%s\t%s\n' "${r%%=*}" "${r##*=}" >>"$OUT/log_regles_attendues.txt"
    done
    # 1) toute regle AFFIRMEE doit etre EXERCEE, et l'exercice doit la confirmer
    # DEUX champs tabules : `IFS='='` laisserait toute la ligne dans `cle` et
    # `attendu` vide, done une comparaison de champs impossible.
    while IFS=$'\t' read -r cle attendu; do
        [ -n "$cle" ] || continue
        vu=$(awk -F'\t' -v k="$cle" -v a="$attendu" '$1==k && $2!=a {c++} END {print c+0}' "$LOG_REGLES")
        if [ "$vu" -gt 0 ]; then
            printf 'ERREUR: la regle declaree %s=%s est contredite par %s cas mesure(s)\n' \
                "$cle" "$attendu" "$vu" >>"$OUT/log_diag.txt"; faute=1
        fi
        if ! awk -F'\t' -v k="$cle" '$1==k {f=1; exit} END {exit !f}' "$LOG_REGLES"; then
            # --smoke ne LIT qu'UNE source sur trois : il ne peut donc pas
            # exercer les regles des deux autres formats. Ce n'est pas une
            # faute, c'est le perimetre assume du mode. Le harnais le DIT, et
            # `gen_readme_gt_manifest.py` recoit le drapeau pour ne pas exiger
            # la couverture complete d'une edition de toute facon non versionnable
            # (--write refuse --smoke). En run complet, c'est une faute.
            if [ -n "$SMOKE" ]; then
                printf 'AVERTISSEMENT (--smoke): regle %s=%s non exercee ici \
(perimetre reduit, pas une edition versionnable)\n' "$cle" "$attendu" \
                    >>"$OUT/log_diag.txt"
                continue
            fi
            printf "ERREUR: la regle declaree %s=%s n'est exercee par AUCUN cas: " \
                "$cle" "$attendu" >>"$OUT/log_diag.txt"
            printf 'affirmation sur le code porte jamais verifiee\n' >>"$OUT/log_diag.txt"
            faute=1
        fi
    done <"$OUT/log_regles_attendues.txt"
    # 2) toute regle EXERCEE doit etre AFFIRMEE
    while IFS= read -r ligne; do
        # `log_regles.txt` a TROIS champs tabules : `<role>:<ext>`,
        # `<verdict>`, `<basename de la source>`. L'`awk` ci-dessous ne garde
        # que le premier, donc `$ligne` EST la cle. En `IFS='='` on aurait
        # compare `flatten:gz=PANIQUE` a une regle `flatten:gz` : toute regle
        # exercee aurait ete declaree non declaree.
        cle="$ligne"
        if ! awk -F'\t' -v k="$cle" '$1==k {f=1; exit} END {exit !f}' \
                "$OUT/log_regles_attendues.txt"; then
            printf 'ERREUR: des cas exercent une regle non declaree: %s ' "$cle" >>"$OUT/log_diag.txt"
            printf '(mesure sans lecture du code porte)\n' >>"$OUT/log_diag.txt"; faute=1
        fi
    done < <(awk -F'\t' '{print $1}' "$LOG_REGLES" | sort -u)
    [ "$faute" = 0 ] || return 1
    echo "regles de contrat: $(wc -l <"$OUT/log_regles_attendues.txt") affirmees, \
$(awk -F'\t' '{print $1}' "$LOG_REGLES" | sort -u | wc -l) exercees, toutes recoupees"
}

workdir_for() { # $1 = slug unique -> workdir contenant une copie de la source
    local w="$OUT/work/$1"
    rm -rf "$w"; mkdir -p "$w"; cp "$2" "$w/"
    echo "$w"
}
# PRE_WORK <workdir> <source> : chaine a mettre dans PRE pour que le 2e passage
# parte des MEMES octets que le 1er (le convertisseur a pu ecrire a cote).
PRE_WORK() { printf "rm -rf '%s'; mkdir -p '%s'; cp '%s' '%s/'" "$1" "$1" "$2" "$1"; }
env_case() { # <template> <workdir> <source> <opts> <raw>
    # <ids> <attendu_out> sont des PARAMETRES, pas des variables d'environnement
    # exportees : une affectation placee devant un appel de fonction bash reste
    # visible APRES l'appel, donc un `IDS=…` deplaceur contaminerait le cas
    # suivant avec le nom d'un precedent.
    # $ANN designe le TRIPLETT d annexes de MESURE (mesure + stdout + stderr du
    # script porte). <attendu_out> force le nom attendu quand l'option --output
    # l'impose ; <ids> sert a la regle de nommage de filter_events. Le
    # diagnostic du harnais va dans $DIAG : il ne doit jamais souiller la
    # stdout/stderr du cas, qui doivent rester vides par construction.
    LIB="$OUT/tpl/lib.sh" REPO="$REPO" WORK="$2" SRC="$3" OPTS="$4" \
    ANN="$OUT/raw/$5.msg" DIAG="$OUT/log_diag.txt" LOG_REGLES="$LOG_REGLES" \
    IDS="${6:-}" ATTENDU_OUT="${7:-}" \
    bash "$OUT/tpl/$1.sh"
}

# --- cas de requête : nom + options (couvre --top, --all, --filter, --public,
# --skip-benign, --suspicious, --mprotect : toutes les variantes du README) ----
QUERIES=(
    "events|"
    "dns|--top 5"
    "dns|--all"
    "command-lines|--top 5"
    "command-lines|--all"
    "exes|--top 5"
    "exes|--all"
    "connect-ips|--top 5"
    "connect-ips|--public --all"
    "connect-ports|--all"
    "dst-ports|--top 5"
    "dst-ports|--all"
    "network|"
    "network|--filter ssh"
    "network|--filter curl"
    "file-creates|--top 5"
    "file-creates|--skip-benign --all"
    "file-extensions|--all"
    "kill-targets|--all"
    "prctl-options|--top 5"
    "file-renames|--all"
    "file-unlinks|--top 5"
    "mmap-execs|--top 5"
    "mmap-execs|--suspicious --all"
    "mmap-execs|--mprotect --all"
    "bpf-progs|--all"
    "send-ports|--all"
    "send-ips|--top 5"
    "send-ips|--public --all"
    "iocs|--top 10"
    "iocs|--public --all"
)

i=0
# --- kunai_queries.nu : les 19 sous-commandes -------------------------------
for f in "${FILES[@]}"; do
    [ -f "$f" ] || { echo "source manquante: $f" >&2; continue; }
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    for qc in "${QUERIES[@]}"; do
        q="${qc%%|*}"; opts="${qc#*|}"
        i=$((i + 1))
        run "query/$q@@$d@@$b@@$opts" "q$i" \
            nu -c "source $REPO/kunai_queries.nu; main $q $f $opts | to json --raw"
    done
done

# --- kunai_events_analysis.nu : compteurs par type d'événement --------------
i=0
for f in "${FILES[@]}"; do
    i=$((i + 1))
    run "events_analysis@@$(basename "$(dirname "$f")")@@$(basename "$f")" "a$i" \
        nu -c "source $REPO/kunai_events_analysis.nu; main $f | to json --raw"
done

# --- kunai_filter_events.nu -e <ids> -s : parquet filtré (nom + schéma + hauteur)
# Le script ecrit `<stem>_<ids>.parquet` dans le dossier COURANT (stem = UNE
# seule extension retiree) : execution dans un workdir jetable. Le nom n'est
# pas decouvert par un glob, il est CALCULE d'apres la regle du script porte et
# VERIFIE contre ce que le script annonce lui-meme.
i=0
for f in "${FILES[@]}"; do
    i=$((i + 1))
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    w=$(workdir_for "f$i" "$f")
    # le convertisseur ecrit dans le workdir : le 2e passage doit repartir de la
    # source seule, sinon il relirait le parquet qu'il vient de produire.
    PRE="$(PRE_WORK "$w" "$f")"
    conv_run "filter_events@@$d@@$b@@-e 1,61 -s" "f$i" \
        env_case filter "$w" "$f" "-e 1,61 -s" "f$i" "1,61"
done
PRE=""

# --- kunai_to_parquet.nu : nommage de sortie CONVERGENT (README §Conversions)
# kunai.jsonl.gz -> kunai.jsonl.parquet et kunai.jsonl -> kunai.jsonl.parquet
# (règle : on ne retire que `.gz`). Le nom par défaut est laissé au script :
# c'est lui qu'on consigne, pas un nom imposé par --output.
i=0
for f in "${FILES[@]}"; do
    [ "${f##*.}" = "parquet" ] && continue
    i=$((i + 1))
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    w=$(workdir_for "p$i" "$f")
    PRE="$(PRE_WORK "$w" "$f")"
    conv_run "to_parquet@@$d@@$b" "p$i" env_case toparquet "$w" "$f" "" "p$i"
done
PRE=""

# Variantes d'options documentées par le README (--noflat, --eager) sur le plus
# petit gz : le --eager décompresse en fichier temporaire NON destructif.
SMALL="$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.gz"
if [ -f "$SMALL" ]; then
    w=$(workdir_for "pflat" "$SMALL")
    PRE="$(PRE_WORK "$w" "$SMALL")"
    conv_run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--noflat" \
        "pnf" env_case toparquet "$w" "$SMALL" "--noflat" "pnf"
    w=$(workdir_for "peager" "$SMALL")
    PRE="$(PRE_WORK "$w" "$SMALL")"
    conv_run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--eager" \
        "pea" env_case toparquet "$w" "$SMALL" "--eager" "pea"
    # Source déjà parquet : le script doit refuser (« skipping parquet file … »).
    w=$(workdir_for "ppq" "$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet")
    PRE="$(PRE_WORK "$w" \
        "$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet")"
    conv_run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.parquet" \
        "ppq" env_case toparquet "$w" \
        "$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet" \
        "" "ppq"
fi
PRE=""

# --- kunai_to_flatten_parquet.nu : aplatissement complet -------------------
i=0
for f in "${FILES[@]}"; do
    [ "${f##*.}" = "parquet" ] && continue
    i=$((i + 1))
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    w=$(workdir_for "t$i" "$f")
    PRE="$(PRE_WORK "$w" "$f")"
    conv_run "to_flatten_parquet@@$d@@$b" "t$i" env_case flatten "$w" "$f" "" "t$i"
done
PRE=""

# Entree DEJA parquet : `kunai_to_flatten_parquet.nu` la refuse, comme
# `to_parquet`. La regle `RIEN:flatten:parquet` etait ECRITE dans
# `contrat_attendu` sans jamais etre EXECUTEE : une regle de contrat que aucun
# cas n'exerce est une affirmation non verifiee, et l'auditeur de promotion
# (audit_readme_gt.py) ne peut rien controler sur un chemin jamais pris.
if [ -f "$SMALL" ]; then
    PQ="$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet"
    w=$(workdir_for "tfpq" "$PQ")
    PRE="$(PRE_WORK "$w" "$PQ")"
    conv_run "to_flatten_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.parquet" \
        "tfpq" env_case flatten "$w" "$PQ" "" "tfpq"
    PRE=""
fi

# --- kunai_print_events_table.nu : table officielle id -> nom --------------
run "events_table@@kunai config --list-events" "tab" \
    nu -c "source $REPO/kunai_print_events_table.nu; main | to json --raw"

# ===========================================================================
# SURFACE README AU SENS LITERAL : ce que le README MONTRE a l'ecran.
# ===========================================================================
# Les cas ci-dessus signent des payloads JSON (`| to json --raw`) : ils figent
# les DONNEES. Mais le README, lui, montre des TABLES et des MESSAGES. Un port
# Rust qui rendrait les bonnes donnees dans un format different ne reproduirait
# pas la surface documentee. Ces cas capturent donc la SORTIE BRUTE (stdout et
# stderr separement, code de sortie), sans canonisation :
#
#   * chaque cas texte est lance a TROIS LARGEURS (COLUMNS 40/80/120). Le rendu
#     polars `table` SENSIBLE a la largeur est ainsi MESURE, pas suppose : si les
#     octets bougent, le manifeste enregistre `largeur_invariante: false` et le
#   cas n'est pas un contrat de rendu, seulement un temoin a largeur 80.
#   * un second passage a la largeur de reference (80) prouve la
#     reproductibilite des octets. Pour les cas qui CONVERTISSENT (le 1er
#     passage cree le cache, le 2e le reutilise : le message `converting`
#     disparaitrait), le workdir est RECRE avant chaque passage (`PRE`).
#   * les scripts sont appeles depuis `$OUT/scripts` : les diagnostics shell
#     citent des chemins `<OUT>/scripts/...` neutralisables (bloc D).
tcase() { # <cle> <raw> <workdir> <commande...> ; PRE optionnel
    local key="$1" raw="$2" wd="$3"; shift 3
    local c
    printf '%q ' "$@" | sed "s#$REPO#<REPO>#g; s#$OUT#<OUT>#g" >"$OUT/raw/$raw.cmdline"
    for c in 40 80 120; do
        [ -n "${PRE:-}" ] && eval "$PRE"
        ( cd "${wd:-$OUT}"; COLUMNS=$c "$@" ) \
            >"$OUT/raw/$raw.$c.out" 2>"$OUT/raw/$raw.$c.err"
        echo "$?" >"$OUT/raw/$raw.$c.code"
    done
    [ -n "${PRE:-}" ] && eval "$PRE"
    ( cd "${wd:-$OUT}"; COLUMNS=80 "$@" ) >"$OUT/raw/$raw.ref.out" 2>"$OUT/raw/$raw.ref.err"
    echo "$?" >"$OUT/raw/$raw.ref.code"
    printf '%s\t%s\ttexte\n' "$raw" "$key" >>"$CASES"
}
S="$OUT/scripts"
twd() { # <raw> <source ou vide> -> workdir jetable du cas texte
    local w="$OUT/work/x_$1"
    rm -rf "$w"; mkdir -p "$w"
    [ -n "$2" ] && cp "$2" "$w/"
    echo "$w"
}
SMALLQ="$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73"

# --- aides : le README renvoie a `<query> --help` et a `help` ---------------
# Toutes les aides sont des cas TEXTE : leur contrat est l'octet. En mode JSON
# elles n'ont pas de payload et se reduiraient a une `note` geante de 5 Ko.
tcase "readme/help@@scripts" "rh_t" "$(twd rh_t '')" nu "$S/kunai_queries.nu" help
tcase "readme/help@@scripts --help" "rh_h" "$(twd rh_h '')" nu "$S/kunai_queries.nu" --help
tcase "readme/help@@scripts -h" "rh_hh" "$(twd rh_hh '')" nu "$S/kunai_queries.nu" -h
for q in dns network mmap-execs file-creates; do
    tcase "readme/aide_query@@$q --help" "aq_$q" "$(twd "aq_$q" '')" \
        nu "$S/kunai_queries.nu" "$q" --help
done
for f in kunai_queries kunai_to_parquet kunai_to_flatten_parquet \
         kunai_events_analysis kunai_filter_events kunai_print_events_table; do
    tcase "readme/aide_script@@$f.nu --help" "as_$f" "$(twd "as_$f" '')" \
        nu "$S/$f.nu" --help
done

# --- erreurs d'appel documentables : le README promet un comportement -------
# Elles sont capturées COMME COMPORTEMENT (code + texte), jamais corrigees.
tcase "readme/erreur@@queries sans argument" "e_narg" "$(twd e_narg '')" \
    nu "$S/kunai_queries.nu"
tcase "readme/erreur@@queries sous-commande inconnue" "e_unk" "$(twd e_unk '')" \
    nu "$S/kunai_queries.nu" queryzzzz
tcase "readme/erreur@@queries option inconnue" "e_woff" "$(twd e_woff '')" \
    nu "$S/kunai_queries.nu" dns --nimportequoi
tcase "readme/erreur@@queries --top sans valeur" "e_top" \
    "$(twd e_top "$SMALLQ/kunai.jsonl.gz")" \
    nu "$S/kunai_queries.nu" dns kunai.jsonl.gz --top
tcase "readme/erreur@@queries sans fichier" "e_nf" "$(twd e_nf '')" \
    nu "$S/kunai_queries.nu" dns
tcase "readme/erreur@@queries fichier introuvable" "e_nfp" "$(twd e_nfp '')" \
    nu "$S/kunai_queries.nu" dns inexistant_zz.jsonl
tcase "readme/erreur@@queries extension ignoree" "e_ext" \
    "$(twd e_ext "$SMALLQ/kunai.jsonl.gz")" bash -c \
    'cp kunai.jsonl.gz kunai.zz; nu "$0" dns kunai.zz' "$S/kunai_queries.nu"
tcase "readme/erreur@@surplus positionnel" "e_sup" \
    "$(twd e_sup "$SMALLQ/kunai.jsonl.gz")" \
    nu "$S/kunai_queries.nu" dns dns kunai.jsonl.gz
tcase "readme/erreur@@to_parquet sans argument" "e_pnarg" "$(twd e_pnarg '')" \
    nu "$S/kunai_to_parquet.nu"
for pair in "kunai_to_parquet" "kunai_to_flatten_parquet" "kunai_events_analysis" \
            "kunai_filter_events"; do
    tcase "readme/erreur@@$pair.nu fichier absent" "e_abs_$pair" \
        "$(twd "e_abs_$pair" '')" nu "$S/$pair.nu" absent_zz.jsonl
done
tcase "readme/erreur@@filter_events -e non numerique" "e_eid" \
    "$(twd e_eid "$SMALLQ/kunai.jsonl.gz")" \
    nu "$S/kunai_filter_events.nu" kunai.jsonl.gz -e abc -s
tcase "readme/erreur@@to_parquet entree vide" "e_empty" \
    "$(twd e_empty '')" bash -c ': > empty.jsonl; nu "$0" empty.jsonl' \
    "$S/kunai_to_parquet.nu"

# --- rendu d une table et d un « aucun resultat » : ce que voit l utilisateur
PRE="$(PRE_WORK "$(twd t_nm '')" "$SMALLQ/kunai.jsonl.gz")"
tcase "readme/rendu@@network --filter sans correspondance" "t_nm" \
    "$OUT/work/x_t_nm" nu "$S/kunai_queries.nu" network kunai.jsonl.gz \
    --filter zzzzz_nocorr
PRE=""
PRE="$(PRE_WORK "$(twd t_file '')" "$SMALLQ/kunai.jsonl.gz")"
tcase "readme/rendu@@fichier seul (table par defaut)" "t_file" "$OUT/work/x_t_file" \
    nu "$S/kunai_queries.nu" kunai.jsonl.gz
PRE=""
tcase "readme/rendu@@print_events_table" "t_tab" "$(twd t_tab '')" \
    nu "$S/kunai_print_events_table.nu"

# --- variantes d options announcees par le README, non couvertes -------------
# `-e 1,2,61` est L EXEMPLE du README (section filter kunai events) : il doit
# etre consigne tel quel, pas seulement le -e 1,61 utilise ailleurs.
i=0
for f in "${FILES[@]}"; do
    [ "${f##*.}" = "parquet" ] && continue
    i=$((i + 1))
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    w=$(workdir_for "fe$i" "$f")
    PRE="$(PRE_WORK "$w" "$f")"
    conv_run "filter_events@@$d@@$b@@-e 1,2,61 -s" "fe$i" \
        env_case filter "$w" "$f" "-e 1,2,61 -s" "fe$i" "1,2,61"
done
PRE=""
if [ -f "$SMALLQ/kunai.jsonl.gz" ]; then
    # --infer-schema <N> : annonce dans le README et dans toutes les aides.
    w=$(workdir_for "pinf" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    conv_run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--infer-schema 1000" \
        "pinf" env_case toparquet "$w" "$SMALLQ/kunai.jsonl.gz" \
        "--infer-schema 1000" "pinf"
    # --output <FILE> : le README documente un nom exact force.
    w=$(workdir_for "pout" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    conv_run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--output cible.parquet" \
        "pout" env_case toparquet "$w" "$SMALLQ/kunai.jsonl.gz" \
        "--output cible.parquet" "pout" "" "cible.parquet"
    # --lazy : option de compat announcee par les aides, no-op assume.
    w=$(workdir_for "feiz" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    conv_run "filter_events@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--lazy -e 1,61 -s" \
        "feiz" env_case filter "$w" "$SMALLQ/kunai.jsonl.gz" "--lazy -e 1,61 -s" \
        "feiz" "1,61"
    w=$(workdir_for "eaiz" "$SMALLQ/kunai.jsonl.gz")
    run "events_analysis@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--lazy" \
        "eaiz" nu -c "source $REPO/kunai_events_analysis.nu; main $w/kunai.jsonl.gz --lazy | to json --raw"
fi
PRE=""

# --- construction du manifeste ---------------------------------------------
#
# Signature STRUCTURELLE de CHAQUE fichier lu (source et cache) : schema +
# hauteur. C'est ce que le test Rust doit egaler pour prouver qu'il lit les
# MEMES donnees. Le sha des OCTETS n'est exible que pour les SOURCES : un
# parquet de cache est regenere a chaque run (le convertisseur n'est pas
# garantit bit-a-bit stable), son sha n'est donc pas une reference.
rm -f "$OUT/sigs.tsv"
# On signe TOUT ce qui est sous $SRC, pas seulement `${FILES[@]}` : la
# pre-conversion ecrit le cache `$SRC/<hash>/kunai.jsonl.parquet` que le
# repertoire NGS ne contient pas toujours (en --smoke, `fa0defda/` n'a que son
# .gz). Parcourir le repertoire plutot que la liste evite qu'un fichier lu par
# un cas se retrouve sans signature.
mapfile -t A_SIGNER < <(find "$SRC" -type f | sort)
for f in "${A_SIGNER[@]}"; do
    # Meme ouverture que les outils portes : `polars open` pour un parquet,
    # `polars open -t ndjson --infer-schema N` pour .gz/.jsonl (le type 'gz'
    # n'existe pas : « Unsupported type gz »).
    case "$f" in
        *.parquet) opener="polars open '$f'" ;;
        *)         opener="polars open -t ndjson --infer-schema 200000 '$f'" ;;
    esac
    sig=$(nu -c "{schema: ($opener | polars schema),
                   height: ($opener | polars shape | get rows.0)} | to json --raw" 2>"$OUT/raw/sig.err")
    if [ -z "$sig" ]; then
        echo "GARDE-FOU: signature impossible pour $f" >&2
        head -3 "$OUT/raw/sig.err" >&2; exit 3
    fi
    printf '%s\t%s\n' "${f#$SRC/}" "$sig" >>"$OUT/sigs.tsv"
done

# La couverture des regles de contrat est verifiee AVANT de manifester : une
# regle affirmee mais jamais exercee, ou exercee sans etre affirmee, rend
# l'edition non auditable. Le manifesteur refait le controle de son cote a partir
# de la cle <role>:<ext> de chaque commande : le blocage ne depend donc pas d'un
# seul fichier de trace que le harnais pourrait mal remplir.
controle_regles || { echo "ERREUR: couverture des regles de contrat insuffisante (voir $OUT/log_diag.txt)" >&2; exit 6; }

# Le depot est passe explicitement : quand --out designe un repertoire hors
# depot, le manifesteur ne peut pas le deviner en remontant depuis $OUT, et il
# lui faut le registre, `git rev-parse HEAD` et les sha256 des outils portes.
# `${PREV:+...}` non protège ferait éclater un chemin à espaces : un tableau.
PREVARR=()
[ -n "$PREV" ] && PREVARR=(--prev "$PREV")
# --smoke ne lit qu'UNE source sur trois : il ne peut pas exercer les regles des
# autres formats. Le drapeau le DECLINE explicitement aupres du manifesteur, qui
# le consigne dans `_regles.regles_conversion.non_exercees`. Un run complet ne
# l'utilise jamais : chez lui, une regle non exercee est une faute bloquante.
GT_REPO="$REPO" python3 "$REPO/rust-version/tests/gen_readme_gt_manifest.py" "$OUT" \
    "${PREVARR[@]}" "${NOUVELLEARR[@]}" "${AJOUTESARR[@]}" \
    ${SMOKE:+--perimetre-reduit}
rc=$?
echo "manifeste: $OUT/gt.json"
[ $rc -eq 0 ] || exit 1

if [ -n "$WRITE" ]; then
    if [ -n "$SMOKE" ]; then
        echo "REFUS: --smoke ne produit pas une verite terrain versionnable" >&2
        echo "(une source sur trois seulement: la moitie des cas manquerait)." >&2
        exit 5
    fi
    # PROMOTION = AUDIT. Sans cette porte, `--ecrire` deposait un manifeste
    # versionne sans que personne n'ait verifie les invariants d'auditerie :
    # la classification declaree, les signatures de produit, la couverture des
    # regles de conversion, l'absence de fuite, le chainage. Le harnais passe
    # ses PROPRE racines au controle de fuite (il les connait, il ne les ecrit
    # pas dans le depot) et exige les comptes DECLARES : un total de cas qui
    # bouge est une decision, pas une surprise.
    python3 "$REPO/rust-version/tests/audit_readme_gt.py" "$OUT/gt.json" \
        --depot "$REPO" \
        --attendu "${GT_CAS_ATTENDUS:?promotion: exiger GT_CAS_ATTENDUS=<total de cas>}" \
        --min-conversions "${GT_CONV_ATTENDUES:?promotion: exiger GT_CONV_ATTENDUES=<cas de conversion>}" \
        --racine "$REPO" --racine "$OUT" --racine "${JCODE_SCRATCH_DIR:-$HOME/.jcode/scratch}"
    if [ $? -ne 0 ]; then
        echo "REFUS: l'audit de promotion a echoue; rien n'est versionne." >&2
        exit 6
    fi
    dest="$REPO/rust-version/$WRITE"
    if [ -e "$dest" ]; then
        echo "REFUS: $dest existe deja (ne jamais ecraser une verite terrain)." >&2
        echo "Supprime-le explicitement si le remplacement est voulu." >&2
        exit 4
    fi
    mkdir -p "$(dirname "$dest")"
    cp "$OUT/gt.json" "$dest"
    echo "manifeste versionne: rust-version/$WRITE"
fi
