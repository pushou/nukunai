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
#     `split column '.'` qui n'en produit que 3 (« kunai.jsonl.gz »). Le cas est
#     CAPTURE AVEC SON MESSAGE d'erreur : c'est le comportement 1:1 à reproduire.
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
#     Le harness découvre donc le nom produit par glob et l'enregistre.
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
        *) echo "option inconnue: $1" >&2; exit 2 ;;
    esac
done

HASHES=(15e67237cfda7a9b6cd6d27af76b315c79ad65daeec127f84128904b8c7757dd
        22e4a57ac560ebe1eff8957906589f4dd5934ee555ebcc0f7ba613b07fad2c13
        fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73)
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
    if [ "$attendu" != "$declares" ]; then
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
if ! grep -q '^nu_plugin_polars\t\[' "$OUT/contexte.json"; then
    echo "GARDE-FOU: plugin polars introuvable (`nu -n` est interdit, voir pige 1)" >&2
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
    # RUN2=1 (defaut pour les requetes/agregats) : MEMME cas lance DEUX FOIS.
    # C'est la preuve que la reference est reproductible ; le manifeste compare
    # les deux passages et consigne un sha TRIE quand seul l'ordre bouge.
    if [ "${RUN2:-1}" = 1 ]; then
        if [ -n "${PRE:-}" ]; then eval "$PRE"; fi
        { "$@"; } >"$OUT/raw/$n.out2" 2>"$OUT/raw/$n.err2"
        echo "$?" >"$OUT/raw/$n.code2"
    fi
    printf '%s\t%s\n' "$raw" "$key" >>"$CASES"
}

# --- gabarits de cas de conversion (lancés dans un workdir jetable) ----------
cat >"$OUT/tpl/lib.sh" <<'LIB'
sign_parquet() { # signature structurelle : schéma + hauteur, sans into-nu
    nu -c "{schema: (polars open '$1' | polars schema),
            height: (polars open '$1' | polars shape | get rows.0)} | to json --raw"
}
LIB

# filter_events : émit {produit, schema, height} ; le nom réel est découvert.
cat >"$OUT/tpl/filter.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
nu "$REPO/kunai_filter_events.nu" "$(basename "$SRC")" $OPTS >"$CMDLOG" 2>&1
f=$(ls "$WORK"/*_1_61.parquet 2>/dev/null | head -1)
if [ -z "$f" ]; then
    cat "$CMDLOG"
    exit 1
fi
echo "{\"produit\": \"$(basename "$f")\", $(sign_parquet "$f" | sed 's/^{//')"
TPL

# to_parquet : règle de nommage par DÉFAUT (preuve de convergence des noms).
cat >"$OUT/tpl/toparquet.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
nu "$REPO/kunai_to_parquet.nu" "$(basename "$SRC")" $OPTS >"$CMDLOG" 2>&1
f=$(ls "$WORK"/*.parquet 2>/dev/null | head -1)
if [ -z "$f" ]; then
    echo "AUCUN PARQUET (voir .cmd)" >&2
    exit 1
fi
echo "{\"produit\": \"$(basename "$f")\", $(sign_parquet "$f" | sed 's/^{//')"
TPL

# to_flatten_parquet : le `.gz` doit casser (bug setFilename/column3).
cat >"$OUT/tpl/flatten.sh" <<'TPL'
set -uo pipefail
. "$LIB"
cd "$WORK"
nu "$REPO/kunai_to_flatten_parquet.nu" "$(basename "$SRC")" $OPTS >"$CMDLOG" 2>&1
f=$(ls "$WORK"/*.parquet 2>/dev/null | head -1)
if [ -z "$f" ]; then
    echo "AUCUN PARQUET (voir .cmd)" >&2
    exit 1
fi
echo "{\"produit\": \"$(basename "$f")\", $(sign_parquet "$f" | sed 's/^{//')"
TPL

workdir_for() { # $1 = slug unique -> workdir contenant une copie de la source
    local w="$OUT/work/$1"
    rm -rf "$w"; mkdir -p "$w"; cp "$2" "$w/"
    echo "$w"
}
# PRE_WORK <workdir> <source> : chaine a mettre dans PRE pour que le 2e passage
# parte des MEMES octets que le 1er (le convertisseur a pu ecrire a cote).
PRE_WORK() { printf "rm -rf '%s'; mkdir -p '%s'; cp '%s' '%s/'" "$1" "$1" "$2" "$1"; }
env_case() { # <template> <workdir> <source> <opts> <raw>
    LIB="$OUT/tpl/lib.sh" REPO="$REPO" WORK="$2" SRC="$3" OPTS="$4" \
    CMDLOG="$OUT/raw/$5.cmd" bash "$OUT/tpl/$1.sh"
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
# Le script écrit <stem>_<ids>.parquet dans le dossier COURANT (stem = une seule
# extension retirée) : exécution dans un workdir jetable, nom découvert par glob.
i=0
for f in "${FILES[@]}"; do
    i=$((i + 1))
    d=$(basename "$(dirname "$f")"); b=$(basename "$f")
    w=$(workdir_for "f$i" "$f")
    # le convertisseur ecrit dans le workdir : le 2e passage doit repartir de la
    # source seule, sinon il relirait le parquet qu'il vient de produire.
    PRE="$(PRE_WORK "$w" "$f")"
    run "filter_events@@$d@@$b@@-e 1,61 -s" "f$i" \
        env_case filter "$w" "$f" "-e 1,61 -s" "f$i"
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
    run "to_parquet@@$d@@$b" "p$i" env_case toparquet "$w" "$f" "" "p$i"
done
PRE=""

# Variantes d'options documentées par le README (--noflat, --eager) sur le plus
# petit gz : le --eager décompresse en fichier temporaire NON destructif.
SMALL="$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.gz"
if [ -f "$SMALL" ]; then
    w=$(workdir_for "pflat" "$SMALL")
    PRE="$(PRE_WORK "$w" "$SMALL")"
    run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--noflat" \
        "pnf" env_case toparquet "$w" "$SMALL" "--noflat" "pnf"
    w=$(workdir_for "peager" "$SMALL")
    PRE="$(PRE_WORK "$w" "$SMALL")"
    run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--eager" \
        "pea" env_case toparquet "$w" "$SMALL" "--eager" "pea"
    # Source déjà parquet : le script doit refuser (« skipping parquet file … »).
    w=$(workdir_for "ppq" "$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet")
    PRE="$(PRE_WORK "$w" \
        "$SRC/fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73/kunai.jsonl.parquet")"
    run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.parquet" \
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
    run "to_flatten_parquet@@$d@@$b" "t$i" env_case flatten "$w" "$f" "" "t$i"
done
PRE=""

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
    run "filter_events@@$d@@$b@@-e 1,2,61 -s" "fe$i" \
        env_case filter "$w" "$f" "-e 1,2,61 -s" "fe$i"
done
PRE=""
if [ -f "$SMALLQ/kunai.jsonl.gz" ]; then
    # --infer-schema <N> : annonce dans le README et dans toutes les aides.
    w=$(workdir_for "pinf" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--infer-schema 1000" \
        "pinf" env_case toparquet "$w" "$SMALLQ/kunai.jsonl.gz" \
        "--infer-schema 1000" "pinf"
    # --output <FILE> : le README documente un nom exact force.
    w=$(workdir_for "pout" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    run "to_parquet@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--output cible.parquet" \
        "pout" env_case toparquet "$w" "$SMALLQ/kunai.jsonl.gz" \
        "--output cible.parquet" "pout"
    # --lazy : option de compat announcee par les aides, no-op assume.
    w=$(workdir_for "feiz" "$SMALLQ/kunai.jsonl.gz")
    PRE="$(PRE_WORK "$w" "$SMALLQ/kunai.jsonl.gz")"
    run "filter_events@@fa0defdabd9fd43fe2ef1ec33574ea1af1290bd3d763fdb2bed443f2bd996d73@@kunai.jsonl.gz@@--lazy -e 1,61 -s" \
        "feiz" env_case filter "$w" "$SMALLQ/kunai.jsonl.gz" "--lazy -e 1,61 -s" "feiz"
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
for f in "${FILES[@]}"; do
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

# Le depot est passe explicitement : quand --out designe un repertoire hors
# depot, le manifesteur ne peut pas le deviner en remontant depuis $OUT, et il
# lui faut le registre, `git rev-parse HEAD` et les sha256 des outils portes.
# `${PREV:+...}` non protège ferait éclater un chemin à espaces : un tableau.
PREVARR=()
[ -n "$PREV" ] && PREVARR=(--prev "$PREV")
GT_REPO="$REPO" python3 "$REPO/rust-version/tests/gen_readme_gt_manifest.py" "$OUT" \
    "${PREVARR[@]}"
rc=$?
echo "manifeste: $OUT/gt.json"
[ $rc -eq 0 ] || exit 1

if [ -n "$WRITE" ]; then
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
