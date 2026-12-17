# nukunai_rust

Portage **1:1 en portée de détection** (polars 0.55) du moteur de détection de
compromission `kunai_py/`. Le port n'est pas réécrit « dans l'esprit » du Python : il en
reproduit la sémantique exacte, y compris les choix contre-intuitifs (listes vides qui
rendent `false`, propagation `null` de `not_legit`, réputation de **flux** = IP **+** port,
exception NTP réduite au port 123).

Ce **1:1 ne couvre pas la surface de ligne de commande** : là, l'écart est mesuré et
consigné, pas nié. Voir « Contrat de divergence CLI » plus bas.

```bash
cargo build --release
./target/release/nukunai_rust --help
./target/release/nukunai_rust -f connect -n 20 ../logs/ngsoti/<hash>/kunai.jsonl
./target/release/nukunai_rust to-parquet <fichier.jsonl.gz> [--output out.parquet]
```

## Écart assumé avec le Python : pas de cycle conversion/cache

Le Python convertit d'abord `.gz`/`.jsonl` en `.parquet` (subprocess
`kunai_py_to_parquet.py`, cache comparé par mtime) puis analyse le parquet
(`engine.py:198-241`). Le Rust **lit la source en lazy directement**
(`load.rs` : `LazyJsonLineReader` + dépliage `data`/`info`, `scan_parquet` pour
un parquet). Décision de portage, verrouillée par la convergence : 180 paires
et 360 291 lignes identiques.

Conséquences visibles :

- l'en-tête de scan affiche `[lecture directe: <fichier>]` et jamais
  `[converted → …]` ni `[parquet cache: …]` (le badge Python signalerait un
  cycle inexistant, `engine.py:1289-1292`) ;
- `--no-convert`, `--force-convert` et `--cache-dir` sont **acceptés pour la
  compatibilité de ligne de commande mais sans effet** sur le scan ;
- `-x`/`--explore` est accepté : polars Rust n'a pas d'équivalent TUI à
  `DataFrame.explore()`, donc le rendu est le **repli** du Python,
  `head(num)` (`engine.py:973-977`) ;
- une erreur d'usage de la ligne de commande (option inconnue, valeur manquante
  ou invalide) sort en **code 2**, comme argparse ; les erreurs I/O et polars
  restent en 1.

## Validation : la preuve est versionnée, pas décrétée

Chaque preuve est un test **ou** un fixture régénéré, jamais un compteur
bricolé. Une erreur interne ne peut jamais être masquée par un compteur `0`.

```bash
# suite rapide (convergence sur sous-ensemble léger)
cargo test --release

# suite complète : convergence 18 sources x 10 familles + comparaison des lignes
KUNAI_CONVERGE=all KUNAI_ROWS=1 cargo test --release
```

Résultat attendu : **51 passed / 0 failed** (lib 4, cfg_parity 4, cli 8,
convergence 3, load 2, report 4, report_truth 3, rows 1, rules 22).

| Suite | Ce qu'elle prouve | Référence Python |
|---|---|---|
| `tests/convergence_test.rs` (3) | les **180 compteurs** (`18 sources × 10 familles`) sont identiques, et le bruit NTP suit `KUNAI_NOISE` | rejouée par `tests/gen_py_counts.py`, fixture `tests/py_all_refs.json` |
| `tests/rows_test.rs` (1, `KUNAI_ROWS=1`) | **les lignes elles-mêmes** : ordre des colonnes, dtypes, ordre et valeur des **360 291** lignes, pas seulement les hauteurs | `tests/py_rows/` (gitignoré) régénéré par `tests/gen_py_rows.py`, manifest `tests/py_rows/manifest.json` |
| `tests/cfg_parity_test.rs` (4) | config + allowlists **élément par élément** : ordre, multiplicité (doublons compris), chaînes exactes, sur 11 profils × 12 clés = 2 810 éléments | fixture `tests/cfg_profiles_refs.json`, produit par `kunai_py/local_cfg.load_cfg()` |
| `tests/report_test.rs` (4) | contenu du rapport : 10 familles ordonnées, compteurs markdown = hauteurs, JSON parseable, nom de sortie `scanresult<TS>/` | — |
| `tests/report_truth_test.rs` (3) | **vérité terrain du rapport** : `.md` octet par octet contre `tests/report_md_ref.md`, champs intégraux du `.json`, `sha256_normalise` recalculé en interne (SHA-256 sans dépendance) égal à celui du fixture ; **forme du fichier écrit** : le `.json` brut relu est re-sérialisé à l'identique par la convention `json.dumps(indent=1, ensure_ascii=False)` sans saut de ligne final, et le `.md` se termine bien par un saut de ligne ; la garde de comparaison est elle-même testée (un octet altéré doit être signalé, à la bonne ligne) | fixture `tests/report_json_digest.json`, régénéré par `tests/gen_json_digest.py` |
| `tests/rules_test.rs` (22) | prédicats et cas limites sensibles : `::ffff:172.16.`, NTP 123, `not_legit`, listes vides, `starts_with_any`, classe d'échappement regex, ports inhabituels | attendus calculés par le Python |
| `tests/cli_test.rs` (8) | contrat de ligne de commande : codes de sortie 2, `-x/--explore`, badge honnête, flags sans effet acceptés, aide | `kunai_py/engine.py` (argparse) |
| `tests/load_test.rs` (2) | dépliage `data`/`info` du ndjson et détection gzip d'un `.jsonl.gz` | micro-sources ndjson écrites par le test |

Fixtures de vérité terrain du rapport : `tests/report_md_ref.md` (identique
byte à byte au `.md` Python, 5 676 octets, md5 `f47bffe79af25c657185b49c3c0bce3a`)
et `tests/report_json_digest.json` (compteurs, clés racine **dans l'ordre**,
agrégats et sha256 du JSON normalisé ; seuls `generated_at`, `scan_ts` et
`sample.file` sont neutralisés, d'où le sha `baa4d095…`).

Piège assumé : `octets_bruts` du fixture vaut **551 447**, la taille du `.json`
**Python**. La taille du `.json` Rust dépend du répertoire de travail, le chemin
de la source étant écrit dans `sample.file` (551 437 avec un scratch dont le
chemin fait 78 caractères). Cette taille n'est donc **pas** comparable au fichier
Rust, et le test ne la compare pas : l'asserter reviendrait à tester le nom d'un
répertoire temporaire. Ce qui est comparable et asserté, c'est
`octets_normalise` : la taille du document **après** neutralisation des trois
champs horloge/chemin, soit **551 349** des deux côtés, identique au `sha256_normalise`.

## Outils de preuve (examples)

Ce ne sont pas des produits, ce sont les régénérateurs de la preuve :

```bash
# config résolue Rust en JSON -> à comparer à tests/cfg_profiles_refs.json
cargo run --release --quiet --example dump_cfg -- 'dns,docker;xyz'

# DataFrames de détection Rust (une source x une famille par parquet),
# comparables aux parquets Python de tests/py_rows/
KUNAI_DUMP_OUT=/tmp/py_rows_rs cargo run --release --quiet --example dump_rows

# rapport md+json avec horodatage fixe, pour cmp byte à byte avec la vérité terrain
# ATTENTION : write_report écrit scanresult<TS>/ à côté du FICHIER SOURCE. Pointer
# sur la source de vérité terrain écraserait les rapports Python de référence, donc
# copier la source dans un répertoire de travail hors dépôt ; l'outil refuse si la
# sortie existe déjà.
cargo run --release --quiet --example gen_report -- <copie>/ab12cd3_sample/events.log.parquet 20261212_184302
```

`gen_py_counts.py` rejoue les 180 compteurs attendus depuis le Python et
**échoue** si le fixture `tests/py_all_refs.json` n'est plus conforme (le fixture
de la preuve centrale est donc régénérable, pas décrété) :

```bash
python3 tests/gen_py_counts.py          # attendu : 0 divergence
```

`gen_py_rows.py` régénère la vérité terrain Python des lignes, et
`cmp_py_rs_rows.py` la compare aux parquets Rust **sans passer par
`rows_test.rs`** (seconde mesure indépendante du même contrat) :

```bash
python3 tests/gen_py_rows.py            # écrit tests/py_rows/ + manifest.json
KUNAI_DUMP_OUT=$TMPDIR/py_rows_rs \
  cargo run --release --quiet --example dump_rows
python3 tests/cmp_py_rs_rows.py $TMPDIR/py_rows_rs   # attendu : 0 écart
```

`gen_json_digest.py` régénère le fixture `tests/report_json_digest.json` à
partir du rapport JSON de référence (la convention de normalisation est figée
dans sa docstring : seuls `generated_at`, `scan_ts` et `sample.file` deviennent
des marqueurs, tout le reste reste intégral) :

```bash
python3 tests/gen_json_digest.py <rapport.json> --ecrire tests/report_json_digest.json
```

## Contrat de divergence CLI (Nushell ↔ binaire Rust)

Le 1:1 ci-dessus porte sur le **moteur**. La **surface CLI** des entrées nushell
(`kunai_*.nu`) et celle du binaire ne coïncident pas : c'est un fait mesuré, consigné
ligne par ligne, et non une approximation.

```bash
# générer le contrat (relit readme_gt.json + l'aide réelle du binaire)
python3 tests/gen_parite_rust_nu.py

# le valider par un chemin indépendant : lecture statique (~20 s)
python3 tests/check_parite_rust_nu.py

# en rejouant les 214 cas dans des bacs à sable reconstruits (~2 min)
python3 tests/check_parite_rust_nu.py --rejouer

# prouver que le vérificateur CONTREDIT un contrat corrompu (7 injections)
python3 tests/test_verificateur_contredit.py --rejouer
```

État mesuré (`tests/parite_rust_nu.tsv`, 255 lignes, provenance du binaire consignée
par sha256 dans l'en-tête du fichier) :

| rôle | lignes | statuts mesurés |
|---|---|---|
| `cas` | 214 | 202 `absente`, 8 `equivalente`, 4 `hors_interface` |
| `opt` | 22 | 11 `acceptee_sans_cas_gt`, 7 `absente`, 4 `equivalente` |
| `ns` | 8 | 4 `absente`, 4 `hors_interface` |
| `endpoint` | 2 | 1 `acceptee_sans_cas_gt`, 1 `manquante` |
| `module` | 6 | 6 `hors_interface` |
| `hors` | 2 | 2 `hors_perimetre` |
| `rustopt` | 1 | 1 `supplement` (le `--opt=valeur` du Rust, absent des références) |

Le vérificateur ne reprend **aucune** ligne du générateur : il relit les `def main` des
`.nu`, l'aide du binaire, les octets du dépôt et les règles de conversion, et recalcule
statut, preuve, code de sortie, `attendu`, invitation et note de chaque ligne. Les deux
implémentations peuvent se contredire ; quand elles le font, le contrat est en échec.

Limite **mesurée** du mode statique : il ne voit pas un `code_rust` falsifié ni une note
citant un message que le binaire n'a jamais émis (la ligne reste structurellement légale).
`test_verificateur_contredit.py` le démontre : 5 corruptions contredites en lecture
statique, 2 seulement avec `--rejouer` — le script marque ces dernières `NON TESTEE` au
lieu de revendiquer une victoire.

Les hauteurs Parquet du contrat (`hauteurs=<produit>:<lignes>`) sont relues par un
décodeur Thrift CompactProtocol sans dépendance, validé contre `polars` sur les 211
`.parquet` du dépôt (`tests/valider_hauteur_parquet.py` : **211 égales, 0 fausse**).
Ce décodeur vit dans le crate `rust-version/thrift/` du workspace (`nukunai_thrift`,
extrait de `tests/lecture_parquet.rs`), sans aucune dépendance.

## Artefacts à ne jamais versionner

`target/`, `tests/py_rows/`, `scanresult*/`, tout parquet généré et tout
binaire de diagnostic. Les tests écrivent leurs sorties dans un répertoire
temporaire, jamais dans le dépôt.
