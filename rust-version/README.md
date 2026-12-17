# Rust — l'état du portage (`nukunai_rust`)

Document d'état du portage Rust (`rust-version/`). Le `README.md` à la racine du
dépôt décrit la surface grand public (scripts nushell) ; celui-ci décrit le crate
Rust : ce qu'il prouve, comment il le prouve, et avec quels chiffres mesurés à date.
Son usage quotidien (options, familles, config, codes de sortie) est dans
[`GUIDE.rust`](GUIDE.rust).

Deux lectures possibles :

- **ce que fait le portage et comment il est validé** (sections 1 à 6) ;
- **la couche de preuve Parquet**, le gros morceau récent : un SECOND lecteur,
  écrit depuis les octets, qui repave le corps d'un Parquet sans faire confiance
  au premier (section 7).

---

## 1. Ce que c'est

`nukunai_rust` est le portage **1:1 en portée de détection** (polars 0.55) du
moteur de détection de compromission `kunai_py/` : les 10 familles
(`execve`, `file_create`, `connect`, `send_data`, `dns_query`, `kill`,
`bpf_prog_load`, `mmap_exec`, `prctl`, `ioc`/MISP), la configuration à deux
étages (socle `default` + profils par fonction), les rapports `.md` + `.json`
et la ligne de commande `scan` / `to-parquet` / `filter-events`.

Le 1:1 porte sur la **sémantique**, y compris les choix contre-intuitifs
(listes vides qui rendent `false`, propagation `null` de `not_legit`,
réputation de flux = IP **et** port, exception NTP réduite au port 123).
Il ne couvre **pas** la surface CLI : l'écart y est mesuré, consigné
(`tests/parite_rust_nu.tsv`) et validé par un vérificateur indépendant
(section 6).

```
rust-version/
├── Cargo.toml              # workspace : [".", "thrift"]
├── src/
│   ├── lib.rs              # pub mod cfg, engine, load, report, rules
│   ├── main.rs             # binaire CLI (scan + to-parquet + filter-events)
│   ├── cfg.rs              # Config + allowlists (default + profils par fonction)
│   ├── engine.rs           # MOTEUR : 10 familles (LazyFrame → LazyFrame)
│   ├── load.rs             # chargement ndjson/parquet + helpers polars
│   ├── report.rs           # rapports .md + .json + bilan
│   └── rules.rs            # règles génériques (Expr polars)
├── thrift/                 # crate `nukunai_thrift` : décodeur Thrift Compact,
│   └── src/lib.rs          #   sans aucune dépendance (extrait de lecture_parquet)
├── examples/               # dump_cfg, dump_rows, gen_report (régénérateurs)
└── tests/                  # 9 suites Rust + manifeste des preuves + outils
```

## 2. Construire et exécuter

```bash
cd rust-version
cargo build --release
./target/release/nukunai_rust --help
./target/release/nukunai_rust -f connect -n 20 ../logs/ngsoti/<hash>/kunai.jsonl
./target/release/nukunai_rust -f all -n 20000 -e 1,61 <fichier>   # filtre d'entrée par event_id (supplément Rust)
./target/release/nukunai_rust to-parquet <fichier.jsonl.gz> [--output out.parquet]
./target/release/nukunai_rust filter-events <fichier> -e <ids[,ids]> [--save]
```

Aucune dépendance n'est requise pour le crate `thrift/` : il se construit et se
teste seul (`cargo test -p nukunai_thrift`).

## 3. Lancer la validation

```bash
# suite rapide (convergence sur sous-ensemble léger) — package racine seul
cargo test --release

# suite complète : convergence 18 sources x 10 familles + comparaison des lignes
KUNAI_CONVERGE=all KUNAI_ROWS=1 cargo test --release

# tout le workspace (package racine + crate `nukunai_thrift`)
cargo test --workspace --release
```

État mesuré (release, déc. 2026) : `cargo test --release` à la racine teste le
**package racine seul** (la racine du workspace est ce package) : **72 tests,
0 échec** en 12 cibles. Le crate `nukunai_thrift` ajoute **3 tests** ; pour les
voir il faut `--workspace` ou `-p nukunai_thrift`. Total workspace : **75 tests,
0 échec**. La première compilation après un reworkspace prend ~12 min (cache
invalide) ; ensuite ~30 s.

| Suite | Ce qu'elle prouve |
|---|---|
| `tests/convergence_test.rs` (3) | les **180 compteurs** (18 sources × 10 familles) identiques au Python, et le bruit NTP suit `KUNAI_NOISE` |
| `tests/rows_test.rs` (1, `KUNAI_ROWS=1`) | les **360 291 lignes** elles-mêmes : ordre des colonnes, dtypes, ordre et valeur des lignes |
| `tests/cfg_parity_test.rs` (4) | config + allowlists élément par élément : 11 profils × 12 clés = 2 810 éléments |
| `tests/report_test.rs` (4) | contenu du rapport : 10 familles ordonnées, compteurs markdown = hauteurs, JSON parseable |
| `tests/report_truth_test.rs` (3) | **vérité terrain du rapport** : `.md` octet par octet, `.json` intégral, SHA-256 pur Rust (sans dépendance) recalculé et égal au digest versionné |
| `tests/rules_test.rs` (22) | prédicats et cas limites sensibles : `::ffff:172.16.`, NTP 123, listes vides, ports inhabituels |
| `tests/cli_test.rs` (21) | contrat CLI : codes de sortie (2 comme argparse), badge honnête, flags sans effet acceptés, la sous-commande `filter-events` (nom de sortie, `-e 0`, id non numérique) et `-e/--events` sur le scan (supplément Rust) |
| `tests/load_test.rs` (2) | dépliage `data`/`info` du ndjson et détection gzip d'un `.jsonl.gz` |
| `tests/lecture_parquet.rs` (21) | **le second lecteur Parquet** : SHA-256 FIPS, décodage des pages, pavage du corps, démolitions (section 7) |
| `nukunai_thrift` (3) | le décodeur Thrift Compact extrait en crate : stop, zigzag, struct imbriquée |

## 4. Le manifeste des preuves : `tests/preuve_manifest.tsv`

Un seul endroit où un test d'intégration a le droit de chercher une entrée de
preuve : le manifeste. Chaque ligne déclare un objet, sa taille et son
sha256 ; le chargeur `tests/preuve/mod.rs` exige que le fichier existe, pèse
juste et hache juste **avant** de le confier au test. Aucun repli silencieux :
une entrée absente ou incohérente fait échouer le test, avec le grief écrit en
français, nom de la colonne et valeurs.

Le manifeste n'est **pas saisi à la main** :

- `gen_manifeste_preuves.py` le **génère** depuis des faits du dépôt (contenu
  des contrats, octets des miroirs, `git ls-files`, littéraux des sources Rust) ;
- `check_manifeste_preuves.py` le **vérifie par un chemin indépendant** et peut
  le contredire (ce n'est pas une intention, c'est une différence
  d'implémentation mesurée) ;
- `test_manifeste_contredit.py` prouve que ce vérificateur n'est pas creux :
  il contredit un manifeste falsifié et un objet de preuve corrompu.

Un rôle (`convergence`, `lignes`, `bruit`, …) n'est accordé à un test que si ce
test peut **littéralement lire le contrat** ; sinon le manifeste écrit `RETIRE`
au lieu d'affirmer. Le registre `tests/readme_gt_sources.tsv` fait de même pour
les sources de la vérité terrain nushell : un `.gz` miroir versionné rend
vérifiable une source trop lourde pour git sans renoncer au contrat.

Volume mesuré du contrat (déc. 2026) : 18 sources (17 `.jsonl.gz` + 1
`parquet.gz`), 88 fixtures dont **73 `.parquet`**, 42 270 491 octets de preuves
déclarés.

## 5. La vérité terrain est régénérable, pas décrétée

Chaque fixture de comparaison a son régénérateur, et les régénérateurs
**échouent** si le fixture versionné n'est plus conforme :

| Régénérateur | Fixture | Garde-fou |
|---|---|---|
| `tests/gen_py_counts.py` | `tests/py_all_refs.json` (180 compteurs) | refuse d'écrire si la regénération diverge |
| `tests/gen_py_rows.py` | `tests/py_rows/` (360 291 lignes) | manifest `tests/py_rows/manifest.json` haché |
| `tests/gen_json_digest.py` | `tests/report_json_digest.json` | normalisation figée dans la docstring |
| `tests/gen_readme_gt.sh` + `gen_readme_gt_manifest.py` | `tests/readme_gt.json` (surface nushell) | refuse d'écrire sur des octets différents du contrat |
| `tests/gen_capture_digest.py` | `tests/capture_json_digest.json` | projection hachatière de la capture de rapport |
| `tests/gen_manifeste_preuves.py` | `tests/preuve_manifest.tsv` | vérificateur indépendant + test de contradiction |

Deux outils d'audit complètent la chaîne : `cmp_readme_gt.py` compare deux
éditions d'une vérité terrain (les cas déjà figés ont-ils changé de
comportement ?) et `audit_readme_gt.py` relit le fichier promouvable seul,
contre le contrat d'acceptation.

Piège documenté : `octets_bruts` du fixture rapport vaut 551 447 (taille du
`.json` Python) ; la taille du `.json` Rust dépend du répertoire de travail,
donc n'est **pas** comparable. Ce qui est comparable et asserté, c'est
`octets_normalise` : 551 349 des deux côtés, égal au `sha256_normalise`.

## 6. Contrat de parité CLI (nushell ↔ binaire Rust)

La surface CLI des entrées nushell (`kunai_*.nu`) et celle du binaire ne
coïncident pas : fait **mesuré**, consigné ligne par ligne dans
`tests/parite_rust_nu.tsv` (257 lignes de contrat + en-tête : 214 cas, 22 opt,
8 ns, 3 endpoint, 6 module, 2 hors, 2 rustopt), provenance du binaire consignée
par sha256 dans l'en-tête du fichier.

```bash
python3 tests/gen_parite_rust_nu.py           # générer le contrat
python3 tests/check_parite_rust_nu.py         # vérifier par un chemin indépendant (~20 s)
python3 tests/check_parite_rust_nu.py --rejouer   # rejouer les 214 cas (~2 min)
python3 tests/test_verificateur_contredit.py --rejouer  # 7 injections : le vérificateur doit contredire
```

Le vérificateur ne reprend **aucune** ligne du générateur : il relit les
`def main` des `.nu`, l'aide du binaire, les octets du dépôt et les règles de
conversion, et recalcule chaque statut. Limite mesurée du mode statique : il ne
voit pas un `code_rust` falsifié ; `test_verificateur_contredit.py` le démontre
(5 corruptions contredites en statique, 2 seulement avec `--rejouer` ; le
script marque ces dernières `NON TESTEE` au lieu de revendiquer une victoire).

Les hauteurs Parquet du contrat sont relues par un décodeur Thrift Compact
sans dépendance, validé contre `polars` sur les 211 `.parquet` du dépôt
(`valider_hauteur_parquet.py` : 211 égales, 0 fausse).

## 7. La couche de preuve Parquet (`tests/lecture_parquet.rs`)

Le dépôt possède un premier lecteur Parquet : polars. La question de la preuve
est de savoir **ce que polars annonce est-il vrai dans les octets**. Le crate
porte donc un SECOND lecteur, écrit depuis le format public, qui relit chaque
fixture du manifeste sans parquet-rs ni polars, et confronte ce qu'il voit à
ce que le pied de page déclare.

Tout part de deux briques sans dépendance, dans le même fichier :

- un **SHA-256 pur Rust** (constantes FIPS recalculées à la compilation depuis
  les racines carrées, validé contre les vecteurs FIPS et contre un flux long) ;
- un **décodeur Thrift Compact** (`nukunai_thrift`, extrait en crate du même
  bloc) qui lit le `FileMetaData` : schéma, groupes de lignes de colonnes,
  encodages, offsets.

### Ce que les 21 tests verrouillent

- **framing** : en-tête de page sans longueur préfixée (V1), largeur d'index à
  0 sur dictionnaire d'un seul élément, RLE hybride run + bit-pack, rendu
  attendu ≠ rendu de ligne, décimale sans flottant ;
- **pied et schéma** de la fixture de capture, refus d'un Parquet valide mais
  sans signature `PAR1`, refus d'une page dictionnarisée sans dictionnaire ;
- **pavage du corps** (`mod preuve_corps`) : le pied de page déclare les offsets
  de chaque région ; le test reconstitue les régions, vérifie qu'elles se
  suivent **sans trou ni recouvrement** dans l'ordre contractuel
  (pages de chaque colonne, copie inline de sa `ColumnMetaData`, puis tous les
  `ColumnIndex`, puis tous les `OffsetIndex`), et que la copie inline est
  identique **octet à octet** à ce que le pied re-sérialise ;
- **confrontation pied/page** : les offsets `data_page_offset` /
  `dictionary_page_offset` lus dans le pied (positions capturées par span, pas
  re-parcourues) doivent tomber exactement sur les en-têtes de page que la
  marche en pages retrouve ;
- **index** : l'`OffsetIndex` recopie la marche en pages, une entrée de
  `ColumnIndex` par page, les encodages du pied recoupent les en-têtes de page,
  et les compteurs `nb_valeurs` / `null_count` retombent sur le pied ;
- **démolitions** : un trou non Thrift, une longueur d'index incorrecte, une
  entrée d'index de défilement faust, et un `data_page_offset` déplacé
  d'un octet (varint réencodé à taille constante, pour que seule la
  confrontation rougisse, pas le framing).

### Le corpus mesuré (`pavage_sur_toutes_les_fixtures_parquet_du_manifeste`)

Chaque fixture `.parquet` du manifeste est d'abord vérifiée par son sha256,
puis son corps est repavé. Chiffres verrouillés par assertions :

| Fait | Valeur |
|---|---|
| fixtures `.parquet` du manifeste | **73** |
| octets du corpus | **5 024 858** = 4 901 103 (corps pavé) + 122 879 (pieds) + 73 × 12 (magies `PAR1` et longueurs) |
| colonnes | **635**, dont **561** dictionnarisées (une page de dictionnaire chacune) |
| pages | **1 214** = 561 dictionnaire + **653** données V1 + 0 page V2 |
| `total_uncompressed_size` | **21 461 900** = 21 418 887 (corps) + 43 013 (en-têtes) |
| colonne « corps seuls » (sans en-têtes) | **0** — la tolérance ne peut pas masquer un décalage |
| `nb_valeurs` + `null_count` des pages V1 retombant sur le pied | 635/635 |

Verrous d'échelle : `(colonnes, pages, pages_dico, pages_v1) = (635, 1_214,
561, 653)` ; `corps_seuls = 0` ; somme des poids = 21 461 900. Corrompre une
taille, une page ou un offset du corpus fait rougir une assertion, jamais un
compteur bricolé.

### Le décodeur Thrift extrait (`thrift/`)

Le décodeur est le second lecteur de tout l'effort de preuve : l'extraire en
crate le rend réutilisable et sépare la question du FRAMING Thrift de celle du
PAVAGE Parquet (proposition de la section 11 du `BRIEFING_QWEN_FLASH.md`).

- `nukunai_thrift` (crate `rust-version/thrift/`, **aucune dépendance**) :
  `ThriftCompact`, `ChampThrift`, les 13 constantes de types et les méthodes de
  lecture (`octet`, `varint`, `zigzag`, `i32_lu`, `i64_lu`, `chaine`,
  `binaire`, `lire_champ`, `lire_liste`, `sauter`, `sauter_element`) ;
- le piège documenté dans le crate : le booléen porte sa valeur dans l'en-tête
  comme CHAMP d'un struct, mais paye un octet de payload comme ÉLÉMENT d'une
  liste ; réutiliser `sauter` dans une liste de booléens décale silencieusement
  tout le parent (le lecteur ne bronche pas : c'est le piège) ;
- 3 tests unitaires (stop sur octet nul, varint zigzag de -1, struct imbriquée
  restituant le contexte du parent).

## 8. Python : diagnostic uniquement

Les scripts Python de `tests/` ne sont **jamais** la preuve elle-même : ils
régénèrent, vérissent ou contredisent des fixtures que des tests Rust relisent.
Le lecteur Parquet Python (`lecture_parquet.py`, croisé avec PyArrow par
`test_lecture_parquet.py`) n'existe que pour que le manifeste puisse annoncer
hauteur et schéma d'un Parquet sans dépendre de PyArrow au moment du test.

## 9. Artefacts à ne jamais versionner

`target/`, `tests/py_rows/`, `scanresult*/`, tout parquet généré et tout
binaire de diagnostic. Les tests écrivent leurs sorties dans un répertoire
temporaire, jamais dans le dépôt.
