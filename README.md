# nukunai — portage Rust du moteur de détection

Branche `rust-port` : le moteur de détection de compromission kunai porté en
**Rust** (`rust-version/`). Ce dépôt contient aussi les scripts nushell
d'origine (la vitrine `main`) ; cette branche met en avant le portage Rust, son
état de preuve et son usage.

- **usage quotidien** (options, familles, config, codes de sortie) :
  [`rust-version/GUIDE.rust`](rust-version/GUIDE.rust) ;
- **état du portage et preuves** (validation, manifeste, couche Parquet) :
  [`rust-version/README.md`](rust-version/README.md).

Les démos nushell (exploration interactive, détection) restent visibles dans
l'historique de `main` : [explore](images/explore.gif),
[detect](images/detect.gif).

---

## Ce que c'est

`nukunai_rust` est le portage **1:1 en portée de détection** (polars 0.55) du
moteur de détection de compromission `kunai_py/`. Le port ne réécrit pas la
sémantique « dans l'esprit » du Python : il en reproduit le comportement exact,
y compris les choix contre-intuitifs (listes vides qui rendent `false`,
propagation `null` de `not_legit`, réputation de **flux** = IP **et** port,
exception NTP réduite au port 123).

Les **10 familles** détectées, dans l'ordre canonique :

```
execve  file_create  connect  send_data  dns_query  kill  bpf_prog_load  mmap_exec  prctl  ioc
```

La configuration est à deux étages (socle générique `default` + profils par
fonction : `dns`, `network`, `docker`, `elk`, `kube`), et le scan produit un
rapport `.md` + `.json` et un parquet de détections par famille. Le 1:1 porte
sur la **sémantique** ; il ne couvre **pas** la surface CLI, dont l'écart est
mesuré, consigné et validé par un vérificateur indépendant (voir plus bas).

## Construire et exécuter

```bash
cd rust-version
cargo build --release
./target/release/nukunai_rust --help
./target/release/nukunai_rust -f connect -n 20 <fichier.parquet|.jsonl|.jsonl.gz>
./target/release/nukunai_rust -f all -n 20000 -e 1,61 <fichier>   # filtre d'entrée par event_id (supplément Rust)
./target/release/nukunai_rust to-parquet <fichier.jsonl.gz> [--output out.parquet]
./target/release/nukunai_rust filter-events <fichier> -e <ids[,ids]> [--save]
```

Le crate `thrift/` (décodeur Thrift Compact, sans dépendance) se construit et se
teste seul : `cargo test -p nukunai_thrift`.

## État de la validation (mesuré, déc. 2026)

Chaque preuve est un **test** ou un **fixture régénéré**, jamais un compteur
bricolé ; une erreur interne ne peut pas être masquée par un compteur `0`.

| Mesure | Valeur |
|---|---|
| `cargo test --release` (package racine) | **72 tests, 0 échec** (12 cibles) |
| workspace complet (`--workspace`) | **75 tests, 0 échec** (+ 3 du crate `nukunai_thrift`) |
| compteurs de convergence (18 sources × 10 familles) | **180**, identiques au Python |
| lignes de détection comparées au Python | **360 291**, ordre, dtypes et valeurs |
| config + allowlists comparées élément par élément | **2 810** éléments (11 profils × 12 clés) |
| fixtures `.parquet` repavées depuis les octets | **73**, **5 024 858** octets, 635 colonnes, 1 214 pages |

La preuve centrale est double : d'un côté la **convergence** avec le Python
(compteurs, lignes, config) ; de l'autre la **couche de preuve Parquet**, un
SECOND lecteur écrit depuis les octets (SHA-256 pur Rust + décodeur Thrift
Compact, sans dépendance) qui repave le corps d'un Parquet sans faire confiance
à polars et confronte ce qu'il voit au pied de page. Détail dans
[`rust-version/README.md`](rust-version/README.md) §7.

## Arborescence

```
rust-version/
├── Cargo.toml              # workspace : [".", "thrift"]
├── GUIDE.rust              # manuel d'usage du binaire
├── README.md               # état du portage + preuves (détaillé)
├── src/
│   ├── lib.rs              # pub mod cfg, engine, load, report, rules
│   ├── main.rs             # binaire CLI (scan + to-parquet + filter-events)
│   ├── cfg.rs              # Config + allowlists (default + profils par fonction)
│   ├── engine.rs           # MOTEUR : 10 familles (LazyFrame → LazyFrame)
│   ├── load.rs             # chargement ndjson/parquet + helpers polars
│   ├── report.rs           # rapports .md + .json + bilan
│   └── rules.rs            # règles génériques (Expr polars)
├── thrift/                 # crate `nukunai_thrift` : décodeur Thrift Compact
│   └── src/lib.rs          #   sans aucune dépendance (extrait de lecture_parquet)
├── examples/               # dump_cfg, dump_rows, gen_report (régénérateurs)
└── tests/                  # 9 suites Rust + manifeste des preuves + outils
```

## Documentation détaillée

- [`rust-version/GUIDE.rust`](rust-version/GUIDE.rust) — manuel d'usage : options
  du scan, sous-commandes `to-parquet` et `filter-events`, les 10 familles, configuration (profils,
  `__append__`, variables `KUNAI_*`), lecture des fichiers/registre, emplacements
  et noms des rapports, codes de sortie, exemples de validation, récap des pièges.
- [`rust-version/README.md`](rust-version/README.md) — état du portage :
  validation (9 suites), manifeste des preuves, vérité terrain régénérable,
  contrat de parité CLI (nushell ↔ Rust), couche de preuve Parquet (le gros
  morceau : second lecteur depuis les octets), artefacts à ne jamais versionner.
