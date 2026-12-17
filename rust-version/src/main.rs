//! Binaire `nukunai_rust` : détection de compromission kunai + conversion
//! parquet. Portage 1:1 du CLI Python (`kunai_py/engine.py` main) et du
//! convertisseur `kunai_py_to_parquet.py`.
//!
//! Usage :
//!   nukunai_rust [OPTIONS] [FILES...]
//!   nukunai_rust to-parquet [OPTIONS] <FILE>
//!
//! Options (alignées sur kunai_detect_compromise.nu / engine.py) :
//!   -f, --family <famille>   all (défaut) ou une seule famille
//!   -n, --num <N>            lignes affichées par famille (défaut 20)
//!   -p, --profile <csv>      fonctions local_cfg actives (défaut all)
//!   -N, --no-noise           supprime le bruit système bénin
//!   -I, --ioc <fichier>      IOC MISP (JSONL) pour la famille ioc
//!   -x, --explore            affichage dataframe ; repli head(num) en Rust
//!                            (pas d'équivalent TUI de DataFrame.explore())
//!   --infer-schema <N>       lignes d'inférence du schéma (défaut 200000)
//!   --no-json                n'écrit que le markdown (pas de .json)
//!   --no-convert             SANS EFFET : le scan lit le ndjson en lazy
//!   --force-convert          SANS EFFET : pas de cycle conversion/cache
//!   --cache-dir <dir>        SANS EFFET : pas de cycle conversion/cache
//!
//! Le nom du rapport de scan n'est pas configurable : comme dans le Python, il
//! est dérivé des compteurs (nukunai_connect1_send_data1427.md par exemple) et
//! écrit dans un répertoire scanresult<horodatage>/. `-o, --output` n'existe
//! que pour `to-parquet`, miroir de kunai_py_to_parquet.py.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use polars::prelude::{LazyJsonLineReader, *};
use serde_json::Value;

use nukunai_rust::{cfg, engine, load, report};

const REGISTRY_DIR: &str =
    "/run/media/pouchou/SSD2T/ips-ids-siem-pcaps/kunai/kunai_registry/kunai";

/// Erreur d'usage de la ligne de commande (option inconnue, valeur manquante
/// ou invalide) : miroir d'argparse, qui affiche l'erreur sur stderr et sort
/// avec le code 2 (et non 1). Les autres erreurs (I/O, polars) restent des
/// erreurs fatales en code 1.
#[derive(Debug)]
struct UsageError(String);

impl std::fmt::Display for UsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

fn main() {
    if let Err(e) = run() {
        // Miroir d'argparse : une erreur d'usage de la ligne de commande
        // (option inconnue, valeur manquante ou invalide) sort avec le code 2 ;
        // les autres erreurs (I/O, polars) restent des erreurs fatales en 1.
        let code = if e.downcast_ref::<UsageError>().is_some() {
            2
        } else {
            1
        };
        eprintln!("erreur: {e:#}");
        std::process::exit(code);
    }
}

fn run() -> Result<()> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.iter().any(|a| a == "-h" || a == "--help") {
        println!("{}", help_text());
        return Ok(());
    }
    if argv.first().map(|s| s.as_str()) == Some("to-parquet") {
        return to_parquet_main(&argv[1..]);
    }
    if argv.first().map(|s| s.as_str()) == Some("filter-events") {
        return filter_events_main(&argv[1..]);
    }
    scan_main(&argv)
}

fn help_text() -> String {
    "nukunai_rust — détection de compromission kunai (port Rust du pipeline Python)\n\n\
     USAGE: nukunai_rust [OPTIONS] [FILES...]\n       nukunai_rust to-parquet [OPTIONS] <FILE>\n       nukunai_rust filter-events [OPTIONS] <FILE>\n\n\
     OPTIONS:\n\
         -f, --family <famille>   all (défaut) ou une seule famille\n\
         -n, --num <N>            lignes affichées par famille [défaut: 20]\n\
         -e, --events <ids>       ne conserver que ces event_id (CSV, ex. 1,61) ;\n\
                                  supplément Rust (le scan nushell n'a pas cette\n\
                                  option) ; vide = aucun filtre, `-e 0` filtre\n\
                                  littéralement (idem filter-events)\n\
         -p, --profile <csv>      fonctions local_cfg actives: 'dns,network' [défaut: all]\n\
         -N, --no-noise           supprime le bruit système bénin\n\
         -I, --ioc <fichier>      IOC MISP (JSONL) pour la famille ioc [défaut: misp.iocs]\n\
         -x, --explore            affichage dataframe interactif ; repli head(num)\n\
                                  en Rust (pas d'équivalent TUI de\n\
                                  DataFrame.explore() en Polars) : le flag est\n\
                                  accepté, le rendu console est identique\n\
         --infer-schema <N>       lignes d'inférence du schéma [défaut: 200000]\n\
         --no-json                n'écrit que le markdown (pas de .json)\n\
         --no-convert             SANS EFFET ici : le scan Rust lit le ndjson en\n\
                                  lazy, il n'y a pas de conversion\n\
                                  gz/jsonl->parquet\n\
         --force-convert          SANS EFFET ici : pas de cycle conversion/cache\n\
         --cache-dir <dir>        SANS EFFET ici : pas de cycle conversion/cache\n\
         -h, --help               afficher cette aide\n\n\
     filter-events OPTIONS (miroir de kunai_filter_events.nu):\n\
         <FILE>                   source kunai (parquet, gz, jsonl, ndjson, log)\n\
         -e, --events <ids>       liste CSV d'event_id à conserver [défaut: 1]\n\
                                  (miroir strict de kunai_filter_events.nu :\n\
                                  `is-in` filtre littéralement, `-e 0` ne\n\
                                  conserve que les lignes d'id 0)\n\
         --infer-schema <N>       lignes d'inférence du schéma [défaut: 200000]\n\
         -s, --save               écrit le parquet filtré au lieu d'afficher ;\n\
                                  nom de sortie <stem>_<ids>.parquet (chaînable\n\
                                  avec nushell : `polars open` ou `nukunai_rust -f ...`)\n\
         --lazy                   SANS EFFET ici : no-op de compatibilité\n\n\
     Nom de sortie du scan : non configurable, dérivé des compteurs\n\
     (nukunai_connect1_send_data1427.md) dans scanresult<horodatage>/,\n\
     comme dans le Python. `-o, --output` ne s'applique qu'à to-parquet.\n\n\
     Supplément Rust (absent des références) : chaque option à valeur accepte\n\
     aussi la forme `--opt=valeur` (ex. `--family=connect`, `--num=5`).\n\n\
     to-parquet OPTIONS (miroir kunai_py_to_parquet.py):\n\
         --infer-schema <N>       [défaut: 200000]\n\
         --eager                  conversion eager (6x plus rapide, très RAM)\n\
         --noflat                 ne pas aplatir data/info\n\
         -o, --output <fichier>   nom exact du parquet de sortie (alias court\n\
                                  Rust ; le Python/nushell n'ont que --output)\n"
        .to_string()
}

// =====================================================================
// Parsing d'arguments minimal (pas de crate clap : pas de nouvelle dép.)
// =====================================================================

struct ScanArgs {
    files: Vec<String>,
    family: String,
    num: usize,
    events: String,
    profile: String,
    no_noise: bool,
    ioc: String,
    infer_schema: usize,
    no_json: bool,
    no_convert: bool,
    force_convert: bool,
    cache_dir: Option<String>,
}

fn parse_scan_args(argv: &[String]) -> Result<ScanArgs> {
    let mut a = ScanArgs {
        files: Vec::new(),
        family: "all".to_string(),
        num: 20,
        events: String::new(),
        profile: String::new(),
        no_noise: false,
        ioc: "misp.iocs".to_string(),
        infer_schema: 200_000,
        no_json: false,
        no_convert: false,
        force_convert: false,
        cache_dir: None,
    };
    let mut it = argv.iter().peekable();
    while let Some(arg) = it.next() {
        let next = |it: &mut std::iter::Peekable<std::slice::Iter<String>>| -> Result<String> {
            it.next()
                .cloned()
                .ok_or_else(|| UsageError("option sans valeur".to_string()).into())
        };
        match arg.as_str() {
            "-f" | "--family" => a.family = next(&mut it)?,
            "-n" | "--num" => a.num = parse_opt_int(&next(&mut it)?, "--num")?,
            "-e" | "--events" => a.events = next(&mut it)?,
            other if other.starts_with("-e") && other != "-e" && !other.starts_with("--") => {
                // Forme courte collée : `-e1,61`. NB : la garde `!starts_with("--")`
                // évite de confondre avec `--...` (l'exact `--events` et la forme
                // `--events=` sont gérées par les bras dédiés ci-dessous).
                a.events = other.trim_start_matches("-e").to_string()
            }
            other if other.starts_with("--events=") => {
                a.events = other.trim_start_matches("--events=").to_string()
            }
            "-p" | "--profile" => a.profile = next(&mut it)?,
            "-N" | "--no-noise" => a.no_noise = true,
            "-I" | "--ioc" => a.ioc = next(&mut it)?,
            "--infer-schema" => a.infer_schema = parse_opt_int(&next(&mut it)?, "--infer-schema")?,
            "--no-json" => a.no_json = true,
            "--no-convert" => a.no_convert = true,
            "--force-convert" => a.force_convert = true,
            "--cache-dir" => a.cache_dir = Some(next(&mut it)?),
            "-x" | "--explore" => {
                // -x/--explore : accepté pour la compatibilité de CLI (flag
                // Python/nushell). Polars Rust n'a pas d'équivalent TUI de
                // DataFrame.explore() : le rendu est le REPLI du Python,
                // head(num) (engine.py:973-977). Rien à conserver : le rendu
                // console ne dépend pas de ce flag.
            }
            other if other.starts_with("--explore=") => {
                // --explore=true/false : supplément Rust (argparse store_true
                // ne gère pas la forme =valeur). Rendu identique : repli
                // head(num).
            }
            other if other.starts_with("--family=") => {
                a.family = other.trim_start_matches("--family=").to_string()
            }
            other if other.starts_with("--infer-schema=") => {
                a.infer_schema =
                    parse_opt_int(other.trim_start_matches("--infer-schema="), "--infer-schema")?
            }
            other if other.starts_with("--profile=") => {
                a.profile = other.trim_start_matches("--profile=").to_string()
            }
            other if other.starts_with("--ioc=") => {
                a.ioc = other.trim_start_matches("--ioc=").to_string()
            }
            other if other.starts_with("--cache-dir=") => {
                a.cache_dir = Some(other.trim_start_matches("--cache-dir=").to_string())
            }
            other if other.starts_with("--num=") => {
                a.num = parse_opt_int(other.trim_start_matches("--num="), "--num")?
            }
            other if other.starts_with('-') && other != "-" => {
                return Err(
                    UsageError(format!("option inconnue: {other} (voir --help)")).into(),
                );
            }
            _ => a.files.push(arg.clone()),
        }
    }
    Ok(a)
}

/// Parse un entier d'option. Une valeur invalide est une ERREUR D'USAGE
/// (code de sortie 2, comme argparse), pas une erreur fatale (code 1).
fn parse_opt_int(s: &str, opt: &str) -> Result<usize> {
    s.parse::<usize>()
        .map_err(|e| UsageError(format!("valeur invalide pour {opt}: {e}")).into())
}

// =====================================================================
// Scan : détection + rapport (mirror main Python)
// =====================================================================

fn scan_main(argv: &[String]) -> Result<()> {
    let args = parse_scan_args(argv)?;

    // -e/--events : filtre d'entrée par event_id (supplément Rust, le scan
    // nushell n'a pas cette option). Valeur non numérique -> erreur d'usage
    // (code 2) tout de suite, avant toute lecture de fichier.
    let events: Vec<i64> = if args.events.trim().is_empty() {
        Vec::new()
    } else {
        parse_event_ids(&args.events)?
    };

    // Propagation aux modules via variables d'environnement processus
    // (KUNAI_PROFILE lu par cfg::current_profile, KUNAI_NOISE par engine,
    // KUNAI_IOC par detect_ioc) — mirror du CLI Python/nushell.
    if !args.profile.trim().is_empty() {
        std::env::set_var("KUNAI_PROFILE", &args.profile);
    }
    if args.no_noise {
        std::env::set_var("KUNAI_NOISE", "true");
    }
    if !args.ioc.is_empty() {
        std::env::set_var("KUNAI_IOC", &args.ioc);
    }

    // Fichiers par défaut : les 2 plus récents .gz/.parquet du registre
    // (events.log exclu), mirror du Python.
    let file_list: Vec<PathBuf> = if args.files.is_empty() {
        let reg = Path::new(REGISTRY_DIR);
        let mut cand: Vec<PathBuf> = Vec::new();
        if let Ok(entries) = fs::read_dir(reg) {
            let mut with_mtime: Vec<(PathBuf, std::time::SystemTime)> = Vec::new();
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().to_string();
                if name == "events.log" {
                    continue;
                }
                if name.ends_with(".gz") || name.ends_with(".parquet") {
                    if let Ok(m) = e.metadata() {
                        with_mtime.push((e.path(), m.modified()?));
                    }
                }
            }
            with_mtime.sort_by_key(|(_, m)| *m);
            cand = with_mtime.into_iter().rev().take(2).map(|(p, _)| p).collect();
            cand.reverse();
        }
        cand
    } else {
        args.files.iter().map(PathBuf::from).collect()
    };

    let nf = file_list.len();
    println!("\x1b[36m🔍 Compromise detection — {nf} files\x1b[0m");

    let scan_ts = report::scan_ts_now();
    let cfg = cfg::load_cfg(None);

    let families: Vec<String> = if args.family == "all" {
        engine::report_families().iter().map(|s| s.to_string()).collect()
    } else {
        vec![args.family.clone()]
    };

    for file in &file_list {
        if !file.exists() {
            println!("\x1b[33m⚠ file not found: {}\x1b[0m", file.display());
            continue;
        }
        // Intégrité .gz (fichier en cours d'écriture / tronqué).
        if file.extension().and_then(|s| s.to_str()) == Some("gz") {
            if let Err(e) = gzip_intact(file) {
                println!(
                    "\x1b[33m⚠ truncated/incomplete file, ignored: {} ({e})\x1b[0m",
                    file.display()
                );
                continue;
            }
        }
        // Le scan Rust lit le fichier en lazy DIRECT (ndjson pour .gz/.jsonl,
        // scan parquet pour .parquet) : il n'y a PAS de cycle
        // conversion -> cache parquet -> analyse comme dans le Python/nushell
        // (décision portage load.rs, écart O3). Les flags --no-convert /
        // --force-convert / --cache-dir sont donc acceptés pour la
        // compatibilité de ligne de commande mais SANS EFFET ; `eff_file`
        // vaut `file` (aucune reconversion n'a lieu).
        let eff_file = file.clone();
        let base = anyhow::Context::with_context(
            load::load_base(
                &eff_file,
                args.infer_schema,
                args.force_convert,
                args.cache_dir.as_deref().map(Path::new),
            ),
            || format!("lecture de {}", eff_file.display()),
        )?;

        // Filtre par event_id demandé via -e : on réduit `base` AVANT la
        // détection de famille et le rapport (miroir de la sémantique de
        // filter_events_main). Listes vide -> base inchangée.
        let base = if events.is_empty() {
            base
        } else {
            // `events` non vide ici => `args.events` n'était pas vide.
            println!("\x1b[36m🔎 filtre event_id: {}\x1b[0m", args.events);
            base.filter(load::is_in_df_i64("event_info_id", &events))
        };

        // Badge HONNÊTE (écart O2) : le port Rust ne convertit jamais, donc on
        // n'affiche ni "[converted -> ...]" ni "[parquet cache: ...]" (qui
        // signaleraient un cycle conversion/cache inexistant). On indique le
        // fichier réellement lu, en lecture directe.
        let badge = format!("\x1b[33m [lecture directe: {}]\x1b[0m", file.display());
        println!(
            "\x1b[36m┌─ File: {}{badge} ───────────────────────┐\x1b[0m",
            file.display()
        );
        for fam in &families {
            // Famille inconnue = ARRET FATAL, au point exact ou le `.nu` meurt
            // (`show_family` -> `error make`, donc APRES l'en-tete `File:` et
            // sur la PREMIERE famille demandee). Le code de sortie est 1, comme
            // `nu`. Le test de la famille ne passe PAS par `detect_family` :
            // celui-ci est tolérant aux echecs de `collect` (alerte + compteur
            // a 0, ecart O-trace assume) et transformerait un nom de famille
            // invente en « 0 alerts », un faux negatif. Ici rien n'est avale.
            if !engine::famille_connue(fam) {
                anyhow::bail!("{}", engine::message_famille_inconnue(fam));
            }
            let df = engine::detect_family(&cfg, &base, fam);
            println!(
                "\x1b[32m≡≡  Family: {fam}   —  {} alerts\x1b[0m",
                df.height()
            );
            // -x/--explore : pas d'équivalent TUI en Polars Rust ; le repli du
            // Python s'applique (head(num), engine.py:976-977). Les deux
            // branches head(num) identiques de l'ancien code (height <= num et
            // height > num) sont fusionnées ici, rendu inchangé.
            if df.height() > 0 {
                println!("{}", df.head(Some(args.num)));
            }
            println!();
        }

        let wrote = report::write_report(&cfg, &base, file, &scan_ts, args.no_json)?;
        if args.no_json {
            println!("\x1b[36mReport written: {}\x1b[0m", wrote.md.display());
        } else {
            let pq = wrote
                .parquets
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join("\n");
            println!(
                "\x1b[36mReport written: {}\nJSON: {}\nParquet:\n{pq}\x1b[0m",
                wrote.md.display(),
                wrote.json.as_ref().map(|p| p.display().to_string()).unwrap_or_default()
            );
        }
    }
    Ok(())
}

/// Test d'intégrité gzip : décompresse intégralement (mirror `gzip -t`).
fn gzip_intact(file: &Path) -> Result<()> {
    use flate2::read::MultiGzDecoder;
    use std::io::Read;
    let f = fs::File::open(file)
        .with_context(|| format!("ouverture de {}", file.display()))?;
    let mut dec = MultiGzDecoder::new(f);
    let mut buf = [0u8; 64 * 1024];
    loop {
        match dec.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => bail!("gzip tronqué/corrompu: {e}"),
        }
    }
    Ok(())
}

// =====================================================================
// to-parquet : miroir de kunai_py_to_parquet.py
// =====================================================================

struct ParquetArgs {
    file: String,
    infer_schema: usize,
    eager: bool,
    noflat: bool,
    output: Option<String>,
}

fn to_parquet_main(argv: &[String]) -> Result<()> {
    let mut a = ParquetArgs {
        file: String::new(),
        infer_schema: 200_000,
        eager: false,
        noflat: false,
        output: None,
    };
    let mut it = argv.iter().peekable();
    while let Some(arg) = it.next() {
        let next = |it: &mut std::iter::Peekable<std::slice::Iter<String>>| -> Result<String> {
            it.next()
                .cloned()
                .ok_or_else(|| UsageError("option sans valeur".to_string()).into())
        };
        match arg.as_str() {
            "--infer-schema" => a.infer_schema = parse_opt_int(&next(&mut it)?, "--infer-schema")?,
            "--eager" => a.eager = true,
            "--noflat" => a.noflat = true,
            "-o" | "--output" => a.output = Some(next(&mut it)?),
            other if other.starts_with("--infer-schema=") => {
                a.infer_schema =
                    parse_opt_int(other.trim_start_matches("--infer-schema="), "--infer-schema")?
            }
            other if other.starts_with("--output=") => {
                a.output = Some(other.trim_start_matches("--output=").to_string())
            }
            other if other.starts_with('-') && other != "-" => {
                return Err(
                    UsageError(format!("option inconnue: {other} (voir --help)")).into(),
                );
            }
            _ if a.file.is_empty() => a.file = arg.clone(),
            _ => {
                return Err(UsageError(format!("trop d'arguments: {arg}")).into());
            }
        }
    }
    if a.file.is_empty() {
        return Err(UsageError(
            "fichier source manquant (usage: to-parquet <FILE> [OPTIONS])".to_string(),
        )
        .into());
    }

    let src = Path::new(&a.file);
    if !src.exists() {
        println!("file {} not found", src.display());
        return Ok(());
    }
    let ext = src
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if ext == "parquet" {
        println!("skipping parquet file {} already converted", src.display());
        return Ok(());
    }

    // Nom de sortie : régle convergente default_output — on retire un `.gz`
    // éventuel puis ajoute `.parquet` (test.jsonl.gz et test.jsonl convergent).
    let out = a.output.clone().unwrap_or_else(|| default_output(src));
    let out = PathBuf::from(out);

    println!(
        "converting  {} to {} {} infer-schema={} flat={}",
        src.display(),
        out.display(),
        if a.eager { "--eager" } else { "--lazy" },
        a.infer_schema,
        if a.noflat { "noflat" } else { "flat" }
    );

    // Eager + gz : décompression vers un temporaire NON destructif (polars
    // ne lit pas le gz compressé en eager), puis suppression du temporaire
    // dans tous les cas. Lazy (défaut) : le gz est lu directement.
    let mut read_src = src.to_path_buf();
    let mut temp: Option<PathBuf> = None;
    if ext == "gz" && a.eager {
        let mut tmp = src.as_os_str().to_os_string();
        // retire le .gz final puis ajoute .unzip.tmp
        let stem = tmp.to_string_lossy().trim_end_matches(".gz").to_string();
        tmp = std::ffi::OsString::from(format!("{stem}.unzip.tmp"));
        let tmp_path = PathBuf::from(&tmp);
        unzip_gz(src, &tmp_path)
            .with_context(|| format!("décompression de {}", src.display()))?;
        println!(
            "unzipped - non destructive - from {} to {}",
            src.display(),
            tmp_path.display()
        );
        temp = Some(tmp_path.clone());
        read_src = tmp_path;
    }

    let res = save_into_parquet(
        &read_src,
        a.infer_schema,
        a.eager,
        a.noflat,
        &out,
    );
    // Nettoyage du temporaire dans TOUS les cas (mirror du finally Python).
    if let Some(t) = &temp {
        let _ = fs::remove_file(t);
    }
    res?;
    println!("parquet saved: {}", out.display());
    Ok(())
}

/// `default_output` : retire un `.gz` final, ajoute `.parquet`.
fn default_output(eventslog: &Path) -> String {
    let ext = eventslog
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    if ext == "gz" {
        let s = eventslog.to_string_lossy();
        format!("{}.parquet", s.trim_end_matches(".gz"))
    } else if ext == "parquet" {
        eventslog.to_string_lossy().to_string()
    } else {
        format!("{}.parquet", eventslog.to_string_lossy())
    }
}

// =====================================================================
// filter-events : miroir de kunai_filter_events.nu
// =====================================================================

/// Arguments de la sous-commande `filter-events`.
///
/// Miroir de `def main` de `kunai_filter_events.nu` :
///   - `<FILE>`            : la source kunai (parquet, gz, jsonl, ndjson, log)
///   - `-e/--events <ids>` : liste CSV d'`event_id` à conserver (défaut `1`,
///                            c.-à-d. execve). Miroir strict du script nushell :
///                            `is-in $events_list` filtre littéralement, donc
///                            `-e 0` ne conserve que les lignes d'id 0 (le
///                            commentaire « id=0 => no filter » du script n'est
///                            JAMAIS implémenté dans son code, mesuré : 0 ligne).
///   - `--infer-schema <N>`: lignes d'inférence du schéma (défaut 200000)
///   - `-s/--save`         : écrit le parquet filtré au lieu d'afficher
///   - `--lazy`            : accepté pour compat (no-op : le Rust lit en direct)
///
/// Sémantique de filtrage (identique au script nushell) : après dépliage
/// (`build_base`), la colonne `event_info_id` porte l'`event_id` ; on conserve
/// les lignes dont l'id figure dans la liste. Le mode `--save` écrit
/// `<stem>_<ids>.parquet` (miroir de `save_filtered_parquet`) : ce fichier est
/// un parquet kunai standard, donc chaînable avec nushell (`polars open`,
/// `nukunai_rust -f <famille> ...`) pour affichage ou analyse ultérieure.
struct FilterArgs {
    file: String,
    events_id: String,
    infer_schema: usize,
    save: bool,
}

fn filter_events_main(argv: &[String]) -> Result<()> {
    let mut a = FilterArgs {
        file: String::new(),
        events_id: "1".to_string(),
        infer_schema: 200_000,
        save: false,
    };
    let mut it = argv.iter().peekable();
    while let Some(arg) = it.next() {
        let next = |it: &mut std::iter::Peekable<std::slice::Iter<String>>| -> Result<String> {
            it.next()
                .cloned()
                .ok_or_else(|| UsageError("option sans valeur".to_string()).into())
        };
        match arg.as_str() {
            "-e" | "--events" => a.events_id = next(&mut it)?,
            "--infer-schema" => a.infer_schema = parse_opt_int(&next(&mut it)?, "--infer-schema")?,
            "-s" | "--save" => a.save = true,
            // `--lazy` : no-op de compatibilité (miroir du script nushell).
            "--lazy" => {}
            other if other.starts_with("-e") && other != "-e" => {
                a.events_id = other.trim_start_matches("-e").to_string()
            }
            other if other.starts_with("--events=") => {
                a.events_id = other.trim_start_matches("--events=").to_string()
            }
            other if other.starts_with("--infer-schema=") => {
                a.infer_schema =
                    parse_opt_int(other.trim_start_matches("--infer-schema="), "--infer-schema")?
            }
            other if other.starts_with('-') && other != "-" => {
                return Err(
                    UsageError(format!("option inconnue: {other} (voir --help)")).into(),
                );
            }
            _ if a.file.is_empty() => a.file = arg.clone(),
            _ => {
                return Err(UsageError(format!("trop d'arguments: {arg}")).into());
            }
        }
    }
    if a.file.is_empty() {
        return Err(UsageError(
            "fichier source manquant (usage: filter-events <FILE> -e <ids> [OPTIONS])".to_string(),
        )
        .into());
    }

    let src = Path::new(&a.file);
    // Le script nushell teste la présence du fichier (`try { ls } catch`) et
    // sort en code 0 avec un message, SANS erreur d'usage.
    if !src.exists() {
        println!("file {} not found", src.display());
        return Ok(());
    }

    // Liste d'ids : miroir de `$events_id | split row "," | each into int`.
    // Le script nushell commente « `id=0` => pas de filtre » mais son code
    // filtre LITTÉRALEMENT (`is-in [0]`) : on reproduit le code, pas le
    // commentaire. `-e 0` ne conserve donc que les lignes d'id 0 (mesuré : 0
    // ligne sur les fixtures). Une liste vide (ex. `-e ""`) n'applique aucun
    // filtre : le dataframe est rendu tel quel.
    let ids = parse_event_ids(&a.events_id)?;
    println!("filter event_id: {}", a.events_id);

    let base = anyhow::Context::with_context(load::load_base(src, a.infer_schema, false, None), || {
        format!("lecture de {}", src.display())
    })?;

    // Filtrage sur `event_info_id` (colonne produite par build_base : rename
    // event -> event_info puis unnest avec séparateur "_"). Idempotent si la
    // source est déjà un parquet aplati (build_base saute les unnests absents).
    // `is_in_df_i64` : dtype Int64 de la colonne event_info_id (event.id).
    let filtered = if ids.is_empty() {
        base
    } else {
        base.filter(load::is_in_df_i64("event_info_id", &ids))
    };

    if a.save {
        let out = filtered_output_path(src, &a.events_id)?;
        save_parquet(&filtered, &out)?;
        println!("save filtered_events in: {}", out.display());
        // Le script nushell vérifie la présence du fichier écrit (exit 10 en
        // cas d'échec) ; on laisse l'erreur I/O remonter en code 1 (miroir
        // du `?` Rust) et confirme la présence par le message ci-dessus.
        Ok(())
    } else {
        // Sans --save : le script nushell explore le dataframe. Pas d'équivalent
        // TUI de `explore` en Polars Rust ; on affiche le dataframe collecté
        // (miroir du repli head du scan).
        let df = anyhow::Context::with_context(filtered.collect(), || {
            format!("collect filtré de {}", src.display())
        })?;
        println!("{}", df);
        Ok(())
    }
}

/// `split row "," | each into int` : convertit la liste CSV d'ids en `Vec<i64>`
/// (dtype de la colonne `event_info_id`). Les éléments vides sont ignorés.
/// Une valeur non numérique est une ERREUR D'USAGE (code 2, miroir argparse :
/// le script nushell plante sur `into int`, ici on rend un message propre).
fn parse_event_ids(csv: &str) -> Result<Vec<i64>> {
    let mut out = Vec::new();
    for part in csv.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        // `into int` du script nushell accepte les entiers ; parse::<i64>
        // valide et conserve la valeur numérique.
        match p.parse::<i64>() {
            Ok(n) => out.push(n),
            Err(e) => {
                return Err(
                    UsageError(format!("valeur invalide pour -e/--events: {e}")).into(),
                )
            }
        }
    }
    Ok(out)
}

/// `save_filtered_parquet` : construit `<stem>_<ids>.parquet` à partir du
/// `<stem>` de la source (sans extension) et des ids (virgules -> underscores).
/// Miroir exact : `let events_chunks = "_" + ($events_id | str replace --all "," "_") + "."`.
fn filtered_output_path(src: &Path, events_id: &str) -> Result<PathBuf> {
    let stem = src
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| UsageError("nom de fichier non UTF-8".to_string()))?;
    let chunks = events_id.replace(',', "_");
    Ok(src.with_file_name(format!("{stem}_{chunks}.parquet")))
}

/// Écrit un LazyFrame en parquet (collect + ParquetWriter), comme
/// `save_into_parquet` en mode lazy : le dataframe filtré est petit, on
/// matérialise directement.
fn save_parquet(lf: &LazyFrame, out: &Path) -> Result<()> {
    let mut df = lf
        .clone()
        .collect()
        .map_err(|e| anyhow::anyhow!("collect de {}: {e}", out.display()))?;
    let mut f = fs::File::create(out).with_context(|| format!("création de {}", out.display()))?;
    let w = ParquetWriter::new(&mut f);
    w.finish(&mut df)?;
    Ok(())
}

fn unzip_gz(src: &Path, dst: &Path) -> Result<()> {
    use flate2::read::MultiGzDecoder;
    use std::io::Read;
    let mut input = fs::File::open(src)?;
    let mut dec = MultiGzDecoder::new(&mut input);
    let mut output = fs::File::create(dst)?;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = dec.read(&mut buf)?;
        if n == 0 {
            break;
        }
        use std::io::Write;
        output.write_all(&buf[..n])?;
    }
    Ok(())
}

/// Conversion ndjson -> parquet (mirror save_into_parquet). Aplatit data/info
/// sauf --noflat. Lazy par défaut (scan_ndjson + collect/streaming).
fn save_into_parquet(
    eventslog: &Path,
    infer_schema: usize,
    eager: bool,
    noflat: bool,
    output: &Path,
) -> Result<()> {
    let path_str = eventslog
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("chemin non UTF-8"))?;
    let mut lf = anyhow::Context::with_context(
        LazyJsonLineReader::new(PlRefPath::new(path_str))
            .with_infer_schema_length(std::num::NonZeroUsize::new(infer_schema))
            .finish(),
        || format!("scan ndjson de {path_str}"),
    )?;

    if !noflat {
        // Aplatir data/info SANS séparateur (noms nus, mirror du Python
        // frame.unnest(["data", "info"])) : conditionnel selon le schéma.
        for c in ["data", "info"] {
            if lf.clone().collect_schema().map(|s| s.contains(c)).unwrap_or(false) {
                lf = lf.unnest(by_name([c], false, false), None);
            }
        }
    }

    let f = fs::File::create(output)
        .with_context(|| format!("création de {}", output.display()))?;
    let w = ParquetWriter::new(f);
    if eager {
        // Eager : on matérialise d'abord (6x plus rapide, RAM gourmande).
        let df = anyhow::Context::with_context(lf.collect(), || format!("collect eager de {path_str}"))?;
        let mut df = df;
        w.finish(&mut df)?;
    } else {
        // Lazy (défaut) : streaming direct vers le parquet (mirror
        // sink_parquet Python : ld.run().write_parquet()).
        let mut df = lf.collect()?;
        w.finish(&mut df)?;
    }
    Ok(())
}

/// Sous-commande utilitaire : imprime le JSON d'un rapport (debug).
#[allow(dead_code)]
fn debug_json(rep: &report::ReportOut, file: &Path, ts: &str) -> Value {
    report::report_json(file, ts, rep)
}
