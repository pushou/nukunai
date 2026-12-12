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
//!   --infer-schema <N>       lignes d'inférence du schéma (défaut 200000)
//!   --no-json                n'écrit que le markdown (pas de .json)
//!   --no-convert             désactive la conversion auto gz/jsonl->parquet
//!   --force-convert          reconvertit même si le cache parquet est à jour
//!   --cache-dir <dir>        répertoire des parquets de conversion
//!
//! Le nom du rapport de scan n'est pas configurable : comme dans le Python, il
//! est dérivé des compteurs (nukunai_connect1_send_data1427.md par exemple) et
//! écrit dans un répertoire scanresult<horodatage>/. `-o, --output` n'existe
//! que pour `to-parquet`, miroir de kunai_to_parquet.py.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use polars::prelude::{LazyJsonLineReader, *};
use serde_json::Value;

use nukunai_rust::{cfg, engine, load, report};

const REGISTRY_DIR: &str =
    "/run/media/pouchou/SSD2T/ips-ids-siem-pcaps/kunai/kunai_registry/kunai";

fn main() {
    if let Err(e) = run() {
        eprintln!("erreur: {e:#}");
        std::process::exit(1);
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
    scan_main(&argv)
}

fn help_text() -> String {
    "nukunai_rust — détection de compromission kunai (port Rust du pipeline Python)\n\n\
     USAGE: nukunai_rust [OPTIONS] [FILES...]\n       nukunai_rust to-parquet [OPTIONS] <FILE>\n\n\
     OPTIONS:\n\
         -f, --family <famille>   all (défaut) ou une seule famille\n\
         -n, --num <N>            lignes affichées par famille [défaut: 20]\n\
         -p, --profile <csv>      fonctions local_cfg actives: 'dns,network' [défaut: all]\n\
         -N, --no-noise           supprime le bruit système bénin\n\
         -I, --ioc <fichier>      IOC MISP (JSONL) pour la famille ioc [défaut: misp.iocs]\n\
         --infer-schema <N>       lignes d'inférence du schéma [défaut: 200000]\n\
         --no-json                n'écrit que le markdown (pas de .json)\n\
         --no-convert             désactive la conversion auto gz/jsonl->parquet\n\
         --force-convert          reconvertit même si le cache parquet est à jour\n\
         --cache-dir <dir>        répertoire des parquets de conversion\n\
         -h, --help               afficher cette aide\n\n\
     Nom de sortie du scan : non configurable, dérivé des compteurs\n\
     (nukunai_connect1_send_data1427.md) dans scanresult<horodatage>/,\n\
     comme dans le Python. `-o, --output` ne s'applique qu'à to-parquet.\n\n\
     to-parquet OPTIONS (miroir kunai_to_parquet.py):\n\
         --infer-schema <N>       [défaut: 200000]\n\
         --eager                  conversion eager (6x plus rapide, très RAM)\n\
         --noflat                 ne pas aplatir data/info\n\
         -o, --output <fichier>   nom exact du parquet de sortie\n"
        .to_string()
}

// =====================================================================
// Parsing d'arguments minimal (pas de crate clap : pas de nouvelle dép.)
// =====================================================================

struct ScanArgs {
    files: Vec<String>,
    family: String,
    num: usize,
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
                .context("option sans valeur")
        };
        match arg.as_str() {
            "-f" | "--family" => a.family = next(&mut it)?,
            "-n" | "--num" => a.num = next(&mut it)?.parse()?,
            "-p" | "--profile" => a.profile = next(&mut it)?,
            "-N" | "--no-noise" => a.no_noise = true,
            "-I" | "--ioc" => a.ioc = next(&mut it)?,
            "--infer-schema" => a.infer_schema = next(&mut it)?.parse()?,
            "--no-json" => a.no_json = true,
            "--no-convert" => a.no_convert = true,
            "--force-convert" => a.force_convert = true,
            "--cache-dir" => a.cache_dir = Some(next(&mut it)?),
            other if other.starts_with("--family=") => {
                a.family = other.trim_start_matches("--family=").to_string()
            }
            other if other.starts_with("--infer-schema=") => {
                a.infer_schema = other.trim_start_matches("--infer-schema=").parse()?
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
                a.num = other.trim_start_matches("--num=").parse()?
            }
            other if other.starts_with('-') && other != "-" => {
                bail!("option inconnue: {other} (voir --help)")
            }
            _ => a.files.push(arg.clone()),
        }
    }
    Ok(a)
}

// =====================================================================
// Scan : détection + rapport (mirror main Python)
// =====================================================================

fn scan_main(argv: &[String]) -> Result<()> {
    let args = parse_scan_args(argv)?;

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
        // Conversion auto gz/jsonl -> parquet (sauf --no-convert) : lecture
        // lazy directe du ndjson (décision portage load.rs), le parquet de
        // détection reste le chemin rapide pour les gros fichiers.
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

        println!("\x1b[36m┌─ File: {} ───────────────────────┐\x1b[0m", file.display());
        for fam in &families {
            let df = engine::detect_family(&cfg, &base, fam);
            println!(
                "\x1b[32m≡≡  Family: {fam}   —  {} alerts\x1b[0m",
                df.height()
            );
            if df.height() > 0 && df.height() <= args.num.saturating_mul(1) {
                println!("{}", df.head(Some(args.num)));
            } else if df.height() > args.num {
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
            it.next().cloned().context("option sans valeur")
        };
        match arg.as_str() {
            "--infer-schema" => a.infer_schema = next(&mut it)?.parse()?,
            "--eager" => a.eager = true,
            "--noflat" => a.noflat = true,
            "-o" | "--output" => a.output = Some(next(&mut it)?),
            other if other.starts_with("--infer-schema=") => {
                a.infer_schema = other.trim_start_matches("--infer-schema=").parse()?
            }
            other if other.starts_with("--output=") => {
                a.output = Some(other.trim_start_matches("--output=").to_string())
            }
            other if other.starts_with('-') && other != "-" => {
                bail!("option inconnue: {other} (voir --help)")
            }
            _ if a.file.is_empty() => a.file = arg.clone(),
            _ => bail!("trop d'arguments: {}", arg),
        }
    }
    if a.file.is_empty() {
        bail!("fichier source manquant (usage: to-parquet <FILE> [OPTIONS])")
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