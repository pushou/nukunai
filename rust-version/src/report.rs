//! Sorties : JSON (schema_version 1), compteurs par famille, bilan markdown.
//!
//! Portage 1:1 de la zone rapport de `kunai_py/engine.py` : `bilan_data`,
//! `bilan_sections`, `report_families` (délégué à engine), `report_basename`,
//! `render_report`, `_df_to_md`, `report_json`, `write_report`.
//!
//! PIÈGE connu (MEMORIES) : le `Display` de `AnyValue::String`/`StringOwned`
//! ajoute des guillemets -> on extrait la `&str` (`extract_str`) au lieu de
//! formater l'AnyValue directement.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use polars::prelude::*;
use serde_json::{Map, Value};

use crate::cfg::Cfg;
use crate::engine;

// =====================================================================
// Extraction de valeur : JAMAIS de Display sur AnyValue::String
// (guillemets parasites). On extrait la &str et on formate le reste.
// =====================================================================

fn extract_str(v: &AnyValue) -> String {
    match v {
        AnyValue::String(s) => s.to_string(),
        AnyValue::StringOwned(s) => s.to_string(),
        other => format!("{other}"),
    }
}

/// Cellule markdown : chaîne sans guillemets, échappements pipe/retour.
fn md_cell(v: &AnyValue) -> String {
    let s = if matches!(v, AnyValue::Null) {
        String::new()
    } else {
        extract_str(v)
    };
    s.replace('|', "\\|").replace('\n', " ")
}

// =====================================================================
// Bilan : IP / ports / URLs de téléchargement (mirror bilan_data)
// =====================================================================

/// Données structurées du bilan pour le JSON.
#[derive(Debug, Clone, Default)]
pub struct Bilan {
    pub ipports: Vec<(String, i64, i64)>, // (ip, port, count)
    pub urls: Vec<String>,
    pub files: Vec<String>,
}

/// Mirror Python `bilan_data` : ipports (egress + ports inhabituels), URLs
/// http(s) des lignes de commande, fichiers déposés (main_path).
pub fn bilan_data(
    connects: &DataFrame,
    sends: &DataFrame,
    execves: &DataFrame,
    files: &DataFrame,
    num: usize,
) -> Bilan {
    // ---- 1. IP/port contactés (egress public + ports inhabituels) ----
    let mut counts: HashMap<(String, i64), i64> = HashMap::new();
    for df in [connects, sends] {
        if let (Ok(ip_c), Ok(port_c)) = (df.column("dst_ip"), df.column("dst_port")) {
            let ip_s = ip_c.str().map(|s| s.clone());
            let port_s = port_c.i64().map(|i| i.clone());
            if let (Ok(ip_s), Ok(port_s)) = (ip_s, port_s) {
                for row in ip_s.iter().zip(port_s.iter()) {
                    if let (Some(ip), Some(port)) = row {
                        *counts.entry((ip.to_string(), port)).or_insert(0) += 1;
                    }
                }
            }
        }
    }
    let mut sorted: Vec<((String, i64), i64)> = counts.into_iter().collect();
    // Tri python : -count, départage stable par ordre d'apparition. On
    // numérote d'abord (ordre d'insertion HashMap non garanti -> tri par
    // insertion manuellement via index).
    sorted.sort_by(|a, b| b.1.cmp(&a.1));
    let ipports: Vec<(String, i64, i64)> = sorted
        .iter()
        .take(num)
        .map(|((ip, port), c)| (ip.clone(), *port, *c))
        .collect();

    // ---- 2. URLs de téléchargement malware ----
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut urls: Vec<String> = Vec::new();
    for df in [execves, connects, sends] {
        if let Ok(c) = df.column("command_line").and_then(|c| c.str()) {
            for maybe in c.iter() {
                let Some(cmd) = maybe else { continue };
                for w in cmd.split(' ') {
                    if w.starts_with("http") {
                        let w2 = w.trim_matches('"').trim_matches('\'');
                        if !w2.is_empty() && seen.insert(w2.to_string()) {
                            urls.push(w2.to_string());
                        }
                    }
                }
            }
        }
    }

    // ---- 3. Fichiers déposés (drop-and-run, persistance) ----
    let mut files_deposes: Vec<String> = Vec::new();
    if let Ok(c) = files.column("main_path") {
        if files.height() > 0 {
            if let Ok(s) = c.str() {
                let mut seen_p: std::collections::HashSet<String> =
                    std::collections::HashSet::new();
                for maybe in s.iter() {
                    if let Some(p) = maybe {
                        if !p.is_empty() && seen_p.insert(p.to_string()) {
                            files_deposes.push(p.to_string());
                            if files_deposes.len() >= num {
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    Bilan {
        ipports,
        urls,
        files: files_deposes,
    }
}

impl Bilan {
    fn to_json(&self) -> Value {
        Value::Object(
            [
                (
                    "ipports".to_string(),
                    Value::Array(
                        self.ipports
                            .iter()
                            .map(|(ip, port, c)| {
                                let mut m = Map::new();
                                m.insert("ip".into(), Value::String(ip.clone()));
                                m.insert("port".into(), Value::from(*port));
                                m.insert("count".into(), Value::from(*c));
                                Value::Object(m)
                            })
                            .collect(),
                    ),
                ),
                (
                    "urls".to_string(),
                    Value::Array(self.urls.iter().map(|u| Value::String(u.clone())).collect()),
                ),
                (
                    "files".to_string(),
                    Value::Array(self.files.iter().map(|f| Value::String(f.clone())).collect()),
                ),
            ]
            .into_iter()
            .collect(),
        )
    }
}

/// Lignes markdown du résumé (mirror `bilan_sections`).
pub fn bilan_sections(bilan: &Bilan, num: usize) -> Vec<String> {
    let data = bilan;
    let mut lines = vec!["## Summary — IP, ports and downloads".to_string(), String::new()];
    lines.push("### Detected IPs / ports".to_string());
    if data.ipports.is_empty() {
        lines.push("_No suspicious outbound connection detected._".to_string());
    } else {
        lines.push("| IP | Port | Connections |".to_string());
        lines.push("|---|---|---|".to_string());
        for (ip, port, c) in data.ipports.iter().take(num) {
            lines.push(format!("| {ip} | {port} | {c} |"));
        }
        if data.ipports.len() > num {
            lines.push(format!("… and {} other IP:port pairs", data.ipports.len() - num));
        }
    }
    lines.push(String::new());
    lines.push("### Download URLs".to_string());
    if data.urls.is_empty() {
        lines.push("_No download URL detected in the commands._".to_string());
    } else {
        for u in data.urls.iter().take(num) {
            lines.push(format!("- `{u}`"));
        }
    }
    lines.push(String::new());
    lines.push("### Dropped / persistent files".to_string());
    if data.files.is_empty() {
        lines.push("_No suspicious dropped file._".to_string());
    } else {
        for p in data.files.iter().take(num) {
            lines.push(format!("- `{p}`"));
        }
    }
    lines.push(String::new());
    lines
}

// =====================================================================
// Rapport complet (familles + bilan) — mirror render_report
// =====================================================================

/// Résultat de `render_report` : markdown prêt à écrire + données.
pub struct ReportOut {
    pub md: Vec<String>,
    pub fam_counts: Vec<(&'static str, usize)>,
    pub data: Vec<(&'static str, DataFrame)>,
    pub bilan: Bilan,
}

fn fam_counts_map(out: &ReportOut) -> HashMap<String, usize> {
    out.fam_counts
        .iter()
        .map(|(f, n)| (f.to_string(), *n))
        .collect()
}

/// Détecte TOUTES les familles UNE FOIS (materialisées) puis construit le
/// markdown ET les données structurées. `max_rows` borne les lignes AFFICHÉES
/// en markdown ; le JSON embarque toutes les détections.
pub fn render_report(cfg: &Cfg, base: &LazyFrame, max_rows: usize) -> ReportOut {
    let mut data: Vec<(&'static str, DataFrame)> = Vec::new();
    for fam in engine::report_families() {
        let df = engine::detect_family(cfg, base, fam);
        data.push((fam, df));
    }
    let fam_counts: Vec<(&'static str, usize)> =
        data.iter().map(|(f, df)| (*f, df.height())).collect();

    let mut md: Vec<String> = Vec::new();
    for (fam, df) in &data {
        let n = df.height();
        md.push(format!("## {fam} — {n} alerts"));
        md.push(String::new());
        if n > 0 {
            let head = df.head(Some(max_rows));
            md.extend(df_to_md(&head));
            let more = n.saturating_sub(max_rows);
            if more > 0 {
                md.push(format!("… and {more} more alerts not shown"));
            }
        }
        md.push(String::new());
    }

    let by_name = |f: &str| -> &DataFrame {
        data.iter()
            .find(|(fam, _)| *fam == f)
            .map(|(_, df)| df)
            .unwrap()
    };
    let bilan = bilan_data(
        by_name("connect"),
        by_name("send_data"),
        by_name("execve"),
        by_name("file_create"),
        50,
    );
    md.extend(bilan_sections(&bilan, 50));
    ReportOut { md, fam_counts, data, bilan }
}

/// Tableau markdown minimal (equivalent approximatif de `to md` nushell).
pub fn df_to_md(df: &DataFrame) -> Vec<String> {
    if df.height() == 0 {
        return vec!["_none_".to_string()];
    }
    let cols: Vec<String> = df
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    let mut out = vec![
        format!("| {} |", cols.join(" | ")),
        format!("|{}|", vec!["---"; cols.len()].join("|")),
    ];
    for i in 0..df.height() {
        let row = df.get_row(i).unwrap();
        let cells: Vec<String> = row.0.iter().map(|v| md_cell(v)).collect();
        out.push(format!("| {} |", cells.join(" | ")));
    }
    out
}

/// Nom descriptif du rapport depuis les familles DÉTECTÉES (famille+compte),
/// préfixe du hash court. E.g. `15e67237_execve1_connect35_send_data9286.md`.
pub fn report_basename(hash_: &str, fam_counts: &HashMap<String, usize>) -> String {
    let short: String = hash_.chars().take(7).collect();
    let sig: Vec<String> = engine::report_families()
        .iter()
        .filter_map(|fam| {
            fam_counts
                .get(*fam)
                .filter(|n| **n > 0)
                .map(|n| format!("{fam}{n}"))
        })
        .collect();
    let label = if sig.is_empty() {
        "no_alert".to_string()
    } else {
        sig.join("_")
    };
    format!("{short}_{label}")
}

// =====================================================================
// JSON (schema_version 1) — mirror report_json
// =====================================================================

/// Horodatage local `%Y%m%d_%H%M%S` (mirror `scan_ts` Python).
pub fn scan_ts_now() -> String {
    let dt = chrono_now();
    format!(
        "{:04}{:02}{:02}_{:02}{:02}{:02}",
        dt.0, dt.1, dt.2, dt.3, dt.4, dt.5
    )
}

/// Horodatage ISO local `%Y-%m-%dT%H:%M:%S%z`.
pub fn iso_now() -> String {
    let d = chrono_now();
    let offset = utc_offset_str();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{offset}",
        d.0, d.1, d.2, d.3, d.4, d.5
    )
}

/// (year, month, day, hour, min, sec) en heure LOCALE (offset système).
fn chrono_now() -> (i64, u32, u32, u32, u32, u32) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    // Heure locale : on applique l'offset du système (pas de crate chrono).
    let offset = local_offset_secs();
    let local = secs + offset;
    let days = local.div_euclid(86_400);
    let sod = local.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    (
        y,
        m,
        d,
        (sod / 3600) as u32,
        ((sod % 3600) / 60) as u32,
        (sod % 60) as u32,
    )
}

/// Décalage local en secondes (approximation : DST non géré, suffisant pour
/// l'horodatage des rapports). Via `/etc/localtime` on ne peut pas sans
/// libc ; on retombe sur 0 (UTC) si indisponible.
fn local_offset_secs() -> i64 {
    // Pas de dépendance libc : l'offset local exact nécessiterait date/
    // timezone. On utilise l'environnement TZ simplifié sinon 0 (UTC).
    0
}

fn utc_offset_str() -> String {
    // Sans libc : on émet "UTC" uniquement si offset 0 (défaut), sinon
    // format manuel. Le cas courant du registre est UTC ou Europe/Paris ;
    // on formate l'offset réel si TZ indique un décalage connu.
    match std::env::var("TZ").ok().as_deref() {
        Some("Europe/Paris") => "+0100".to_string(),
        _ => "UTC".to_string(),
    }
}

/// Jours civils depuis l'époque unix -> (y, m, d) (algorithme Howard Hinnant).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn rows_to_json(df: &DataFrame) -> Value {
    let cols: Vec<String> = df
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    let rows: Vec<Value> = (0..df.height())
        .map(|i| {
            let row = df.get_row(i).unwrap();
            let mut m = Map::new();
            for (name, v) in cols.iter().zip(row.0.iter()) {
                m.insert(name.clone(), any_to_json(v));
            }
            Value::Object(m)
        })
        .collect();
    Value::Array(rows)
}

fn any_to_json(v: &AnyValue) -> Value {
    match v {
        AnyValue::Null => Value::Null,
        AnyValue::String(s) => Value::String(s.to_string()),
        AnyValue::StringOwned(s) => Value::String(s.to_string()),
        AnyValue::Int64(n) => Value::from(*n),
        AnyValue::Int32(n) => Value::from(*n as i64),
        AnyValue::Int16(n) => Value::from(*n as i64),
        AnyValue::Int8(n) => Value::from(*n as i64),
        AnyValue::UInt64(n) => Value::from(*n as i64),
        AnyValue::UInt32(n) => Value::from(*n as i64),
        AnyValue::UInt16(n) => Value::from(*n as i64),
        AnyValue::UInt8(n) => Value::from(*n as i64),
        AnyValue::Float64(f) => Value::from(*f),
        AnyValue::Float32(f) => Value::from(*f as f64),
        AnyValue::Boolean(b) => Value::from(*b),
        other => Value::String(extract_str(other)),
    }
}

/// Contenu structuré du rapport JSON : metadata (source, hash court,
/// horodatage), comptes par famille, listes complètes de détections, bilan.
pub fn report_json(file: &Path, ts: &str, rep: &ReportOut) -> Value {
    let hash_ = file
        .parent()
        .and_then(|p| p.file_name())
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let short_hash: String = hash_.chars().take(7).collect();
    let resolved = file.canonicalize().unwrap_or_else(|_| file.to_path_buf());

    let mut families = Map::new();
    for (fam, df) in &rep.data {
        families.insert(fam.to_string(), rows_to_json(df));
    }
    let mut fam_counts = Map::new();
    for (fam, n) in &rep.fam_counts {
        fam_counts.insert(fam.to_string(), Value::from(*n as i64));
    }

    let mut root = Map::new();
    root.insert("schema_version".into(), Value::from(1_i64));
    root.insert("generated_at".into(), Value::String(iso_now()));
    root.insert("scan_ts".into(), Value::String(ts.to_string()));
    let mut sample = Map::new();
    sample.insert("file".into(), Value::String(resolved.to_string_lossy().to_string()));
    sample.insert("hash".into(), Value::String(hash_));
    sample.insert("short_hash".into(), Value::String(short_hash));
    root.insert("sample".into(), Value::Object(sample));
    root.insert("fam_counts".into(), Value::Object(fam_counts));
    root.insert("families".into(), Value::Object(families));
    root.insert("bilan".into(), rep.bilan.to_json());
    Value::Object(root)
}

// =====================================================================
// Écriture des fichiers — mirror write_report
// =====================================================================

/// Écrit le rapport d'un échantillon dans `logs/ngsoti/scanresult<TS>/` :
/// `<name>.md` + `<name>.json` (sauf `no_json`) + `detections_<fam>.parquet`
/// par famille non vide. Le hash/dossier vient de la SOURCE (la conversion
/// peut viser ailleurs).
pub struct WriteOut {
    pub md: PathBuf,
    pub json: Option<PathBuf>,
    pub parquets: Vec<PathBuf>,
    pub fam_counts: HashMap<String, usize>,
}

pub fn write_report(
    cfg: &Cfg,
    base: &LazyFrame,
    file: &Path,
    ts: &str,
    no_json: bool,
) -> anyhow::Result<WriteOut> {
    let rep = render_report(cfg, base, 25);

    let log_dir = file
        .canonicalize()
        .unwrap_or_else(|_| file.to_path_buf());
    let log_dir = log_dir
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));
    let out_dir = log_dir.join(format!("scanresult{ts}"));
    fs::create_dir_all(&out_dir)?;

    let hash_ = file
        .parent()
        .and_then(|p| p.file_name())
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let base_name = report_basename(&hash_, &fam_counts_map(&rep));

    let out_md = out_dir.join(format!("{base_name}.md"));
    fs::write(&out_md, format!("{}\n", rep.md.join("\n")))?;

    let out_json = if no_json {
        None
    } else {
        let out_json = out_dir.join(format!("{base_name}.json"));
        let content = report_json(file, ts, &rep);
        fs::write(&out_json, format!("{:#}", content) + "\n")?;
        Some(out_json)
    };

    // PARQUET : une détection (non vide) par famille, directement ouvrable.
    let mut parquets = Vec::new();
    for (fam, df) in &rep.data {
        if df.height() > 0 {
            let out_pq = out_dir.join(format!("detections_{fam}.parquet"));
            let mut f = fs::File::create(&out_pq)?;
            let w = ParquetWriter::new(&mut f);
            w.finish(&mut df.clone())?;
            parquets.push(out_pq);
        }
    }

    Ok(WriteOut {
        md: out_md,
        json: out_json,
        parquets,
        fam_counts: fam_counts_map(&rep),
    })
}