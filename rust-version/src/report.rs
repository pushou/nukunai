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
        // Mirror Python `str(v)` : un booléen Python se rend "True"/"False"
        // (et non "true"/"false" comme le `Display` de Rust). Python
        // `_df_to_md` fait `str(v)` sur chaque cellule, donc un booléen d'un
        // DataFrame polars doit donner "True"/"False" dans le markdown.
        AnyValue::Boolean(b) => if *b { "True".to_string() } else { "False".to_string() },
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
    // Comptage AVEC index d'insertion GLOBAL : le tri Python est STABLE
    // (sorted(..., key=-count) départage par ordre d'apparition). Un HashMap
    // Rust n'ordonne pas les clés, on numérote donc chaque paire à sa première
    // apparition PUIS on trie (count desc, index asc) pour reproduire ce
    // départage déterministe.
    //
    // IMPORTANT (mirror Python engine.py:1000-1010) : Python construit UNE
    // seule liste aplatie `ipports` sur (connects, sends), puis compte dans un
    // dict dont l'ordre d'insertion = première apparition dans cette liste
    // APLATIE. L'index de départage doit donc être GLOBAL (pas remis à 0 pour
    // `sends`) : on incrémente `seq` à chaque paire de la liste aplatie,
    // doublons compris (mirror de `iter_rows()` qui itère toutes les lignes).
    let mut counts: HashMap<(String, i64), (i64, usize)> = HashMap::new();
    let mut seq: usize = 0;
    for df in [connects, sends] {
        if let (Ok(ip_c), Ok(port_c)) = (df.column("dst_ip"), df.column("dst_port")) {
            let ip_s = ip_c.str().map(|s| s.clone());
            let port_s = port_c.i64().map(|i| i.clone());
            if let (Ok(ip_s), Ok(port_s)) = (ip_s, port_s) {
                for row in ip_s.iter().zip(port_s.iter()) {
                    if let (Some(ip), Some(port)) = row {
                        let entry = counts.entry((ip.to_string(), port)).or_insert((0, seq));
                        entry.0 += 1;
                    }
                    seq += 1;
                }
            }
        }
    }
    // Tri python : -count, départage stable par ordre d'apparition (index).
    let mut sorted: Vec<((String, i64), (i64, usize))> = counts.into_iter().collect();
    sorted.sort_by(|a, b| b.1 .0.cmp(&a.1 .0).then(a.1 .1.cmp(&b.1 .1)));
    let ipports: Vec<(String, i64, i64)> = sorted
        .iter()
        .take(num)
        .map(|((ip, port), (c, _))| (ip.clone(), *port, *c))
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

/// Décalage local en secondes, SANS dépendance externe (libc/chrono sont
/// transitifs, donc non déclarables sans toucher Cargo.toml). Mirror de
/// `datetime.now().astimezone()` qui lit la timezone RÉELLE du système :
/// 1. `TZ=+HH[:MM]` / `TZ=-HH[:MM]` : décalage explicite ;
/// 2. `TZ=Zone/Région` : lecture du tzfile `/usr/share/zoneinfo/<TZ>` (TZif) ;
/// 3. sinon : lecture de `/etc/localtime` (tzfile TZif de la machine) ;
/// 4. fallback : `date +%z` (universel, couvre les tzfile exotiques que le
///    parseur TZif ne saurait pas lire), puis 0 (UTC) en dernier recours.
///
/// Le parseur TZif suit la RFC 8536 (v1/v2/v3) : header 44 octets, bloc v1
/// (ttinfo 12 o), puis bloc v2+ (ttinfo 9 o, transitions 8 o) trouvé via son
/// propre magic. Le DST est pris en compte (on choisit la dernière transition
/// <= maintenant et son `utoff`).
fn local_offset_secs() -> i64 {
    let tz = std::env::var("TZ").unwrap_or_default();
    if !tz.is_empty() {
        // Format explicite TZ=±HH[:MM]
        if let Some((sign, rest)) = tz
            .strip_prefix('-')
            .map(|r| (-1i64, r))
            .or_else(|| tz.strip_prefix('+').map(|r| (1i64, r)))
        {
            let mut parts = rest.split(':');
            let hh: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let mm: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            return sign * (hh * 3600 + mm * 60);
        }
        // Nom de zone : on tente de lire son tzfile.
        if let Some(off) = tzfile_offset(Path::new(&format!("/usr/share/zoneinfo/{tz}"))) {
            return off;
        }
        // Zone inconnue / tzfile illisible : on retombe sur la timezone système.
    }
    // Pas de TZ exploitable : on lit le tzfile de la machine.
    if let Some(off) = tzfile_offset(Path::new("/etc/localtime")) {
        return off;
    }
    // Fallback universel : `date +%z` (gère DST + tzfile exotiques).
    if let Some(off) = date_offset_fallback() {
        return off;
    }
    0
}

/// Lit un tzfile (TZif v1/v2/v3, RFC 8536) et renvoie le décalage UTC actif
/// (en secondes, DST inclus) pour l'instant présent. `None` si le fichier est
/// absent, pas un tzfile, ou si la structure n'est pas comprise.
///
/// Recette (validée sur /etc/localtime réel, Europe/Paris, 184 transitions) :
/// - La taille du bloc v1 se calcule par l'arithmétique du header, AVEC le
///   tableau d'index de transitions (1 octet/transition), sinon on décale :
///   `44 + time*4 + time*1 + type*6 + leap*8 + isstd + isut + charptr`.
/// - Le bloc v2+ (times en 8 octets) commence au magic suivant ; son layout est
///   `header(44) + leap*12 + time*8 + time*1(index) + type*6 + isstd + isut + charptr`.
/// - Pour `%z` il ne faut que `utoff` : on prend la dernière transition dont le
///   time <= now, on lit son index dans le tableau d'index, puis
///   `types[idx] -> utoff`. Pas besoin des flags isstd/isut ni des abréviations.
fn tzfile_offset(path: &Path) -> Option<i64> {
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() < 44 || &bytes[0..4] != b"TZif" {
        return None;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    // Header commun (44 octets) : magic(4) + version(1) + reserved(15)
    // + isutcnt(4) + isstdcnt(4) + leapcnt(4) + timecnt(4) + typecnt(4)
    // + charptrsize(4). Les counts sont en big-endian, aux bytes 20..44.
    fn header(b: &[u8], off: usize) -> Option<[i64; 6]> {
        if b.len() < off + 44 {
            return None;
        }
        let be = |i: usize| {
            let o = off + 20 + i * 4;
            i32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]) as i64
        };
        Some([be(0), be(1), be(2), be(3), be(4), be(5)])
    }

    // Localisation du bloc v2+ : on calcule d'abord la taille du bloc v1 par
    // l'arithmétique du header (AVEC le tableau d'index de transitions, 1 o./trans).
    // Un tzfile v4 réinstalle un magic TZif dans un footer ; rfind pointerait sur
    // ce footer. On garde donc l'arithmétique en méthode principale, et on ne
    // retombe sur `find_tzif` (rfind) que si l'arithmétique ne tombe pas sur un
    // magic "TZif" (tzfile exotique/variant).
    let h1 = header(&bytes, 0)?;
    let [isut1, isstd1, leap1, time1, type1, charptr1] = h1;
    let v2: usize = if isut1 >= 0
        && isstd1 >= 0
        && leap1 >= 0
        && time1 >= 0
        && type1 >= 0
        && charptr1 >= 0
    {
        let cand = 44
            + time1 as usize * 4 // trans_times v1 (4 o.)
            + time1 as usize * 1 // tableau d'index de transitions (1 o./trans)
            + type1 as usize * 6 // ttinfo v1 (6 o.)
            + leap1 as usize * 8 // leap seconds v1 (8 o.)
            + isstd1 as usize
            + isut1 as usize
            + charptr1 as usize;
        if cand + 4 <= bytes.len() && &bytes[cand..cand + 4] == b"TZif" {
            cand
        } else {
            // Repli : localisation par rfind avec validation des counts.
            find_tzif(&bytes, 44)?
        }
    } else {
        find_tzif(&bytes, 44)?
    };

    let h2 = header(&bytes, v2)?;
    let [isut2, isstd2, leap2, timecnt2, typecnt2, charptr2] = h2;
    if isut2 < 0 || isstd2 < 0 || leap2 < 0 || timecnt2 < 0 || typecnt2 < 0 || charptr2 < 0 {
        return None;
    }
    let leap2 = leap2 as usize;
    let timecnt2 = timecnt2 as usize;
    let typecnt2 = typecnt2 as usize;

    // Bloc v2+ : header(44) + leap*12 + trans_times(8*time) + index(1*time)
    // + ttinfo(6*type) + isstd + isut + charptr.
    let base = v2 + 44;
    let trans_off = base + leap2 * 12; // times : 8 octets BE (i64)
    let idx_off = trans_off + timecnt2 * 8; // index : 1 octet par transition
    let tti_off = idx_off + timecnt2 * 1; // ttinfo : 6 octets (utoff i32 BE, isdst u8, abbrind u8)

    // ttinfo -> utoff, en bornant `idx` par typecnt2 (sécurité si transition corrompue).
    let utoff_at = |idx: i64| -> Option<i64> {
        if idx < 0 || idx as usize >= typecnt2 {
            return None;
        }
        let o = tti_off + (idx as usize) * 6;
        if bytes.len() < o + 4 {
            return None;
        }
        Some(i32::from_be_bytes([bytes[o], bytes[o + 1], bytes[o + 2], bytes[o + 3]]) as i64)
    };

    // Dernière transition dont le time <= now (les transitions sont triées
    // chronologiquement). On lit le time (8 o. BE), puis l'index (1 o.) qui
    // désigne le type actif pour cette transition.
    let mut active_idx: i64 = 0;
    for i in 0..timecnt2 {
        let to = trans_off + i * 8;
        if bytes.len() < to + 8 || bytes.len() < idx_off + i {
            break;
        }
        let t = i64::from_be_bytes([
            bytes[to], bytes[to + 1], bytes[to + 2], bytes[to + 3], bytes[to + 4], bytes[to + 5],
            bytes[to + 6], bytes[to + 7],
        ]);
        if t <= now {
            active_idx = bytes[idx_off + i] as i64;
        } else {
            break;
        }
    }
    // Sans transitions : le type actif est le premier type (convention tzfile).
    if timecnt2 == 0 {
        active_idx = 0;
    }
    utoff_at(active_idx)
}

/// Renvoie l'index du prochain magic "TZif" à partir de `from`, en évitant les
/// faux positifs dans les données : on exige que l'en-tête suivant (à `idx+44`)
/// ait des counts plausibles (typecnt/timecnt/leapcnt bornés).
fn find_tzif(b: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    while i + 44 <= b.len() {
        if &b[i..i + 4] == b"TZif" {
            // Valide l'en-tête : counts plausibles (évite les faux positifs
            // dans les données). On lit les 6 counts BE à i+20..i+44.
            let be = |k: usize| {
                i32::from_be_bytes([b[i + 20 + k * 4], b[i + 21 + k * 4], b[i + 22 + k * 4], b[i + 23 + k * 4]]) as i64
            };
            let isut = be(0);
            let isstd = be(1);
            let leap = be(2);
            let timecnt = be(3);
            let typecnt = be(4);
            let charptr = be(5);
            if isut >= 0
                && isstd >= 0
                && leap >= 0
                && timecnt >= 0
                && timecnt <= 100_000
                && typecnt >= 0
                && typecnt <= 1000
                && charptr >= 0
                && charptr <= 256
            {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

/// Fallback universel : exécute `date +%z` et renvoie le décalage en secondes.
/// Couvre les tzfile exotiques (certaines distributions) que le parseur TZif
/// ne saurait pas lire, sans ajouter de dépendance.
fn date_offset_fallback() -> Option<i64> {
    let out = std::process::Command::new("date").arg("+%z").output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?;
    let s = s.trim();
    // Format POSIX : ±HHMM (ou ±HH:MM selon implémentation).
    let s = s.replace(':', "");
    if s.len() < 5 {
        return None;
    }
    let sign = match s.as_bytes()[0] {
        b'+' => 1i64,
        b'-' => -1i64,
        _ => return None,
    };
    let hh: i64 = s[1..3].parse().ok()?;
    let mm: i64 = s[3..5].parse().ok()?;
    Some(sign * (hh * 3600 + mm * 60))
}

/// Suffixe `%z` de l'heure locale : `+HHMM`/`-HHMM` si décalage non nul,
/// sinon `UTC` (mirror du rendu Python `%z` pour un offset nul).
fn utc_offset_str() -> String {
    let off = local_offset_secs();
    if off == 0 {
        return "UTC".to_string();
    }
    let sign = if off > 0 { '+' } else { '-' };
    let a = off.abs();
    format!("{sign}{:02}{:02}", a / 3600, (a % 3600) / 60)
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

/// Sérialise un `serde_json::Value` exactement comme Python
/// `json.dumps(value, indent=1, ensure_ascii=False)` (engine.py:1192) :
/// - indentation d'1 espace par niveau ;
/// - objet/tableau vide sur une seule ligne (`{}` / `[]`) ;
/// - booléens `true`/`false`, `null` ;
/// - chaînes échappées comme JSON (guillemets, antislash, contrôle) mais
///   SANS `\uxxxx` pour les non-ASCII (ensure_ascii=False -> UTF-8 brut) ;
/// - flottants : rendu `repr` le plus court (ryu de serde_json, aligné sur
///   `repr(float)` de Python pour les valeurs usuelles).
/// `depth` est le niveau d'imbrication courant (0 = racine).
fn py_json_dump(v: &Value, depth: usize) -> String {
    let pad = " ".repeat(depth);
    let pad_in = " ".repeat(depth + 1);
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => {
            if *b {
                "true"
            } else {
                "false"
            }
            .to_string()
        }
        Value::Number(n) => n.to_string(),
        Value::String(s) => py_json_string(s),
        Value::Array(arr) => {
            if arr.is_empty() {
                return "[]".to_string();
            }
            let mut out = String::from("[\n");
            for (i, item) in arr.iter().enumerate() {
                out.push_str(&pad_in);
                out.push_str(&py_json_dump(item, depth + 1));
                if i + 1 < arr.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&pad);
            out.push(']');
            out
        }
        Value::Object(map) => {
            if map.is_empty() {
                return "{}".to_string();
            }
            let mut out = String::from("{\n");
            for (i, (k, val)) in map.iter().enumerate() {
                out.push_str(&pad_in);
                out.push_str(&py_json_string(k));
                out.push_str(": ");
                out.push_str(&py_json_dump(val, depth + 1));
                if i + 1 < map.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&pad);
            out.push('}');
            out
        }
    }
}

/// Échappe une chaîne comme JSON (guillemets, antislash, contrôles) sans
/// `\uxxxx` pour les non-ASCII (ensure_ascii=False). Les caractères de
/// contrôle < 0x20 sans forme courte sont échappés `\uxxxx`.
fn py_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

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

    // Mirror Python : log_dir = Path(file).resolve().parent.PARENT (le dossier
    // hash du registre est le parent ; scanresult<TS> se crée à côté, dans le
    // grand-parent). Le hash/dossier vient de la SOURCE.
    let log_dir = file
        .canonicalize()
        .unwrap_or_else(|_| file.to_path_buf());
    let log_dir = log_dir
        .parent()
        .and_then(|p| p.parent())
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
        // Mirror Python `json.dump(..., indent=1, ensure_ascii=False, default=str)`
        // (engine.py:1192) : indentation 1 espace, tableaux/objets vides sur une
        // seule ligne (`[]`/`{}`), booléens en `true`/`false` minuscules, et
        // **aucun saut de ligne final** — `json.dump` n'en écrit pas, à la
        // différence du `.md` dont le Python termine bien par `"\n"`
        // (engine.py:1185). Le rapport de référence fait 551 447 octets et se
        // termine par `}` ; un `\n` ajouté ici romprait le byte-à-byte.
        fs::write(&out_json, py_json_dump(&content, 0))?;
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
