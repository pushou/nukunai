//! Port de `kunai_py/engine.py` (zone chargement) : `load_base`, `build_base`,
//! `empty_like`, `has_events`, `unnestif`, `cols_keep`, `normalize_mapped` et
//! les helpers génériques (`is_in_df`, `starts_with_any`, `contains_any`,
//! `not_legit`, `is_private_dst`, `is_wildcard_dst`).
//!
//! DECISION portage : le chemin Python `.gz/.jsonl -> .parquet` (subprocess
//! `kunai_py_to_parquet.py`, cache mtime) est REMPLACE par une lecture lazy
//! directe du ndjson via polars (`LazyJsonLineReader`). Le ndjson brut est
//! d'abord déplié `data`/`info` SANS séparateur (noms nus, calquant
//! `save_into_parquet` : `frame.unnest(["data", "info"])`), puis `build_base`
//! déplie `event_info`/`host`/`task`/`parent_task` avec le séparateur `"_"`
//! (mirror `_read_ndjson`/`build_base` Python), d'où les noms `task_name`,
//! `host_name`, `event_info_name` que consomment le reste du moteur.
//! (`ensure_parquet` convertit toujours en parquet d'abord, donc le chemin
//! parquet vu par le moteur expose déjà ces noms aplatis.)

use std::path::Path;

use polars::lazy::frame::{LazyFileListReader, LazyJsonLineReader};
use polars::prelude::*;

use crate::cfg::Cfg;

/// Ouvre `file` en LazyFrame (mirror de `_read_ndjson` + `load_base`).
///
/// - `.parquet` : scan direct (déjà aplati : data/info dépliés).
/// - `.jsonl` / `.gz` / … : lecture ndjson lazy puis dépliage de `data`/`info`
///   avec séparateur "_" (mirror `_read_ndjson`), puis `build_base`.
pub fn load_base(
    file: &Path,
    infer_schema: usize,
    _force: bool,
    _cache_dir: Option<&Path>,
) -> PolarsResult<LazyFrame> {
    // Dispatch par extension (ext = suffixe sans le point, cf. Python).
    let ext = file
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    // PlRefPath : pas de From<PathBuf>, on passe par to_str().
    let path_str = file
        .to_str()
        .ok_or_else(|| PolarsError::ComputeError("chemin non UTF-8".into()))?;

    let mut lf = if ext == "parquet" {
        LazyFrame::scan_parquet(PlRefPath::new(path_str), ScanArgsParquet::default())?
    } else {
        // .jsonl / .jsonl.gz / .json / tout le reste : ndjson (gzip détecté).
        LazyJsonLineReader::new(PlRefPath::new(path_str))
            .with_infer_schema_length(std::num::NonZeroUsize::new(infer_schema))
            .finish()?
    };

    // Ndjson brut : déplier data/info SANS séparateur (noms nus, mirror du
    // convertisseur Python `frame.unnest(["data", "info"])`). Conditionnel
    // (colonne absente -> skip) via le schéma résolu.
    if ext != "parquet" {
        for c in ["data", "info"] {
            lf = unnest_col(lf, c, None);
        }
    }

    Ok(build_base(lf))
}

/// Mirror de `build_base` : rename event -> event_info (évite la collision
/// data.name/data.id (bpf) vs event.name/event.id), unnests conditionnels des
/// colonnes structurelles (event_info/host/task/parent_task, séparateur "_"),
/// puis path -> main_path (rename conditionnel : la colonne n'existe que si au
/// moins un événement du lot expose `path`).
pub fn build_base(mut lf: LazyFrame) -> LazyFrame {
    if schema_has(&mut lf, "event") {
        lf = lf.rename(["event"], ["event_info"], false);
    }
    for name in ["event_info", "host", "task", "parent_task"] {
        lf = unnest_col(lf, name, Some(PlSmallStr::from_static("_")));
    }
    if schema_has(&mut lf, "path") {
        lf = lf.rename(["path"], ["main_path"], false);
    }
    lf
}

/// Vrai si la colonne `name` existe dans le schéma courant du LazyFrame.
/// `collect_schema` résout le schéma depuis le plan SANS collecter de données.
fn schema_has(lf: &mut LazyFrame, name: &str) -> bool {
    lf.collect_schema()
        .map(|s| s.contains(name))
        .unwrap_or(false)
}

/// Vrai si la colonne `name` est un Struct dans le schéma courant. `Schema::get`
/// rend `Option<&DataType>` (le paramètre générique s'appelle `Field` mais c'est
/// le dtype) : on matche directement le dtype.
fn schema_is_struct(lf: &mut LazyFrame, name: &str) -> bool {
    lf.collect_schema()
        .map(|s| matches!(s.get(name), Some(DataType::Struct(_))))
        .unwrap_or(false)
}

/// Unnest conditionnel de `name` avec le séparateur `sep` : seulement si la
/// colonne est un Struct (les formats kunai varient ; un unnest sur colonne
/// absente casse la résolution du plan). `sep = None` -> noms nus ;
/// `sep = Some("_")` -> `nom_struct_champ`.
fn unnest_col(mut lf: LazyFrame, name: &str, sep: Option<PlSmallStr>) -> LazyFrame {
    if !schema_is_struct(&mut lf, name) {
        return lf;
    }
    lf.unnest(by_name([name], false, false), sep)
}

/// `unnestif` (mirror Python) : unnest conditionnel avec séparateur "_"
/// (exe/mapped/socket/src/dns_server/target/prog_type … absents selon versions).
pub fn unnestif(lf: LazyFrame, name: &str) -> LazyFrame {
    unnest_col(lf, name, Some(PlSmallStr::from_static("_")))
}

/// `normalize_mapped` : normalise le chemin d'un mmap exécuté : `mapped_path`
/// (via unnestif) ou `mapped_file` (ancien format) -> toujours `mapped_path`.
pub fn normalize_mapped(mut lf: LazyFrame) -> LazyFrame {
    if schema_has(&mut lf, "mapped_path") {
        return lf;
    }
    if schema_has(&mut lf, "mapped_file") {
        return lf.rename(["mapped_file"], ["mapped_path"], false);
    }
    lf
}

/// `cols_keep` : `select` ne garde que les colonnes réellement présentes dans
/// le frame lazy (unnests conditionnels : colonnes variables par format). Si
/// AUCUNE colonne de travail n'existe : frame vide (0 ligne, seule utc_time)
/// pour ne pas exposer les colonnes Int128 ni casser le collect.
pub fn cols_keep(mut lf: LazyFrame, names: &[&str]) -> LazyFrame {
    let keep: Vec<Expr> = lf
        .collect_schema()
        .map(|s| {
            names
                .iter()
                .copied()
                .filter(|n| s.get(*n).is_some())
                .map(col)
                .collect()
        })
        .unwrap_or_default();
    if keep.is_empty() {
        return lf.filter(lit(false)).select([col("utc_time")]);
    }
    lf.select(keep)
}

/// `has_events(base, name)` : le flux contient au moins une ligne avec cet
/// `event_info_name` (matérialisation d'un filtre sur le LazyFrame brut).
pub fn has_events(base: &LazyFrame, name: &str) -> bool {
    base.clone()
        .filter(col("event_info_name").eq(lit(name)))
        .select([col("utc_time")])
        .collect()
        .map(|df| df.height() > 0)
        .unwrap_or(false)
}

/// `empty_like(base)` : un LazyFrame au schéma de base, zéro ligne.
pub fn empty_like(base: &LazyFrame) -> LazyFrame {
    base.clone()
        .filter(col("event_info_name").eq(lit("kunai__no_such_event")))
        .select([col("utc_time")])
}

/// `is_in_df(col, values)` : la colonne est dans la liste (liste plate).
/// `Series::new` pour des chaînes requiert `Vec<&str>` (NamedFrom
/// `AsRef<[&str]>`), pas `Vec<String>`.
pub fn is_in_df(col_name: &str, values: &[String]) -> Expr {
    let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
    // `implode(true)` : polars 0.55 deprecite `is_in` quand la collection a le
    // MEME niveau d'imbrication que la colonne (Series literal, nl=0) ; passer
    // par une List rend la semantique explicite (identique a `pl.col(x).is_in([...])`
    // cote Python) et supprime le warning Deprecation.
    col(col_name)
        .is_in(lit(Series::new(PlSmallStr::EMPTY, refs)).implode(true), false)
}

/// `is_in_df` pour des ports u16 (allowlist_egress_ports) : convertis en i32
/// (convention portage — polars n'a pas de NamedFrom u16, colonnes de ports en
/// Int32).
pub fn is_in_df_u16(col_name: &str, values: &[u16]) -> Expr {
    let vals: Vec<i32> = values.iter().map(|&p| p as i32).collect();
    col(col_name)
        .is_in(lit(Series::new(PlSmallStr::EMPTY, vals)).implode(true), false)
}

/// `is_in_df` pour des `event_id` en i64 : la colonne `event_info_id` issue de
/// `build_base` (unnest de `event.id`) est de dtype Int64. Miroir de
/// `is_in_df_u16` avec le bon dtype (series i64, pas strings).
pub fn is_in_df_i64(col_name: &str, values: &[i64]) -> Expr {
    let vals: Vec<i64> = values.to_vec();
    col(col_name)
        .is_in(lit(Series::new(PlSmallStr::EMPTY, vals)).implode(true), false)
}

/// `starts_with_any(col, prefixes)` : regex ancrée `^(p1|p2|...)` échappée.
/// Une allowlist VIDE ne doit jamais matcher -> lit(false).
pub fn starts_with_any(col_name: &str, prefixes: &[String]) -> Expr {
    if prefixes.is_empty() {
        return lit(false);
    }
    let pat = format!("^({})", escape_literals(prefixes));
    col(col_name).str().contains(lit(pat), true)
}

/// `contains_any(col, prefixes)` : variante non ancrée `(?:p1|p2|...)`.
/// Liste vide -> lit(false).
pub fn contains_any(col_name: &str, prefixes: &[String]) -> Expr {
    if prefixes.is_empty() {
        return lit(false);
    }
    let pat = format!("(?:{})", escape_literals(prefixes));
    col(col_name).str().contains(lit(pat), true)
}

/// Échappe les métacaractères regex de chaque préfixe comme littéraux, puis
/// joint en alternative regex (mirror de `_escape_literals`).
fn escape_literals(prefixes: &[String]) -> String {
    prefixes
        .iter()
        .map(|p| {
            let mut out = String::with_capacity(p.len() + 4);
            for ch in p.chars() {
                if r"\.+*?()[]{}$^|".contains(ch) {
                    out.push('\\');
                }
                out.push(ch);
            }
            out
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// `not_legit()` : la ligne n'est PAS légitime (mirror 1:1 de engine.py).
/// Une ligne est bénigne si : la tâche est un agent légitime (legit_agents),
/// OU la tâche est un outil bénin (benign_utilities) ET son PARENT est légitime
/// (agent OU outil, chaîne parentale). Le PARENT SEUL ne suffit PAS.
pub fn not_legit(cfg: &Cfg) -> Expr {
    let task_legit = is_in_df("task_name", &cfg.legit_agents);
    let task_utils = is_in_df("task_name", &cfg.benign_utilities);
    let parent_legit = is_in_df("parent_task_name", &cfg.legit_agents);
    let parent_utils = is_in_df("parent_task_name", &cfg.benign_utilities);
    let parent_ok = parent_legit.or(parent_utils);
    let benign = task_legit.or(task_utils.and(parent_ok));
    benign.not()
}

/// `is_private_dst()` : dst_ip privé/loopback/link-local IPv4, brut OU mappé
/// `::ffff:`. FIX bug kunai : dst_public=true est rendu à tort pour les
/// RFC1918 mappées (docker interne).
pub fn is_private_dst() -> Expr {
    let mut raw: Vec<String> = ["127.", "10.", "169.254.", "192.168."]
        .iter()
        .map(|s| s.to_string())
        .collect();
    for b in 16..32u16 {
        raw.push(format!("172.{b}."));
    }
    let mapped: Vec<String> = raw.iter().map(|p| format!("::ffff:{p}")).collect();
    let all: Vec<String> = raw.into_iter().chain(mapped).collect();
    starts_with_any("dst_ip", &all)
}

/// `is_wildcard_dst()` : adresse WILDCARD/LOOPBACK (bind d'écoute), jamais une
/// exfiltration.
pub fn is_wildcard_dst() -> Expr {
    is_in_df(
        "dst_ip",
        &["0.0.0.0", "::", "::1"].map(String::from).to_vec(),
    )
}
