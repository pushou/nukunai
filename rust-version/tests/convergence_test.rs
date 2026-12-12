//! Test de convergence : les compteurs de détection Rust doivent égaler la
//! vérité terrain Python (`tests/py_all_refs.json`), générée par `kunai_py/`
//! sur 18 sources x 10 familles.
//!
//! Par défaut on ne joue que le sous-ensemble léger (events.log + un petit
//! échantillon ngsoti) pour garder `cargo test` rapide. Le jeu complet est
//! activé par `KUNAI_CONVERGE=all cargo test --test convergence_test`.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use nukunai_rust::cfg::load_cfg;
use nukunai_rust::engine;
use nukunai_rust::load::load_base;
use serde_json::Value;

/// Racine du dépôt parent (le crate est dans `rust-version/`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du depot")
        .to_path_buf()
}

/// Chemin d'une source à partir de sa clé de référence :
/// - `events.log` -> `events.log.parquet`
/// - `eventsreg`  -> `logs/eventsreg.log.parquet`
/// - préfixe de hash -> `logs/ngsoti/<hash>/kunai.jsonl.parquet`
fn source_path(root: &Path, key: &str) -> Option<PathBuf> {
    match key {
        "events.log" => {
            let p = root.join("events.log.parquet");
            p.exists().then_some(p)
        }
        "eventsreg" => {
            let p = root.join("logs/eventsreg.log.parquet");
            p.exists().then_some(p)
        }
        prefix => {
            let dir = root.join("logs/ngsoti");
            let Ok(rd) = std::fs::read_dir(&dir) else {
                return None;
            };
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with(prefix) {
                    let p = entry.path().join("kunai.jsonl.parquet");
                    if p.exists() {
                        return Some(p);
                    }
                }
            }
            None
        }
    }
}

/// Compteurs Rust d'une source : famille -> nombre de lignes détectées.
fn rust_counts(file: &Path) -> BTreeMap<String, usize> {
    let cfg = load_cfg(None);
    // `infer_schema` n'est pas utilisé pour le parquet ; 50000 lignes d'échantillon
    // pour les formats plats, comme dans le bin de sondage.
    let base = load_base(file, 50000, false, None)
        .unwrap_or_else(|e| panic!("load_base({}): {e}", file.display()));
    let mut out = BTreeMap::new();
    for fam in engine::report_families() {
        // Variante stricte : une erreur de collect doit faire echouer le test,
        // jamais etre comptee comme 0 detection (faux negatif silencieux).
        let df = engine::detect_family_result(&cfg, &base, fam)
            .unwrap_or_else(|e| panic!("collect({fam}): {e}"));
        out.insert(fam.to_string(), df.height());
    }
    out
}

/// Compare une source Rust à sa référence Python ; renvoie les écarts.
fn compare(key: &str, file: &Path, expected: &Value) -> Vec<String> {
    let got = rust_counts(file);
    let mut diffs = Vec::new();
    let exp = expected
        .as_object()
        .unwrap_or_else(|| panic!("reference invalide pour {key}"));
    for (fam, want) in exp {
        let want = want
            .as_i64()
            .unwrap_or_else(|| panic!("reference non entiere {key}/{fam}")) as usize;
        let have = *got
            .get(fam.as_str())
            .unwrap_or_else(|| panic!("famille {fam} absente du cote Rust"));
        if have != want {
            diffs.push(format!("{key}/{fam}: python={want} rust={have}"));
        }
    }
    diffs
}

#[test]
fn convergence_sous_ensemble_leger() {
    let root = repo_root();
    let refs: Value =
        serde_json::from_str(include_str!("py_all_refs.json")).expect("py_all_refs.json valide");
    let mut diffs = Vec::new();
    // events.log est la source de référence demandée par l'utilisateur ;
    // 713b699 est un petit échantillon ngsoti (3 send_data, 5 connect).
    for key in ["events.log", "713b699"] {
        let Some(p) = source_path(&root, key) else {
            eprintln!("source {key} absente, test ignore");
            continue;
        };
        diffs.extend(compare(key, &p, &refs[key]));
    }
    assert!(diffs.is_empty(), "écarts Python/Rust : {diffs:#?}");
}

#[test]
fn convergence_jeu_complet() {
    if std::env::var("KUNAI_CONVERGE").map(|v| v != "all").unwrap_or(true) {
        eprintln!("jeu complet ignore (KUNAI_CONVERGE=all pour l'activer)");
        return;
    }
    let root = repo_root();
    let refs: Value =
        serde_json::from_str(include_str!("py_all_refs.json")).expect("py_all_refs.json valide");
    let mut diffs = Vec::new();
    let mut done = 0usize;
    for (key, expected) in refs.as_object().expect("objet de references") {
        let Some(p) = source_path(&root, key) else {
            eprintln!("source {key} absente, ignorée");
            continue;
        };
        diffs.extend(compare(key, &p, expected));
        done += 1;
    }
    assert_eq!(done, 18, "18 sources attendues dans la reference");
    assert!(diffs.is_empty(), "{} écarts Python/Rust : {diffs:#?}", diffs.len());
}
