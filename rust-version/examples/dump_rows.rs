//! Outil de validation croisee : ecrit les DataFrames de detection Rust (une
//! source x une famille par fichier parquet) pour comparaison independent avec
//! la verite terrain Python de `tests/py_rows/`.
//!
//!   cargo run --release --quiet --example dump_rows -- <cle> [<cle> ...]
//!   (sans argument : les 18 cles du manifest)
//!
//! Sortie : <OUT>/<cle>/<fam>.parquet, avec OUT = env KUNAI_DUMP_OUT ou
//! target/py_rows_rs. L'ordre des lignes est celui produit par le moteur,
//! aucun tri. Les frames vides sont ecrites aussi (colonnes + dtypes).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use nukunai_rust::cfg::load_cfg;
use nukunai_rust::engine;
use nukunai_rust::load::load_base;
use polars::prelude::*;

/// Meme resolution que tests/convergence_test.rs :
///   events.log   -> <racine>/events.log.parquet
///   eventsreg    -> <racine>/logs/eventsreg.log.parquet
///   prefixe hex  -> <racine>/logs/ngsoti/<prefixe*>/kunai.jsonl.parquet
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

fn main() -> PolarsResult<()> {
    let root = PathBuf::from(
        std::env::var("KUNAI_REPO")
            .unwrap_or_else(|_| {
                let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
                p.pop();
                p.to_string_lossy().into_owned()
            }),
    );
    let out = PathBuf::from(std::env::var("KUNAI_DUMP_OUT").unwrap_or_else(|_| {
        format!("{}/py_rows_rs", std::env::var("CARGO_TARGET_DIR").unwrap_or_else(|_| {
            format!("{}/target", env!("CARGO_MANIFEST_DIR"))
        }))
    }));
    let manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.join("rust-version/tests/py_rows/manifest.json"))
            .expect("manifest py_rows introuvable"),
    )
    .expect("manifest invalide");
    let keys: Vec<String> = match std::env::args().skip(1).next() {
        Some(_) => std::env::args().skip(1).collect(),
        None => manifest.as_object().expect("manifest objet").keys().cloned().collect(),
    };

    let cfg = load_cfg(None);
    let mut total: u64 = 0;
    let mut per: BTreeMap<String, u64> = BTreeMap::new();
    for key in &keys {
        let Some(path) = source_path(&root, key) else {
            eprintln!("source introuvable: {key}");
            continue;
        };
        let base = load_base(&path, 50_000, false, None).unwrap_or_else(|e| panic!("load_base({}): {e}", path.display()));
        let dir = out.join(key);
        std::fs::create_dir_all(&dir).unwrap();
        for fam in engine::report_families() {
            let mut df = engine::detect_family(&cfg, &base, fam);
            let h = df.height() as u64;
            *per.entry(key.clone()).or_insert(0) += h;
            total += h;
            let f = std::fs::File::create(dir.join(format!("{fam}.parquet"))).unwrap();
            ParquetWriter::new(f).finish(&mut df)?;
        }
    }
    println!("TOTAL_RUST_LINES={total}");
    for (k, v) in &per {
        println!("  {k} {v}");
    }
    println!("OUT={}", out.display());
    Ok(())
}
