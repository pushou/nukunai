//! Outil de validation versionne : genere les sorties Rust (md+json) depuis la
//! fixture avec un horodatage fixe, pour comparaison byte-a-byte avec la verite
//! terrain Python. Ne fait pas partie du produit.
//!
//! GARDE ANTI-ECRASEMENT (accident reel, 2026-12-12 22:46) : `write_report` ecrit
//! son dossier `scanresult<TS>/` a cote du FICHIER SOURCE (engine.py:1179-1180,
//! `log_dir = Path(file).resolve().parent.parent`). Passer
//! directement la source de verite terrain en argument ecrase donc les sorties
//! Python de reference (`kunai_py_truth/scanresult.../`), sans alerte : `mkdir`
//! est idempotent et l'ecriture ecrase. Ce script refuse desormais d'ecrire si la
//! cible existe deja : copier la source dans un repertoire de travail hors depot
//! et hors reference, puis le lui passer.
use nukunai_rust::{cfg::load_cfg, load::load_base, report};
use std::path::PathBuf;

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("usage: gen_report <source.parquet> <scan_ts>");
        eprintln!("  copier d'abord la source dans un repertoire de travail (hors reference),");
        eprintln!("  sinon le scanresult<TS>/ de la reference est ecrase.");
        return Err("arguments manquants".to_string());
    }
    let file = PathBuf::from(&args[1]);
    let ts = &args[2];

    // Refuser d'ecrire dans un scanresult<TS>/ qui existe deja a cote de la
    // source : c'est le geste qui a detruit la reference Python.
    let log_dir = file
        .parent()
        .and_then(|p| p.parent())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let out_dir = log_dir.join(format!("scanresult{ts}"));
    if out_dir.exists() {
        return Err(format!(
            "la sortie existe deja : {}\n\
             (gen_report ecraserait des rapports deja presents, typiquement la \
             verite terrain Python). Travailler dans un repertoire copie.",
            out_dir.display()
        ));
    }

    std::env::set_var("KUNAI_IOC", "");
    let cfg = load_cfg(None);
    let base = load_base(&file, 50000, false, None).expect("load_base");
    let wrote = report::write_report(&cfg, &base, &file, ts, false).expect("write_report");
    println!("MD: {}", wrote.md.display());
    if let Some(j) = &wrote.json {
        println!("JSON: {}", j.display());
    }
    Ok(())
}
