//! Test de garde sur le CONTENU du rapport (markdown + JSON).
//!
//! Vérifie, sur la fixture `events.log.parquet` (racine du dépôt parent) :
//!   (a) les 10 familles présentes dans l'ordre de `engine::report_families()` ;
//!   (b) les compteurs du markdown égaux aux hauteurs des DataFrames ;
//!   (c) un JSON parseable avec `schema_version` attendu (1) ;
//!   (d) le nom de fichier de sortie conforme (`<hash7>_<fam><n>...`, et
//!        `scanresult<TS>/` écrit dans le GRAND-PARENT du fichier source).
//!
//! Test rapide et déterministe : il n'invoque `write_report` que sur une copie
//! temporaire du fixture (pour ne pas polluer le dépôt en `scanresult*/`), et
//! `render_report` directement pour l'analyse de contenu.
//!
//! Lancement : `cargo test --release --test report_test` depuis `rust-version/`.
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use nukunai_rust::cfg::load_cfg;
use nukunai_rust::engine;
use nukunai_rust::load::load_base;
use nukunai_rust::report;
use serde_json::Value;

/// Racine du dépôt parent (le crate est dans `rust-version/`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du dépôt")
        .to_path_buf()
}

/// Fixture : `<racine>/events.log.parquet`. Skip si absente (générée à part).
fn fixture() -> PathBuf {
    let p = repo_root().join("events.log.parquet");
    if !p.exists() {
        eprintln!("skip: fixture {} absente", p.display());
        std::process::exit(0);
    }
    p
}

/// Copie le fixture dans un dossier temporaire `<tmp>/<hash7>_sample/` afin que
/// `write_report` écrive son `scanresult<TS>/` dans `<tmp>/` (grand-parent) sans
/// toucher au dépôt. Renvoie le chemin de la copie.
fn temp_sample(hash: &str) -> PathBuf {
    let src = fixture();
    let tmp = std::env::temp_dir().join(format!("nukunai_report_guard_{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let sample = tmp.join(format!("{hash}_sample"));
    fs::create_dir_all(&sample).expect("mkdir sample");
    let dst = sample.join("events.log.parquet");
    fs::copy(&src, &dst).expect("copie du fixture");
    dst
}

/// Parse le markdown et extrait, pour chaque famille, le compte annoncé dans
/// l'en-tête `## <fam> — <n> alerts`. Renvoie (ordre d'apparition, compte).
fn parse_md_counts(md: &str) -> Vec<(String, usize)> {
    let mut out = Vec::new();
    for line in md.lines() {
        // Format attendu : "## <fam> — <n> alerts" (tiret cadratin U+2014).
        if let Some(rest) = line.strip_prefix("## ") {
            if let Some((fam, tail)) = rest.split_once(" — ") {
                if let Some(n_str) = tail.split_once(" alerts").map(|(n, _)| n) {
                    if let Ok(n) = n_str.parse::<usize>() {
                        out.push((fam.to_string(), n));
                    }
                }
            }
        }
    }
    out
}

#[test]
fn report_guard_events_log() {
    // Famille IOC : feed vide -> 0 de façon déterministe, quel que soit le CWD.
    std::env::set_var("KUNAI_IOC", "");

    let file = fixture();
    let cfg = load_cfg(None);
    let base = load_base(&file, 50000, false, None)
        .unwrap_or_else(|e| panic!("load_base({}): {e}", file.display()));

    // ---- (a) 10 familles dans l'ordre de engine::report_families() ----
    let rep = report::render_report(&cfg, &base, 25);
    let expected_fams: Vec<&str> = engine::report_families();
    let got_fams: Vec<&str> = rep.data.iter().map(|(f, _)| *f).collect();
    assert_eq!(
        got_fams, expected_fams,
        "l'ordre des familles doit être celui de engine::report_families()"
    );
    assert_eq!(got_fams.len(), 10, "10 familles attendues");

    // ---- (b) compteurs markdown == hauteurs des DataFrames ----
    // Le markdown produit par render_report est `rep.md` (lignes déjà jointes
    // par write_report avec "\n"). On reconstruit le texte complet.
    let md_text = rep.md.join("\n");
    let md_counts = parse_md_counts(&md_text);
    assert_eq!(
        md_counts.len(),
        10,
        "10 en-têtes de famille attendus dans le markdown, trouvés : {}",
        md_counts.len()
    );
    for (i, (fam, n_md)) in md_counts.iter().enumerate() {
        assert_eq!(
            *fam, expected_fams[i],
            "ordre des en-têtes markdown : famille {} attendue à la position {}",
            fam, i
        );
        let df_height = rep.data[i].1.height();
        assert_eq!(
            *n_md, df_height,
            "compte markdown de {fam} ({n_md}) != hauteur DataFrame ({df_height})"
        );
        // Cohérence avec fam_counts exposé par render_report.
        assert_eq!(
            rep.fam_counts[i].1, df_height,
            "fam_counts de {fam} incohérent avec la hauteur"
        );
    }

    // ---- (d) nom de fichier de sortie conforme ----
    // Hash = nom du dossier parent du fichier source. Ici la fixture est à la
    // racine, on simule un échantillon dans <hash>_sample/ pour tester le
    // format `<hash7>_<fam><n>...` et l'écriture dans le grand-parent.
    let hash = "ab12cd3";
    let sample_file = temp_sample(hash);
    // ts fixe pour un test déterministe du nom.
    let ts = "20260101_000000";
    let wrote = report::write_report(&cfg, &base, &sample_file, ts, false)
        .expect("write_report doit réussir");

    // Nom de base attendu : <hash7>_<fam><n>... sur les familles non vides,
    // dans l'ordre canonique.
    let mut fam_counts: HashMap<String, usize> = HashMap::new();
    for (fam, df) in &rep.data {
        if df.height() > 0 {
            fam_counts.insert(fam.to_string(), df.height());
        }
    }
    let expected_base = report::report_basename(hash, &fam_counts);
    // Le nom doit commencer par le hash court (7 caractères).
    assert!(
        expected_base.starts_with(&hash[..7.min(hash.len())]),
        "report_basename doit être préfixé du hash court : {expected_base}"
    );
    // Pour cette fixture : connect=1 et send_data=1427 -> `_connect1_send_data1427`.
    assert!(
        expected_base.contains("connect1") && expected_base.contains("send_data1427"),
        "report_basename doit encoder connect1 et send_data1427 : {expected_base}"
    );

    // Fichier .md présent et nommé conformément.
    assert!(wrote.md.exists(), "le .md de sortie doit exister");
    assert_eq!(
        wrote.md.file_stem().and_then(|s| s.to_str()).unwrap_or(""),
        expected_base,
        "le nom du .md doit être report_basename(...)"
    );
    // scanresult<TS>/ dans le GRAND-PARENT du fichier source (mirror Python).
    let grandparent = sample_file.parent().unwrap().parent().unwrap();
    let expected_dir = grandparent.join(format!("scanresult{ts}"));
    assert_eq!(
        wrote.md.parent().unwrap(),
        expected_dir.as_path(),
        "le .md doit être dans scanresult<TS>/ du grand-parent du fichier"
    );

    // ---- (c) JSON parseable avec schema_version attendu ----
    let json_path = wrote.json.expect("JSON activé (no_json=false) -> .json attendu");
    assert!(json_path.exists(), "le .json de sortie doit exister");
    let raw = fs::read_to_string(&json_path).expect("lecture du .json");
    let value: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("JSON de sortie non parseable ({e}) : {}", &raw[..200.min(raw.len())]));
    assert_eq!(
        value.get("schema_version").and_then(|v| v.as_i64()),
        Some(1),
        "schema_version doit valoir 1"
    );
    // fam_counts du JSON == hauteurs DataFrames.
    let jc = value
        .get("fam_counts")
        .and_then(|v| v.as_object())
        .expect("fam_counts doit être un objet");
    for (fam, df) in &rep.data {
        assert_eq!(
            jc.get(*fam).and_then(|v| v.as_i64()),
            Some(df.height() as i64),
            "fam_counts[{fam}] du JSON != hauteur DataFrame"
        );
    }
    // families du JSON : même ordre que report_families (sérialisation BTreeMap
    // -> clés triées, mais contenu et longueurs identiques).
    let fams_json = value
        .get("families")
        .and_then(|v| v.as_object())
        .expect("families doit être un objet");
    for (fam, df) in &rep.data {
        let arr = fams_json.get(*fam).and_then(|v| v.as_array());
        assert!(arr.is_some(), "families[{fam}] doit être un tableau");
        assert_eq!(
            arr.unwrap().len(),
            df.height(),
            "families[{fam}] du JSON : nombre de lignes != hauteur DataFrame"
        );
    }

    // Nettoyage du scénario temporaire.
    let _ = fs::remove_dir_all(std::env::temp_dir().join(format!("nukunai_report_guard_{}", std::process::id())));
}
/// Test unitaire du tri `bilan_data` : l'index de départage doit être GLOBAL
/// (première apparition dans la liste APLATIE connects+sends), pas remis à 0
/// pour `sends`. Mirror Python engine.py:1000-1010 (liste aplatie + tri stable).
///
/// Cas : 4 paires toutes de count 1, 2 dans `connects` (A,B) et 2 dans `sends`
/// (C,D). Le tri stable par -count départage par ordre d'apparition globale :
/// A, B, C, D. Avec le bug (index reset à 0 pour sends), C/Dauraient un index
/// plus petit que B et remonteraient avant → ordre A, C, D, B. On vérifie donc
/// que l'ordre est bien A, B, C, D.
#[test]
fn bilan_data_global_seq() {
    use polars::prelude::*;
    let connects = df![
        "dst_ip" => ["10.0.0.1", "10.0.0.2"],
        "dst_port" => [1000i64, 2000],
    ]
    .expect("df connects");
    let sends = df![
        "dst_ip" => ["10.0.0.3", "10.0.0.4"],
        "dst_port" => [3000i64, 4000],
    ]
    .expect("df sends");
    let empty = df!["command_line" => Vec::<String>::new(), "main_path" => Vec::<String>::new()].unwrap();
    let bilan = report::bilan_data(&connects, &sends, &empty, &empty, 50);
    let ips: Vec<&str> = bilan.ipports.iter().map(|(ip, _, _)| ip.as_str()).collect();
    assert_eq!(
        ips,
        vec!["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"],
        "l'index de départage doit être global (ordre A,B,C,D), pas reset par DataFrame"
    );
}

/// Cas demandé par koala : `connects` et `sends` ont des COUNTS ÉGAUX sur des
/// paires DIFFÉRENTES, et une paire est partagée entre les deux DataFrames.
/// On vérifie (a) le départage global par première apparition quand les counts
/// sont égaux, et (b) qu'une paire présente dans `connects` ET `sends` cumule
/// ses counts (count combiné) tout en gardant l'index de sa PREMIÈRE apparition.
///
/// Construction : connects = [P1, P2], sends = [P2, P3].
/// - P1 (10.0.0.1:1) : count 1, index 0 (apparaît 1er dans connects)
/// - P2 (10.0.0.2:2) : count 2 (1 dans connects + 1 dans sends), index 1 (1er
///   apparition dans connects, position 2)
/// - P3 (10.0.0.3:3) : count 1, index 3 (apparaît dans sends, position 4 globale)
/// Tri par -count puis index asc : P2 (count 2), puis P1 (count 1, idx 0),
/// puis P3 (count 1, idx 3). Ordre attendu : P2, P1, P3.
///
/// Avec le bug (index reset à 0 pour sends), P2 aurait index 1 (connect) mais
/// P3 aurait index 1 (sends, reset) -> départage ambigu, ordre potentiellement
/// P2, P3, P1 (P3 avant P1 car même index 1, ordre d'insertion HashMap). Le test
/// vérifie l'ordre correct P2, P1, P3.
#[test]
fn bilan_data_equal_counts_shared_pair() {
    use polars::prelude::*;
    let connects = df![
        "dst_ip" => ["10.0.0.1", "10.0.0.2"],
        "dst_port" => [1i64, 2],
    ]
    .expect("df connects");
    let sends = df![
        "dst_ip" => ["10.0.0.2", "10.0.0.3"],
        "dst_port" => [2i64, 3],
    ]
    .expect("df sends");
    let empty = df!["command_line" => Vec::<String>::new(), "main_path" => Vec::<String>::new()].unwrap();
    let bilan = report::bilan_data(&connects, &sends, &empty, &empty, 50);
    // Ordre : P2 (count 2), P1 (count 1, idx 0), P3 (count 1, idx 3).
    let pairs: Vec<(String, i64, i64)> = bilan
        .ipports
        .iter()
        .map(|(ip, port, c)| (ip.clone(), *port, *c))
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("10.0.0.2".to_string(), 2, 2), // P2 : count 2 (partagée connect+sends)
            ("10.0.0.1".to_string(), 1, 1), // P1 : count 1, index 0
            ("10.0.0.3".to_string(), 3, 1), // P3 : count 1, index 3 (sends)
        ],
        "départage global par première apparition + count combiné pour paire partagée"
    );
}

/// Vérifie que `iso_now()` (qui appelle `local_offset_secs`) utilise le VRAI
/// décalage de la machine, sans `TZ` exporté. On compare le suffixe `%z` de
/// `iso_now()` à la sortie de `date +%z` (référence universelle, gère DST +
/// tzfile exotiques). Le test doit passer sans `TZ` dans l'environnement.
#[test]
fn iso_now_matches_system_offset() {
    // On s'assure que TZ est vide pour tester le chemin /etc/localtime.
    std::env::remove_var("TZ");
    let iso = report::iso_now();
    // Le suffixe %z est après le 'T'... les 5 derniers caractères : ±HHMM ou UTC.
    let suffix = &iso[iso.len().saturating_sub(5)..];
    // Référence : `date +%z` de la machine.
    let date_out = std::process::Command::new("date")
        .arg("+%z")
        .output()
        .expect("date +%z");
    let date_z = String::from_utf8(date_out.stdout).expect("utf8").trim().to_string();
    // soit iso_now se termine par le même %z que date, soit (si offset nul) par "UTC".
    let ok = suffix == date_z || (date_z == "+0000" && suffix == "UTC");
    assert!(
        ok,
        "iso_now() se termine par {suffix:?} mais date +%z donne {date_z:?} (TZ doit être vide)"
    );
}
