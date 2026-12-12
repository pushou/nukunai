//! Tests d'intégration de `load::load_base` : les trois chemins de format
//! (ndjson brut, jsonl.gz, parquet aplati) doivent produire un LazyFrame
//! avec les colonnes attendues après `build_base`.
use std::io::Write;
use std::path::Path;

use nukunai_rust::load::load_base;

/// Écrit un mini ndjson kunai (data/info imbriqués) dans un fichier temporaire.
fn write_mini_ndjson(dir: &Path, name: &str) -> std::path::PathBuf {
    let p = dir.join(name);
    let mut f = std::fs::File::create(&p).unwrap();
    writeln!(
        f,
        r#"{{"info":{{"event":{{"id":60,"name":"Connect"}},"utc_time":"2024-06-17T10:05:52.966708Z","host":{{"name":"h1","uuid":"u1"}}}},"data":{{"task":{{"name":"curl","pid":10}},"dst":{{"public":true,"ip":"1.2.3.4","port":443}}}}}}"#
    )
    .unwrap();
    p
}

#[test]
fn load_base_ndjson_deplie_data_info() {
    let dir = std::env::temp_dir().join("nukunai_load_test");
    std::fs::create_dir_all(&dir).unwrap();
    let p = write_mini_ndjson(&dir, "mini.jsonl");
    let lf = load_base(&p, 100, false, None).unwrap();
    let df = lf.first().collect().unwrap();
    let cols: Vec<String> = df
        .get_column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(
        cols.contains(&"task_name".to_string()),
        "attendu task_name, got {cols:?}"
    );
    assert!(
        cols.contains(&"event_info_name".to_string()),
        "attendu event_info_name, got {cols:?}"
    );
    assert!(
        cols.contains(&"host_name".to_string()),
        "attendu host_name, got {cols:?}"
    );
    assert!(
        cols.contains(&"utc_time".to_string()),
        "attendu utc_time, got {cols:?}"
    );
    // Les structures brutes data/info ont été dépliées.
    assert!(!cols.contains(&"data".to_string()));
    assert!(!cols.contains(&"info".to_string()));
    // host_name vient de info.host (struct) ; event_info_name de info.event.
    assert!(
        cols.contains(&"host_uuid".to_string()),
        "attendu host_uuid, got {cols:?}"
    );
    // Le sous-struct data.dst est préservé (pas déplié par build_base).
    assert!(
        cols.contains(&"dst".to_string()),
        "attendu dst, got {cols:?}"
    );
    std::fs::remove_file(&p).ok();
}

#[test]
fn load_base_gz_detecte_gzip() {
    let p = Path::new("../logs/ngsoti/713b699c04f21000fca981e698e1046d4595f423bd5741d712fd7e0bc358c771/kunai.jsonl.gz");
    if !p.exists() {
        return; // échantillon optionnel (logs gitignorés)
    }
    let lf = load_base(p, 100, false, None).unwrap();
    let df = lf.first().collect().unwrap();
    assert!(df.height() >= 1);
}
