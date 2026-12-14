//! Test de fidelite des LIGNES (et pas seulement des hauteurs).
//!
//! Le test de convergence (`convergence_test.rs`) ne compare que `df.height()` :
//! deux moteurs peuvent donner la meme hauteur et des lignes differentes. Ce
//! test ferme ce trou : pour chaque (source, famille) de la verite terrain
//! Python (`tests/py_rows/<cle>/<fam>.parquet`, generee par
//! `tests/gen_py_rows.py`), il exige :
//!
//!   1. la meme hauteur que le manifest ;
//!   2. les memes colonnes dans le meme ordre ;
//!   3. des dtypes identiques (conventions documentees dans dtype_equiv) ;
//!   4. pour les familles non vides : `rust_df.equals(&py_df)` == true
//!      (valeurs ET ordre des lignes, sans aucun tri).
//!
//! Le vide est compare aussi : hauteur 0 + colonnes + dtypes du manifest.
//!
//! Politique de divergence : RIEN n'est normalise ni converti pour faire
//! passer. On rapporte les dtypes reels observes de chaque cote (le Rust
//! declare par exemple `dst_port` en Int32/Int64 selon les cas) et les
//! premieres lignes divergentes, sans trier les frames (le tri fait partie
//! de la fidelite).
//!
//! Activation : `KUNAI_ROWS=1 cargo test --release --test rows_test`
//! (sinon `cargo test` quotidien reste leger).
use std::path::{Path, PathBuf};

use nukunai_rust::cfg::load_cfg;
use nukunai_rust::engine;
use nukunai_rust::load::load_base;
use polars::prelude::*;
use serde_json::Value;

/// Nombre max de cellules divergentes imprimees par paire (pour rester
/// lisible sans masquer le diagnostic).
const MAX_DIFF_ROWS: usize = 5;

/// Racine du depot (le crate est dans `rust-version/`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du depot")
        .to_path_buf()
}

/// Chemin d'une source a partir de sa cle, par la MEME resolution que
/// `convergence_test.rs::source_path` : le `.parquet` est un CACHE exclu par
/// `.gitignore` (`logs/`, `*.parquet`), donc absent d'un clone propre. Sans repli
/// sur la source suivie `kunai.jsonl.gz`, `fidelity_rows` compterait 0 source et
/// rougirait sur un clone neuf alors que le portage est correct.
///
/// Chemin d'une source a partir de sa cle de reference :
/// - `events.log` -> `events.log.parquet` (cache) ou `events.log` (ndjson brut)
/// - `eventsreg`  -> `logs/eventsreg.log.parquet` ou `logs/eventsreg.log`
/// - prefixe de hash -> `logs/ngsoti/<hash>/kunai.jsonl.parquet` ou `.jsonl.gz`
fn source_path(root: &Path, key: &str) -> Option<PathBuf> {
    match key {
        "events.log" => {
            premier_existant(&[root.join("events.log.parquet"), root.join("events.log")])
        }
        "eventsreg" => premier_existant(&[
            root.join("logs/eventsreg.log.parquet"),
            root.join("logs/eventsreg.log"),
        ]),
        prefix => {
            let dir = root.join("logs/ngsoti");
            let Ok(rd) = std::fs::read_dir(&dir) else {
                return None;
            };
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with(prefix) {
                    let found = premier_existant(&[
                        entry.path().join("kunai.jsonl.parquet"),
                        entry.path().join("kunai.jsonl.gz"),
                        entry.path().join("kunai.jsonl"),
                    ]);
                    if found.is_some() {
                        return found;
                    }
                }
            }
            None
        }
    }
}

/// Premier chemin existant dans l'ordre donne (cache `.parquet` d'abord, puis la
/// source suivie `gz`/`jsonl`, seule reproduisible depuis un clone neuf).
fn premier_existant(candidats: &[PathBuf]) -> Option<PathBuf> {
    candidats.iter().find(|p| p.exists()).cloned()
}

/// Dtypes Rust en chaine lisible : mapping vers le nom Python pour que la
/// comparaison soit directe (conventions documentees dans dtype_equiv).
fn rust_dtype(dt: &DataType) -> String {
    match dt {
        DataType::String => "String".into(),
        DataType::Boolean => "Boolean".into(),
        DataType::Int64 => "Int64".into(),
        DataType::Int32 => "Int32".into(),
        DataType::Int128 => "Int128".into(),
        DataType::Float64 => "Float64".into(),
        DataType::Float32 => "Float32".into(),
        DataType::Null => "Null".into(),
        other => format!("{other:?}"),
    }
}

/// Equivalence de `str(dtype)` Python avec un DataType Rust.
///
/// Convention DOCUMENTEE (aucune conversion de frame n'est faite : on compare
/// les dtypes reels observes de chaque cote, et on rapporte l'ecart brut si
/// les deux moteurs declarent des dtypes differents) :
/// - Python `Object` (frame vide a colonne dynamique) == Rust `Null` :
///   un frame vide n'a pas de dtype de donnee reel, les deux cotes convergent
///   sur une representation neutre ; c'est la SEULE tolerance de dtype ;
/// - `str` Python == `String` Rust ;
/// - `Int64/Int32/Float64/Boolean/...` : chaine identique de part et d'autre ;
/// - Int32 vs Int64 (ex. `dst_port`) : NON equivauts, l'ecart est rapporte
///   tel quel (le Rust declare dst_port selon les cas, on le laisse rouge).
fn dtype_equiv(py: &str, rust: &DataType) -> bool {
    match py {
        "Object" => matches!(rust, DataType::Null),
        "str" | "bytes" => matches!(rust, DataType::String),
        other => rust_dtype(rust) == other,
    }
}

/// Valeur d'une cellule d'un DataFrame, rendue de facon lisible pour le
/// diagnostic.
fn cell_repr(df: &DataFrame, col_idx: usize, row: usize) -> String {
    let Some(s) = df.columns().get(col_idx) else {
        return "<colonne absente>".into();
    };
    match s.get(row) {
        Err(e) => format!("<erreur lecture: {e}>"),
        Ok(v) => format!("{v}"),
    }
}

/// Compare les colonnes (ordre inclus) et renvoie les ecarts.
fn compare_cols(key: &str, fam: &str, rust: &DataFrame, py_cols: &[String]) -> Vec<String> {
    let mut diffs = Vec::new();
    let rust_cols: Vec<String> = rust
        .get_column_names()
        .iter()
        .map(|n| n.to_string())
        .collect();
    if rust_cols != py_cols {
        diffs.push(format!(
            "{key}/{fam}: colonnes differentes\n  python={py_cols:?}\n  rust  ={rust_cols:?}"
        ));
    }
    diffs
}

/// Compare les dtypes colonne a colonne. En cas de desaccord de colonnes,
/// on indexe positionnellement pour que le diagnostic reste lisible.
fn compare_dtypes(
    key: &str,
    fam: &str,
    rust: &DataFrame,
    py_cols: &[String],
    py_dtypes: &[String],
) -> Vec<String> {
    let mut diffs = Vec::new();
    // Dtypes reels observes cote Rust, dans l'ordre des colonnes du frame.
    let rust_dtypes: Vec<DataType> = rust.dtypes();
    for (i, (pc, pd)) in py_cols.iter().zip(py_dtypes.iter()).enumerate() {
        let rd = rust_dtypes.get(i).map(rust_dtype);
        let compatible = rd.as_deref().is_some_and(|_r| dtype_equiv(pd, &rust_dtypes[i]));
        if !compatible {
            diffs.push(format!(
                "{key}/{fam}: dtype different en colonne {pc} (index {i}) : \
                 python={pd} rust={}",
                rd.unwrap_or_else(|| "<absent>".into())
            ));
        }
    }
    diffs
}

/// Premiers ecarts de cellules, parcourus dans l'ordre SANS trier :
/// index, colonne, valeur Python, valeur Rust, pour les MAX_DIFF_ROWS premiers.
fn first_diverging_rows(py: &DataFrame, rust: &DataFrame) -> String {
    let n_rows = py.height().min(rust.height());
    let n_cols = py.width().min(rust.width());
    let mut out = String::new();
    let mut shown = 0usize;
    'rows: for r in 0..n_rows {
        for c in 0..n_cols {
            let pv = cell_repr(py, c, r);
            let rv = cell_repr(rust, c, r);
            if pv != rv {
                let col = py.columns()[c].name().to_string();
                out.push_str(&format!(
                    "  ecart: index={r} colonne={col} python={pv:?} rust={rv:?}\n"
                ));
                shown += 1;
                if shown >= MAX_DIFF_ROWS {
                    out.push_str("  (tronque : premieres differences seulement)\n");
                    break 'rows;
                }
            }
        }
    }
    if shown == 0 {
        // Memes cellules visibles mais hauteurs ou largeurs differentes.
        out.push_str(&format!(
            "  pas d'ecart de cellule sur les {}x{} cellules communes ; \
             hauteurs python={} rust={}\n",
            n_rows, n_cols, py.height(), rust.height()
        ));
    }
    out
}

#[test]
fn fidelity_rows_comparaison_complete() {
    // Garde d'activation : KUNAI_ROWS=1 pour jouer le test (cargo test quotidien
    // ne doit pas se alourdir ; la fixture est generee, pas versionnee).
    if std::env::var("KUNAI_ROWS").ok().as_deref() != Some("1") {
        eprintln!(
            "fidelity_rows desactivee : definir KUNAI_ROWS=1 pour la jouer.\n\
             Generer au prealable la fixture avec : `python3 tests/gen_py_rows.py`\n\
             (depuis rust-version/, elle produit tests/py_rows/)."
        );
        return;
    }
    let root = repo_root();
    // Fixture generee (jamais versionnee, comme logs/) : tests/py_rows/.
    let rows_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/py_rows");
    let manifest_path = rows_dir.join("manifest.json");
    if !manifest_path.exists() {
        eprintln!(
            "fixture absente : {} introuvable.\n\
             Generer la verite terrain avec : `python3 tests/gen_py_rows.py` (depuis rust-version/).",
            manifest_path.display()
        );
        return;
    }
    let manifest_text =
        std::fs::read_to_string(&manifest_path).unwrap_or_else(|e| panic!("lecture manifest: {e}"));
    let manifest: Value = serde_json::from_str(&manifest_text)
        .unwrap_or_else(|e| panic!("manifest.json invalide: {e}"));

    let cfg = load_cfg(None);
    let mut diffs: Vec<String> = Vec::new();
    let mut n_pairs = 0usize;
    let mut n_nonempty = 0usize;
    let mut n_empty = 0usize;

    let keys = manifest
        .as_object()
        .expect("manifest : objet cle -> familles")
        .keys()
        .cloned()
        .collect::<Vec<_>>();

    for key in keys {
        let Some(p) = source_path(&root, &key) else {
            diffs.push(format!("{key}: source introuvable pour la cle du manifest"));
            continue;
        };
        // Memes arguments que convergence_test.rs : infer_schema 50000,
        // false, None.
        let base = load_base(&p, 50000, false, None)
            .unwrap_or_else(|e| panic!("load_base({}): {e}", p.display()));
        let per_fam = manifest[&key].as_object().expect("manifest : cle -> familles");
        for fam in engine::report_families() {
            let entry = per_fam
                .get(fam)
                .unwrap_or_else(|| panic!("famille {fam} absente du manifest pour {key}"));
            let want_rows = entry["rows"].as_u64().expect("rows") as usize;
            let want_cols: Vec<String> = entry["cols"]
                .as_array()
                .expect("cols")
                .iter()
                .map(|v| v.as_str().expect("colonne chaine").to_string())
                .collect();
            let want_dtypes: Vec<String> = entry["dtypes"]
                .as_array()
                .expect("dtypes")
                .iter()
                .map(|v| v.as_str().expect("dtype chaine").to_string())
                .collect();

            // Variante STRICTE : une erreur de collect fait echouer le test,
            // jamais masquee en frame vide (regle du socle, conservee).
            let rust_df = engine::detect_family_result(&cfg, &base, fam)
                .unwrap_or_else(|e| panic!("collect({key}/{fam}): {e}"));
            n_pairs += 1;

            // 1) Hauteur d'abord (peu couteuse, diagnose tot).
            if rust_df.height() != want_rows {
                diffs.push(format!(
                    "{key}/{fam}: hauteur python={} rust={}",
                    want_rows,
                    rust_df.height()
                ));
                continue;
            }

            // 2) Colonnes (ordre inclus).
            diffs.extend(compare_cols(&key, fam, &rust_df, &want_cols));

            if want_rows == 0 {
                // Vide : hauteur 0 deja verifiee ; on exige aussi dtypes.
                n_empty += 1;
                diffs.extend(compare_dtypes(&key, fam, &rust_df, &want_cols, &want_dtypes));
                continue;
            }

            // 3) Dtypes puis egalite complete.
            diffs.extend(compare_dtypes(&key, fam, &rust_df, &want_cols, &want_dtypes));
            n_nonempty += 1;

            let py_path = rows_dir.join(&key).join(format!("{fam}.parquet"));
            // Lecture du fixture via SerReader (API parquet de polars 0.55).
            let file = std::fs::File::open(&py_path)
                .unwrap_or_else(|e| panic!("ouverture fixture {}: {e}", py_path.display()));
            let py_df = polars::io::parquet::read::ParquetReader::new(file)
                .finish()
                .unwrap_or_else(|e| panic!("lecture fixture {}: {e}", py_path.display()));
            if py_df.height() != want_rows {
                diffs.push(format!(
                    "{key}/{fam}: fixture parquet incoherente avec le manifest \
                     ({} lignes, manifest {want_rows})",
                    py_df.height()
                ));
                continue;
            }
            if !rust_df.equals(&py_df) {
                diffs.push(format!(
                    "{key}/{fam}: rust_df.equals(py_df) == false ({} lignes)\n{}",
                    py_df.height(),
                    first_diverging_rows(&py_df, &rust_df)
                ));
            }
        }
    }

    eprintln!(
        "fidelity_rows : {} paires comparees ({} non vides, {} vides), {} divergence(s)",
        n_pairs, n_nonempty, n_empty, diffs.len()
    );
    assert_eq!(n_pairs, 180, "18 sources x 10 familles attendues");
    assert!(
        diffs.is_empty(),
        "{} divergence(s) de lignes Python/Rust :\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}