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

/// Verrou de serialisation PARTAGE par TOUS les tests de convergence de ce fichier.
/// `noise_off()` (engine.rs) lit `KUNAI_NOISE` a la construction du LazyFrame :
/// `convergence_bruit_sources_ntp` le pose a `true`, pendant que
/// `convergence_jeu_complet` / `convergence_sous_ensemble_leger` comptent en mode
/// DEFAUT (env absent). Sans verrou, les tests tournant en parallele dans le meme
/// processus, le jeu complet lirait un `KUNAI_NOISE=true` pollue et verrait le NTP
/// supprime (ex. connect 28 -> 18) : faux rouge. On serialise donc tout, et les
/// tests « defaut » retirent explicitement la variable sous verrou pour garantir
/// la semantique « env absent » quel que soit le test concurrent. Miroir du
/// NOISE_LOCK de rules_test : la reproductibilite fait partie de la validation.
static NOISE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Racine du dépôt parent (le crate est dans `rust-version/`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du depot")
        .to_path_buf()
}

/// Ce qui est versionne n'est PAS le `.parquet` : `.gitignore` exclut `logs/` et
/// `*.parquet` (donnees volumineuses). Les seules sources suivies par git sont les
/// `logs/ngsoti/<hash>/kunai.jsonl.gz`. Le `.parquet` n'est qu'un CACHE de
/// conversion, regenerable depuis le `.gz` (`kunai_to_parquet.nu`, ou
/// `nukunai_rust to-parquet`), et il disparait donc sur un clone propre.
///
/// Un clone propre donnait donc un faux rouge : `convergence_bruit_sources_ntp`
/// trouvait 0 source sur 3 et rougissait sur son garde-fou `done == 3`, alors que
/// le portage est correct. `source_path` accepte desormais les deux etats, dans
/// cet ordre :
///   1. le `.parquet` s'il est deja la (rapide, deja aplati) ;
///   2. le `.gz` / `.jsonl` suivi par git, que `load_base` sait lire en lazy
///      (gzip detecte, puis unnest `data`/`info`) : c'est LA verite terrain
///      reproduisible depuis un clone neuf.
/// Mesure : avec le seul repli `.gz`, les compteurs de `convergence_bruit_sources_ntp`
/// egalent exactement les references Python `noise_refs.json` (3 sources sur 3).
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

/// Premier chemin existant dans l'ordre donne (le cache `.parquet` a la priorite,
/// la source suivie `gz`/`jsonl` sert d'amorcage sur un clone propre).
fn premier_existant(candidats: &[PathBuf]) -> Option<PathBuf> {
    candidats.iter().find(|p| p.exists()).cloned()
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
    let _g = NOISE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // Mode DEFAUT : on garantit « env absent » pour KUNAI_NOISE (sinon un test
    // bruit concurrent en poserait `true` et ferait chuter les compteurs NTP).
    std::env::remove_var("KUNAI_NOISE");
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
    let _g = NOISE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // Mode DEFAUT : « env absent » garanti pour KUNAI_NOISE (voir NOISE_LOCK).
    std::env::remove_var("KUNAI_NOISE");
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

// =====================================================================
// ---- Convergence en mode bruit (KUNAI_NOISE=true / --no-noise) --------
// =====================================================================
//
// La convergence `py_all_refs.json` tourne avec l'env NON defini : elle ne peut
// donc PAS detecter une divergence qui ne se manifeste QUE par le chemin du
// flag `-N`/`--no-noise` (divergence D1 : inversion de la semantique du mode
// bruit). Ce test joue les memes sources reelles avec `KUNAI_NOISE=true` et
// compare aux references Python authentiques `tests/noise_refs.json`, generees
// par `kunai_py/` (engine.py, `KUNAI_NOISE=true`).
//
// Les 3 sources contiennent toutes du NTP public (port 123, UDP) : c'est LE cas
// piege. En mode bruit Python supprime ces connexions (conséquence NTP du
// detect_connect), donc :
//   - le compteur `connect` chutent (ex. 28 -> 18, 10 -> 0, 7 -> 0) ;
//   - plus AUCUNE ligne `dst_port == 123` ne subsiste (ntp123 == 0 partout).
// Si le cote Rust gardait le NTP (bug D1 : `noise_off()` faux en mode bruit),
// les compteurs resteraient aux valeurs baseline et ntp123 > 0 : le test rougit.
//
// La baseline `tests/noise_baseline.json` (env NON defini) prouve que les
// sources contiennent bien du NTP 123 (sinon ce test serait vacueux) : on
// l'asserte egalement, pour que la disparition du NTP sous bruit soit une
// VRAIE soustraction et non un artefact d'une source deja vide.

/// Compteurs Rust d'une source en mode bruit : famille -> (nb lignes, nb NTP 123).
/// `KUNAI_NOISE` est pose juste avant et retire juste apres (verrou deja tenu).
fn rust_counts_noise(file: &Path) -> BTreeMap<String, (usize, usize)> {
    let cfg = load_cfg(None);
    let base = load_base(file, 50000, false, None)
        .unwrap_or_else(|e| panic!("load_base({}): {e}", file.display()));
    let mut out = BTreeMap::new();
    for fam in ["connect", "send_data", "dns_query"] {
        let df = engine::detect_family_result(&cfg, &base, fam)
            .unwrap_or_else(|e| panic!("collect({fam}): {e}"));
        let n = df.height();
        // NTP 123 : on ne compte que pour `connect` (seule famille ou le port 123
        // a un sens). `dst_port` est conserve par detect_connect (cols_keep).
        let mut n123 = 0usize;
        if fam == "connect" {
            if let Ok(col) = df.column("dst_port") {
                if let Ok(s) = col.i64() {
                    for v in s.iter() {
                        if v == Some(123) {
                            n123 += 1;
                        }
                    }
                }
            }
        }
        out.insert(fam.to_string(), (n, n123));
    }
    out
}

/// Compare une source Rust (mode bruit) a sa reference Python ; renvoie les ecarts.
fn compare_noise(key: &str, file: &Path, expected: &Value) -> Vec<String> {
    let got = rust_counts_noise(file);
    let mut diffs = Vec::new();
    let exp = expected
        .as_object()
        .unwrap_or_else(|| panic!("reference invalide pour {key}"));
    for (fam, want) in exp {
        let want = want
            .as_object()
            .unwrap_or_else(|| panic!("reference non-objet {key}/{fam}"));
        let want_count =
            want["count"].as_i64().unwrap_or_else(|| panic!("count {key}/{fam}")) as usize;
        let want_123 =
            want["ntp123"].as_i64().unwrap_or_else(|| panic!("ntp123 {key}/{fam}")) as usize;
        let (have_count, have_123) = *got
            .get(fam.as_str())
            .unwrap_or_else(|| panic!("famille {fam} absente du cote Rust"));
        if have_count != want_count {
            diffs.push(format!("{key}/{fam}.count: python={want_count} rust={have_count}"));
        }
        if have_123 != want_123 {
            diffs.push(format!("{key}/{fam}.ntp123: python={want_123} rust={have_123}"));
        }
    }
    diffs
}

#[test]
fn convergence_bruit_sources_ntp() {
    let _g = NOISE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let root = repo_root();
    let refs: Value =
        serde_json::from_str(include_str!("noise_refs.json")).expect("noise_refs.json valide");
    let baseline: Value = serde_json::from_str(include_str!("noise_baseline.json"))
        .expect("noise_baseline.json valide");
    let mut diffs = Vec::new();
    let mut done = 0usize;
    for (key, expected) in refs.as_object().expect("objet de references bruit") {
        let Some(p) = source_path(&root, key) else {
            eprintln!("source {key} absente, ignoree");
            continue;
        };
        // Anti-vacuite : la baseline (env NON defini) doit contenir du NTP 123,
        // sinon "disparition sous bruit" ne prouverait rien.
        if let Some(b) = baseline.get(key.as_str()).and_then(|v| v.get("connect")) {
            let base_123 = b["ntp123"].as_i64().unwrap_or(0);
            assert!(
                base_123 > 0,
                "baseline {key} sans NTP 123 : le test bruit serait vacueux"
            );
        }
        // On pose KUNAI_NOISE=true pour tout le cycle de detection de cette source.
        std::env::set_var("KUNAI_NOISE", "true");
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            compare_noise(key, &p, expected)
        }));
        std::env::remove_var("KUNAI_NOISE");
        diffs.extend(r.unwrap_or_else(|_| panic!("panic dans compare_noise({key})")));
        done += 1;
    }
    assert_eq!(done, 3, "3 sources NTP attendues dans noise_refs.json");
    assert!(
        diffs.is_empty(),
        "ecarts Python/Rust en mode bruit : {diffs:#?} ({} ecart(s))",
        diffs.len()
    );
}
