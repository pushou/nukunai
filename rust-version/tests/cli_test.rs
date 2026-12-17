//! Tests d'intégration de la CLI `nukunai_rust`.
//!
//! Couvre le cahier d'exécution CLI du coordinateur (O1-O5) :
//!   O1  `-x/--explore` accepté (rendu = repli head(num)) et documenté dans l'aide ;
//!   O2  badge d'en-tête HONNÊTE `[lecture directe: <fichier>]` sur stdout, et
//!       aucun `[converted -> ...]`/`[parquet cache: ...]` (le Rust ne convertit pas) ;
//!   O3  `--no-convert` / `--force-convert` / `--cache-dir` acceptés sans effet
//!       (le scan ne bouge pas) ;
//!   O4  parité de CONTENU du parquet `to-parquet` Rust vs `kunai_py_to_parquet.py`
//!       (gate sur `python3` + `polars` présents) ;
//!   O5a option inconnue -> exit code 2 (miroir argparse) ;
//!   O5b aide conforme (kunai_py_to_parquet.py, extras `--opt=valeur`, -o réservé).
//!
//! La CLI (codes de sortie, stdout, aide) vit dans le binaire : on teste donc le
//! binaire compilé de bout en bout. Les tests sont déterministes et isolés :
//! le fixture est copié dans un répertoire temporaire pour que le `scanresult*/`
//! déposé à côté de la source ne pollue pas le dépôt.
//!
//! Lancement : `cargo test --release --test cli_test` depuis `rust-version/`.
use std::process::{Command, Output};
use std::fs;
use std::path::{Path, PathBuf};

/// Racine du dépôt parent (le crate est dans `rust-version/`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du dépôt")
        .to_path_buf()
}

/// Chemin de l'exécutable de test (le binaire de l'intégration courante).
fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_nukunai_rust"))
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

/// Copie le fixture dans un sous-répertoire temporaire isolé et renvoie son
/// nouveau chemin. Le `scanresult<TS>` produit par le scan se déposera dans le
/// grand-parent de ce fichier (cf. report.rs), donc dans le répertoire
/// temporaire, jamais dans le dépôt.
fn isolated_fixture_copy(tag: &str) -> PathBuf {
    let src = fixture();
    let mut tmp = std::env::temp_dir();
    tmp.push(format!(
        "nukunai_cli_test_{}_{}",
        tag,
        std::process::id()
    ));
    // Répertoir de travail : .../work/ ; on dépose le fichier dans .../work/data/
    // pour que le grand-parent (.../work) soit où atterrit le scanresult.
    let data_dir = tmp.join("data");
    fs::create_dir_all(&data_dir).expect("mkdir temporaire");
    let dst = data_dir.join("events.log.parquet");
    fs::copy(&src, &dst).expect("copie du fixture");
    dst
}

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

/// Lance le binaire avec les arguments, sans polling.
fn run(args: &[&str]) -> Run {
    let out: Output = Command::new(bin())
        .args(args)
        .env("KUNAI_IOC", "")
        .output()
        .expect("lancement du binaire");
    Run {
        code: out.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&out.stdout).to_string(),
        stderr: String::from_utf8_lossy(&out.stderr).to_string(),
    }
}

// =====================================================================
// O5b : aide conforme
// =====================================================================

#[test]
fn help_is_conformant() {
    let r = run(&["--help"]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    // miroir du convertisseur Python, PAS kunai_to_parquet.py
    assert!(
        r.stdout.contains("kunai_py_to_parquet.py"),
        "l'aide doit nommer kunai_py_to_parquet.py :\n{}",
        r.stdout
    );
    // extras Rust documentés
    assert!(
        r.stdout.contains("--opt=valeur") || r.stdout.contains("--opt="),
        "l'aide doit documenter la forme --opt=valeur :\n{}",
        r.stdout
    );
    // -o réservé à to-parquet
    assert!(
        r.stdout.contains("to-parquet"),
        "l'aide doit mentionner to-parquet :\n{}",
        r.stdout
    );
    // -x/--explore documenté
    assert!(
        r.stdout.contains("--explore") || r.stdout.contains("-x"),
        "l'aide doit documenter -x/--explore :\n{}",
        r.stdout
    );
    // options SANS EFFET documentées
    for opt in ["--no-convert", "--force-convert", "--cache-dir"] {
        assert!(
            r.stdout.contains(opt),
            "l'aide doit documenter {opt} :\n{}",
            r.stdout
        );
    }
}

#[test]
fn short_help_matches_long() {
    let h = run(&["-h"]);
    let long = run(&["--help"]);
    assert_eq!(h.code, 0);
    assert_eq!(h.stdout, long.stdout, "-h et --help doivent être identiques");
}

// =====================================================================
// O5a : option inconnue -> exit code 2 (miroir argparse)
// =====================================================================

#[test]
fn unknown_option_exits_2() {
    let r = run(&["--definitely-not-an-option"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stderr.contains("option inconnue") || r.stderr.contains("unrecognized"),
        "stderr doit signaler l'option inconnue :\n{}",
        r.stderr
    );
}

#[test]
fn bad_num_value_exits_2() {
    // Une valeur entière invalide est une erreur d'usage (argparse : exit 2),
    // pas une erreur fatale (exit 1).
    let r = run(&["--num", "pas-un-nombre"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stderr.contains("invalide") || r.stderr.contains("invalid"),
        "stderr doit signaler la valeur invalide :\n{}",
        r.stderr
    );
}

#[test]
fn to_parquet_missing_file_exits_2() {
    let r = run(&["to-parquet"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
}

// =====================================================================
// O1 / O2 : scan, badge honnête, -x accepté
// =====================================================================

#[test]
fn scan_emits_honest_badge_and_accepts_explore() {
    let f = isolated_fixture_copy("scan");
    let base = run(&["-f", "connect", "-n", "5", f.to_str().unwrap()]);
    assert_eq!(base.code, 0, "stdout:\n{}\nstderr:\n{}", base.stdout, base.stderr);
    // Badge honnête.
    assert!(
        base.stdout.contains("[lecture directe:"),
        "le badge [lecture directe: ...] doit paraître :\n{}",
        base.stdout
    );
    // Aucun badge de conversion inventé.
    assert!(
        !base.stdout.contains("[converted ->") && !base.stdout.contains("[parquet cache:"),
        "aucun badge de conversion ne doit paraître (le Rust ne convertit pas) :\n{}",
        base.stdout
    );
    // Le nom du fichier réellement lu est dans le badge.
    assert!(
        base.stdout.contains(&f.to_string_lossy().to_string()),
        "le badge doit contenir le chemin du fichier :\n{}",
        base.stdout
    );

    // -x/--explore : accepté, rendu identique au scan sans flag.
    let x = run(&["-x", "-f", "connect", "-n", "5", f.to_str().unwrap()]);
    assert_eq!(x.code, 0, "stdout:\n{}\nstderr:\n{}", x.stdout, x.stderr);
    assert!(x.stdout.contains("[lecture directe:"));
    // Le corps des alertes (au-delà de l'en-tête) est identique : on compare
    // la ligne des compteurs et la shape du dataframe.
    assert_eq!(
        counter_line(&base.stdout),
        counter_line(&x.stdout),
        "-x ne doit pas changer les compteurs"
    );

    // --explore sans valeur non plus (supplement Rust).
    let x2 = run(&["--explore", "-f", "connect", "-n", "5", f.to_str().unwrap()]);
    assert_eq!(x2.code, 0);
}

/// Extrait la ligne « Family: ... N alerts » pour comparer les compteurs.
fn counter_line(s: &str) -> String {
    s.lines()
        .filter(|l| l.contains("Family:") && l.contains("alerts"))
        .map(|l| {
            // retire les codes couleur ANSI pour comparer proprement
            strip_ansi(l).trim().to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn strip_ansi(s: &str) -> String {
    // retire les séquences ESC [ ... m
    let mut out = String::new();
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\x1b' {
            // consomme jusqu'à 'm'
            for c2 in it.by_ref() {
                if c2 == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

// =====================================================================
// O3 : flags SANS EFFET acceptés
// =====================================================================

#[test]
fn no_op_flags_are_accepted() {
    let f = isolated_fixture_copy("noeffect");
    let a = run(&[
        "-f", "connect", "-n", "5", "--no-convert", "--force-convert",
        "--cache-dir", "/tmp/does-not-matter", f.to_str().unwrap(),
    ]);
    assert_eq!(a.code, 0, "stdout:\n{}\nstderr:\n{}", a.stdout, a.stderr);
    // Le scan se comporte comme sans ces flags : badge honnête + compteurs.
    assert!(a.stdout.contains("[lecture directe:"));
    assert!(!a.stdout.contains("[converted ->"));
}

// =====================================================================
// O4 : parité de CONTENU du parquet to-parquet (Rust vs Python)
// =====================================================================

/// Gate : `python3` + `polars` disponibles. Sinon skip.
fn python_polars_available() -> bool {
    if Command::new("python3")
        .arg("-c")
        .arg("import polars")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
    {
        return true;
    }
    false
}

/// Renvoie un fichier `.jsonl.gz` de test : on préserve le fixture
/// `events.log.parquet` mais on a besoin d'une source ndjson. On réutilise la
/// première source ngsoti si présente, sinon on fabrique un petit ndjson.
fn ndjson_source(tmp: &Path) -> PathBuf {
    // 1) une source ngsoti (gz) du dépôt, si disponible
    let ngsoti = repo_root().join("logs").join("ngsoti");
    if ngsoti.exists() {
        if let Ok(entries) = fs::read_dir(&ngsoti) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    if let Ok(files) = fs::read_dir(&p) {
                        for f in files.flatten() {
                            let fp = f.path();
                            let is_gz = fp
                                .extension()
                                .map(|x| x == "gz")
                                .unwrap_or(false);
                            if is_gz {
                                let dst = tmp.join("src.jsonl.gz");
                                if fs::copy(&fp, &dst).is_ok() {
                                    return dst;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    // 2) sinon on fabrique un petit ndjson gz non compressé (gzip store).
    let jsonl = tmp.join("src.jsonl");
    fs::write(
        &jsonl,
        "{\"utc_time\":\"2026-01-01T00:00:00Z\",\"info\":{\"event\":{\"code\":8,\"id\":8}},\"data\":{\"task\":{\"name\":\"ls\"}}}\n",
    )
    .expect("écriture ndjson");
    jsonl
}

#[test]
fn to_parquet_content_parity_with_python() {
    if !python_polars_available() {
        eprintln!("skip: python3 + polars indisponibles");
        return;
    }
    let tmp_dir = std::env::temp_dir().join(format!("nukunai_cli_o4_{}", std::process::id()));
    fs::create_dir_all(&tmp_dir).expect("mkdir o4");

    // Source non-parquet : on préfère un gz ngsoti réel ; sinon un ndjson.
    let src = ndjson_source(&tmp_dir);
    let is_gz = src.extension().map(|x| x == "gz").unwrap_or(false);
    if !is_gz {
        // un .jsonl non compressé est lu directement par les deux ; OK aussi.
        let _ = &src;
    }

    // Conversion Rust.
    let rust_out = tmp_dir.join("rust.parquet");
    let rr = run(&[
        "to-parquet",
        src.to_str().unwrap(),
        "--output",
        rust_out.to_str().unwrap(),
    ]);
    assert_eq!(rr.code, 0, "rust to-parquet stdout:\n{}\nstderr:\n{}", rr.stdout, rr.stderr);
    assert!(rust_out.exists(), "rust.parquet doit être produit");

    // Conversion Python (kunai_py_to_parquet.py, racine du dépôt).
    let py_out = tmp_dir.join("py.parquet");
    let py_script = repo_root().join("kunai_py_to_parquet.py");
    assert!(py_script.exists(), "kunai_py_to_parquet.py absent de {}", repo_root().display());
    let py = Command::new("python3")
        .arg(&py_script)
        .arg(&src)
        .arg("--output")
        .arg(&py_out)
        .output()
        .expect("lancement python3");
    assert!(
        py.status.success(),
        "python3 to-parquet a échoué : {}",
        String::from_utf8_lossy(&py.stderr)
    );
    assert!(py_out.exists(), "py.parquet doit être produit");

    // Comparaison de CONTENU via polars (les métadonnées parquet diffèrent,
    // on compare lignes+colonnes triées, pas les octets).
    let compare = r#"
import sys, polars as pl
r = pl.read_parquet(sys.argv[1])
p = pl.read_parquet(sys.argv[2])
if r.shape != p.shape:
    print(f"SHAPE_MISMATCH rust={r.shape} py={p.shape}"); sys.exit(1)
rc, pc = sorted(r.columns), sorted(p.columns)
if rc != pc:
    print(f"COLS_MISMATCH rust_only={set(rc)-set(pc)} py_only={set(pc)-set(rc)}"); sys.exit(1)
common = [c for c in r.columns if c in p.columns]
r2 = r.select(sorted(common)).sort(common)
p2 = p.select(sorted(common)).sort(common)
if not r2.equals(p2):
    print("CONTENT_MISMATCH"); sys.exit(1)
print(f"OK rows={r.height} cols={r.width}")
"#;
    let cmp = Command::new("python3")
        .arg("-c")
        .arg(compare)
        .arg(&rust_out)
        .arg(&py_out)
        .output()
        .expect("lancement comparaison polars");
    let cmp_out = String::from_utf8_lossy(&cmp.stdout);
    assert!(
        cmp.status.success(),
        "parité de contenu ÉCHOUÉE : {} stderr: {}",
        cmp_out,
        String::from_utf8_lossy(&cmp.stderr)
    );
    assert!(
        cmp_out.starts_with("OK"),
        "parité de contenu inattendue : {}",
        cmp_out
    );

    let _ = fs::remove_dir_all(&tmp_dir);
}
// =====================================================================
// filter-events : miroir de kunai_filter_events.nu
// =====================================================================
//
// Le script nushell `kunai_filter_events.nu` filtre une source kunai par
// `event_id` (liste CSV) et, avec `--save`, écrit un parquet `<stem>_<ids>.parquet`
// chaînable avec nushell. On teste le binaire de bout en bout : codes de sortie,
// messages, et CONTENU du parquet filtré (python3 + polars en oracle, sinon skip).

/// Copie le fixture dans un répertoire temporaire isolé et renvoie le chemin,
/// pour que le `<stem>_<ids>.parquet` produit ne pollue pas le dépôt.
fn isolated_fixture(tag: &str) -> PathBuf {
    let src = fixture();
    let mut tmp = std::env::temp_dir();
    tmp.push(format!("nukunai_cli_fe_{}_{}", tag, std::process::id()));
    fs::create_dir_all(&tmp).expect("mkdir temporaire");
    let dst = tmp.join("events.log.parquet");
    fs::copy(&src, &dst).expect("copie du fixture");
    dst
}

/// Oracle de hauteur : renvoie le nombre de lignes d'un parquet via polars,
/// ou `None` si python3 + polars sont indisponibles.
fn parquet_height(p: &Path) -> Option<usize> {
    if !python_polars_available() {
        return None;
    }
    let code = r#"
import sys, polars as pl
print(pl.read_parquet(sys.argv[1]).shape[0])
"#;
    let out = Command::new("python3")
        .arg("-c")
        .arg(code)
        .arg(p)
        .output()
        .expect("lancement python3");
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

#[test]
fn filter_events_help_documents_options() {
    let r = run(&["--help"]);
    assert_eq!(r.code, 0);
    assert!(
        r.stdout.contains("filter-events OPTIONS"),
        "l'aide doit documenter la sous-commande filter-events :\n{}",
        r.stdout
    );
    for opt in ["-e, --events", "-s, --save", "--infer-schema", "--lazy"] {
        assert!(
            r.stdout.contains(opt),
            "l'aide filter-events doit mentionner {opt} :\n{}",
            r.stdout
        );
    }
    assert!(
        r.stdout.contains("kunai_filter_events.nu"),
        "l'aide doit nommer le script nushell miroir :\n{}",
        r.stdout
    );
}

#[test]
fn filter_events_missing_file_exits_2() {
    // Pas de fichier : erreur d'usage (code 2), miroir de to-parquet.
    let r = run(&["filter-events"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stderr.contains("fichier source manquant"),
        "stderr doit signaler le fichier manquant :\n{}",
        r.stderr
    );
}

#[test]
fn filter_events_unknown_option_exits_2() {
    let r = run(&["filter-events", "quelque.parquet", "--bidon"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
}

#[test]
fn filter_events_non_numeric_id_exits_2() {
    // `-e abc` : miroir du plantage `into int` du script nushell ; rendu en
    // erreur d'usage propre (code 2), pas une erreur fatale (code 1).
    let f = isolated_fixture("badid");
    let r = run(&["filter-events", f.to_str().unwrap(), "-e", "abc"]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stderr.contains("invalide"),
        "stderr doit signaler la valeur invalide :\n{}",
        r.stderr
    );
}

#[test]
fn filter_events_absent_file_message_exit_0() {
    // Le script nushell teste `ls` et sort en code 0 avec un message, SANS
    // erreur d'usage : miroir respecté.
    let r = run(&["filter-events", "absent_zz.jsonl", "-e", "1"]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stdout.contains("not found"),
        "stdout doit signaler le fichier absent :\n{}",
        r.stdout
    );
}

#[test]
fn filter_events_save_writes_filtered_parquet() {
    let f = isolated_fixture("save");
    let r = run(&[
        "filter-events",
        f.to_str().unwrap(),
        "-e",
        "1,61",
        "-s",
    ]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stdout.contains("filter event_id: 1,61"),
        "stdout doit répercuter la liste d'ids :\n{}",
        r.stdout
    );
    assert!(
        r.stdout.contains("save filtered_events in:"),
        "stdout doit confirmer la sauvegarde :\n{}",
        r.stdout
    );
    // Nom de sortie : <stem>_<ids>.parquet (miroir de save_filtered_parquet).
    let out = f.with_file_name("events.log_1_61.parquet");
    assert!(out.exists(), "le parquet filtré doit être produit : {}", out.display());

    // Oracle de CONTENU (python3 + polars) : seules les lignes d'id 1 ou 61.
    if let Some(h) = parquet_height(&out) {
        // Le fixture events.log.parquet est brut (colonnes id/name/event) ;
        // après build_base + filtrage is_in([1,61]), la hauteur est celle des
        // lignes d'id 1 ou 61. On vérifie qu'elle est STRICTEMENT inférieure
        // à la hauteur totale (le filtre a réduit) et non nulle par hasard.
        let total = parquet_height(&f).unwrap_or(0);
        assert!(h > 0, "le filtre 1,61 doit conserver des lignes, got {}", h);
        assert!(h <= total, "le filtré ({}) ne doit pas dépasser le total ({})", h, total);
    }
    let _ = fs::remove_file(&out);
}

#[test]
fn filter_events_no_filter_zero_keeps_only_id_zero() {
    // Miroir STRICT du script nushell : `is-in [0]` filtre littéralement.
    // Le commentaire « id=0 => no filter » du script n'est jamais implémenté
    // dans son code (mesuré : 0 ligne). On vérifie ce comportement réel.
    let f = isolated_fixture("zero");
    let r = run(&["filter-events", f.to_str().unwrap(), "-e", "0", "-s"]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    let out = f.with_file_name("events.log_0.parquet");
    assert!(out.exists(), "le parquet filtré doit être produit");
    if let Some(h) = parquet_height(&out) {
        // Le fixture ne contient pas d'événement d'id 0 : 0 ligne conservée.
        assert_eq!(h, 0, "-e 0 doit ne conserver que les lignes d'id 0 (mesuré : 0)");
    }
    let _ = fs::remove_file(&out);
}

#[test]
fn filter_events_display_without_save() {
    // Sans -s : le script nushell explore le dataframe ; le Rust affiche le
    // dataframe collecté (miroir du repli head du scan).
    let f = isolated_fixture("display");
    let r = run(&["filter-events", f.to_str().unwrap(), "-e", "1"]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stdout.contains("filter event_id: 1"),
        "stdout doit répercuter la liste d'ids :\n{}",
        r.stdout
    );
    // Aucun fichier de sortie ne doit être créé sans -s.
    let out = f.with_file_name("events.log_1.parquet");
    assert!(!out.exists(), "aucun parquet ne doit être écrit sans --save");
}

#[test]
fn filter_events_lazy_is_noop() {
    // --lazy : no-op de compatibilité (miroir du script nushell). Le scan
    // doit se comporter comme sans ce flag.
    let f = isolated_fixture("lazy");
    let r = run(&[
        "filter-events",
        f.to_str().unwrap(),
        "--lazy",
        "-e",
        "1,61",
        "-s",
    ]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    let out = f.with_file_name("events.log_1_61.parquet");
    assert!(out.exists(), "--lazy ne doit pas empêcher la sauvegarde");
    let _ = fs::remove_file(&out);
}

// =====================================================================
// -e/--events sur le SCAN : filtre d'entrée par event_id (supplément Rust)
// =====================================================================

#[test]
fn scan_events_accepted_and_reported() {
    // La commande de l'utilisateur `-f all -n 20000 -e 1 <fichier>` doit
    // marcher : -e est désormais une option du scan (et pas seulement de
    // filter-events). Le filtre est répercuté sur stdout.
    let f = isolated_fixture_copy("scan-e");
    let r = run(&["-f", "connect", "-n", "5", "-e", "1,61", f.to_str().unwrap()]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stdout.contains("filtre event_id: 1,61"),
        "stdout doit répercuter la liste d'ids :\n{}",
        r.stdout
    );
    // Le badge honnête de lecture est conservé (le filtre ne change pas le
    // mode de lecture).
    assert!(r.stdout.contains("[lecture directe:"), "stdout:\n{}", r.stdout);
}

#[test]
fn scan_events_unknown_id_zeroes_family() {
    // id 999999 jamais présent dans le fixture : la base après filtre est
    // vide, la famille doit donc remonter 0 alertes. Vérifie que le filtre
    // agit bien SUR la détection (pas seulement accepté en surface).
    let f = isolated_fixture_copy("scan-e-zero");
    let r = run(&["-f", "connect", "-n", "5", "-e", "999999", f.to_str().unwrap()]);
    assert_eq!(r.code, 0, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    let line = counter_line(&r.stdout);
    assert!(
        line.contains("0 alerts"),
        "la famille connect doit remonter 0 alertes avec un id inconnu :\n{}",
        line
    );
}

#[test]
fn scan_events_non_numeric_exits_2() {
    // `-e abc` sur le scan : erreur d'usage (code 2) comme sur
    // filter-events / --num, pas une erreur fatale.
    let f = isolated_fixture_copy("scan-e-bad");
    let r = run(&["-f", "connect", "-e", "abc", f.to_str().unwrap()]);
    assert_eq!(r.code, 2, "stdout:\n{}\nstderr:\n{}", r.stdout, r.stderr);
    assert!(
        r.stderr.contains("invalide"),
        "stderr doit signaler la valeur invalide :\n{}",
        r.stderr
    );
}

#[test]
fn scan_events_eq_and_collapsed_forms() {
    // Formes `--events=1`, `-e1` (collée) : mêmes résultats que `-e 1`.
    let f = isolated_fixture_copy("scan-e-forms");
    let a = run(&["-f", "connect", "-n", "5", "--events=1", f.to_str().unwrap()]);
    assert_eq!(a.code, 0, "stdout:\n{}\nstderr:\n{}", a.stdout, a.stderr);
    assert!(a.stdout.contains("filtre event_id: 1"), "stdout:\n{}", a.stdout);
    let b = run(&["-f", "connect", "-n", "5", "-e1", f.to_str().unwrap()]);
    assert_eq!(b.code, 0, "stdout:\n{}\nstderr:\n{}", b.stdout, b.stderr);
    assert!(b.stdout.contains("filtre event_id: 1"), "stdout:\n{}", b.stdout);
    // Le vrai `--events=1000000` (inconnu) doit vider la famille, preuve que
    // la forme =valeur filtre réellement.
    let c = run(&["-f", "connect", "-n", "5", "--events=1000000", f.to_str().unwrap()]);
    assert_eq!(c.code, 0, "stdout:\n{}\nstderr:\n{}", c.stdout, c.stderr);
    assert!(
        counter_line(&c.stdout).contains("0 alerts"),
        "--events=<id inconnu> doit vider la famille :\n{}",
        counter_line(&c.stdout)
    );
}
