//! Test de vérité terrain : les fixtures `report_md_ref.md` et
//! `report_json_digest.json` sont réellement lus et comparés au rapport produit
//! par le portage Rust.
//!
//! Ce test prouve que :
//! 1. Le `.md` produit par `write_report` est identique octet par octet au
//!    fixture `report_md_ref.md` (md5 `f47bffe79af25c657185b49c3c0bce3a`).
//! 2. Le `.json` produit a les mêmes champs intégraux que le digest (clés,
//!    compteurs, schema_version, bilan_totaux).
//! 3. Le `sha256_normalise` du JSON Rust, après normalisation des 3 champs
//!    dépendants de l'horloge/chemin (`generated_at`, `scan_ts`, `sample.file`),
//!    est égal au `sha256_normalise` du fixture (`baa4d095...`).
//!
//! Convention de normalisation (figée, voir `tests/gen_json_digest.py`) :
//! - `generated_at` (racine) → marqueur `<generated_at>`
//! - `scan_ts` (racine) → marqueur `<scan_ts>`
//! - `sample.file` → marqueur `<file>`
//! Le sha256 est calculé sur le document normalisé sérialisé avec
//! `json.dumps(indent=1, ensure_ascii=False, default=str)` (mirror Python
//! engine.py:1192), SANS newline final, UTF-8.
//!
//! PIÈGE `octets_bruts` : le fixture vaut 551447 (taille du .json PYTHON). La
//! taille du .json Rust depend du repertoire de travail, le chemin source etant
//! dans `sample.file` (551437 avec un scratch de 78 caracteres). NE PAS comparer
//! `octets_bruts` a la taille du fichier Rust : ce serait un test faux. La taille
//! comparable est `octets_normalise` (document normalise, marqueurs en place) :
//! 551349 des deux cotes, assertee en plus du sha256_normalise.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// SHA-256 pur Rust (std, sans dépendance externe).
/// Implémentation minimaliste validée contre les vecteurs de test RFC 6234.
mod sha256 {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    pub fn sha256(data: &[u8]) -> [u8; 32] {
        let mut h: [u32; 8] = [
            0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
            0x5be0cd19,
        ];

        let mut msg = data.to_vec();
        let bit_len = (data.len() as u64) * 8;
        msg.push(0x80);
        while msg.len() % 64 != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&bit_len.to_be_bytes());

        for chunk in msg.chunks(64) {
            let mut w = [0u32; 64];
            for i in 0..16 {
                w[i] = u32::from_be_bytes([
                    chunk[i * 4],
                    chunk[i * 4 + 1],
                    chunk[i * 4 + 2],
                    chunk[i * 4 + 3],
                ]);
            }
            for i in 16..64 {
                let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
                let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
                w[i] = w[i - 16]
                    .wrapping_add(s0)
                    .wrapping_add(w[i - 7])
                    .wrapping_add(s1);
            }

            let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;

            for i in 0..64 {
                let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
                let ch = (e & f) ^ ((!e) & g);
                let temp1 = hh
                    .wrapping_add(s1)
                    .wrapping_add(ch)
                    .wrapping_add(K[i])
                    .wrapping_add(w[i]);
                let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
                let maj = (a & b) ^ (a & c) ^ (b & c);
                let temp2 = s0.wrapping_add(maj);

                hh = g;
                g = f;
                f = e;
                e = d.wrapping_add(temp1);
                d = c;
                c = b;
                b = a;
                a = temp1.wrapping_add(temp2);
            }

            h[0] = h[0].wrapping_add(a);
            h[1] = h[1].wrapping_add(b);
            h[2] = h[2].wrapping_add(c);
            h[3] = h[3].wrapping_add(d);
            h[4] = h[4].wrapping_add(e);
            h[5] = h[5].wrapping_add(f);
            h[6] = h[6].wrapping_add(g);
            h[7] = h[7].wrapping_add(hh);
        }

        let mut out = [0u8; 32];
        for (i, &word) in h.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    pub fn sha256_hex(data: &[u8]) -> String {
        let hash = sha256(data);
        hash.iter().map(|b| format!("{:02x}", b)).collect()
    }
}

/// Normalise un document JSON : remplace les 3 champs dépendants de l'horloge
/// ou du chemin par des marqueurs (convention `<generated_at>/<scan_ts>/<file>`).
fn normalise_document(doc: &mut serde_json::Map<String, serde_json::Value>) {
    doc.insert(
        "generated_at".to_string(),
        serde_json::Value::String("<generated_at>".to_string()),
    );
    doc.insert(
        "scan_ts".to_string(),
        serde_json::Value::String("<scan_ts>".to_string()),
    );
    if let Some(sample) = doc.get_mut("sample").and_then(|v| v.as_object_mut()) {
        sample.insert(
            "file".to_string(),
            serde_json::Value::String("<file>".to_string()),
        );
    }
}

/// Sérialise un `serde_json::Value` exactement comme Python
/// `json.dumps(value, indent=1, ensure_ascii=False, default=str)` (engine.py:1192).
/// Mirror de `py_json_dump` dans `src/report.rs`.
fn py_json_dump(v: &serde_json::Value, depth: usize) -> String {
    let pad = " ".repeat(depth);
    let pad_in = " ".repeat(depth + 1);
    match v {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(b) => {
            if *b {
                "true"
            } else {
                "false"
            }
            .to_string()
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => py_json_string(s),
        serde_json::Value::Array(arr) => {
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
        serde_json::Value::Object(map) => {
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
/// `\uxxxx` pour les non-ASCII (ensure_ascii=False).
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

/// Normalise les 3 champs horloge/chemin d'un document JSON.
fn normalise_clone(doc: &serde_json::Value) -> serde_json::Value {
    let normalisee = {
        let mut clone = doc.clone();
        if let Some(obj) = clone.as_object_mut() {
            normalise_document(obj);
        }
        clone
    };
    normalisee
}

/// Calcule le sha256_normalise d'un document JSON, et la taille en octets du
/// document normalise serialise (memes conventions que `gen_json_digest.py`).
/// La taille normalisee est la seule taille comparable entre Python et Rust :
/// `sample.file` est remplace par un marqueur, donc la longueur du chemin de
/// travail ne rentre plus dedans (contrairement a `octets_bruts`).
fn digest_normalise(doc: &serde_json::Value) -> (String, usize) {
    let s = py_json_dump(&normalise_clone(doc), 0);
    (sha256::sha256_hex(s.as_bytes()), s.len())
}

/// Compare deux documents `.md` octet par octet. Renvoie `None` si identiques,
/// sinon la PREMIERE divergence : `(numero_de_ligne_1_base, ligne_produit,
/// ligne_fixture)`. C'est la fonction de garde UNIQUEMENT testee par le test de
/// sensibilite (cf. `sensibilite_modification_caractere_md`) : on lui donne un
/// `.md` altere d'un octet et on verifie qu'elle signale bien la divergence.
fn premiere_differences_md(md_produit: &[u8], md_ref: &[u8]) -> Option<(usize, String, String)> {
    if md_produit == md_ref {
        return None;
    }
    let produit_str = String::from_utf8_lossy(md_produit);
    let ref_str = String::from_utf8_lossy(md_ref);
    for (i, (a, b)) in produit_str.lines().zip(ref_str.lines()).enumerate() {
        if a != b {
            return Some((i + 1, a.to_string(), b.to_string()));
        }
    }
    // Divergence de longueur (lignes communes identiques, l'une plus courte).
    let ligne = produit_str.lines().count().max(ref_str.lines().count()) + 1;
    Some((
        ligne,
        produit_str.lines().count().to_string(),
        ref_str.lines().count().to_string(),
    ))
}

/// Racine du dépôt parent (le crate est dans `rust-version/`), comme dans
/// `tests/report_test.rs` et `tests/cli_test.rs`.
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du dépôt")
        .to_path_buf()
}

/// Fixture : `<racine>/events.log.parquet` (md5 `d3fcc98784bbb18149679754e7ecc560`,
/// identique à `kunai_py_truth/ab12cd3_sample/events.log.parquet`, mais celui-ci
/// est HORS du dépôt et non garanti présent). Skip avec un `eprintln!` visible
/// si absente (plutôt qu'un `exit(0)` silencieux).
fn fixture() -> Option<PathBuf> {
    let p = repo_root().join("events.log.parquet");
    if !p.exists() {
        eprintln!("skip: fixture {} absente", p.display());
        return None;
    }
    Some(p)
}

/// Copie le fixture dans un dossier temporaire `<tmp>/ab12cd3_sample/` afin que
/// `write_report` écrive son `scanresult<TS>/` dans `<tmp>/` (grand-parent) sans
/// toucher au dépôt. Le nom du dossier parent (`ab12cd3_sample`) devient le hash
/// court du rapport : `ab12cd3_connect1_send_data1427.md`.
fn copie_fixture_parquet(tmp_dir: &Path) -> PathBuf {
    let src = fixture().expect("fixture parquet absente (skip déjà affiché)");
    let dst_dir = tmp_dir.join("ab12cd3_sample");
    fs::create_dir_all(&dst_dir).unwrap();
    let dst = dst_dir.join("events.log.parquet");
    fs::copy(&src, &dst).unwrap();
    dst
}

/// Répertoire temporaire de travail, pattern de `tests/cli_test.rs` :
/// `std::env::temp_dir().join(format!("nukunai_...", std::process::id()))`,
/// `remove_dir_all` avant, nettoyage à la fin. Pas de crate `tempfile`.
fn temp_dir_unique(tag: &str) -> PathBuf {
    let tmp = std::env::temp_dir().join(format!(
        "nukunai_report_truth_{}_{}",
        tag,
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    tmp
}

/// Test principal : le rapport produit par le portage Rust est identique au
/// fixture de vérité terrain.
#[test]
fn rapport_verite_terre_ab12cd3() {
    // Fixture absente : skip propre avec message visible (eprintln! + return).
    if fixture().is_none() {
        return;
    }

    // Répertoire temporaire isolé (pattern cli_test.rs : remove_dir_all avant).
    let tmp_path = temp_dir_unique("main");

    // 1. Copier le parquet dans ab12cd3_sample/ (le nom du dossier parent
    //    devient le hash court du rapport).
    let parquet_path = copie_fixture_parquet(&tmp_path);

    // 2. Charger la config et la base (signature de src/load.rs:29, comme
    //    examples/gen_report.rs : load_base(&file, 50000, false, None)).
    let cfg = nukunai_rust::cfg::load_cfg(None);
    let base = nukunai_rust::load::load_base(&parquet_path, 50000, false, None).unwrap();

    // 3. Écrire le rapport avec un horodatage fixe (KUNAI_IOC vide).
    let ts = "20261212_184302";
    let out = nukunai_rust::report::write_report(&cfg, &base, &parquet_path, ts, false).unwrap();

    // 4. Vérifier le nom du fichier de rapport.
    let md_path = &out.md;
    let md_name = md_path.file_name().unwrap().to_string_lossy();
    assert_eq!(
        md_name, "ab12cd3_connect1_send_data1427.md",
        "nom du .md incorrect : {}",
        md_name
    );

    let json_path = out.json.as_ref().expect("json attendu");
    let json_name = json_path.file_name().unwrap().to_string_lossy();
    assert_eq!(
        json_name, "ab12cd3_connect1_send_data1427.json",
        "nom du .json incorrect : {}",
        json_name
    );

    // 5. Comparer le .md byte-à-byte au fixture report_md_ref.md via la fonction
    //    de garde `premiere_differences_md` (également testée par le test de
    //    sensibilité).
    let md_produit = fs::read(md_path).unwrap();
    let md_ref_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("report_md_ref.md");
    let md_ref = fs::read(&md_ref_path).unwrap();

    if let Some((ligne, produit, fixture)) = premiere_differences_md(&md_produit, &md_ref) {
        panic!(
            "le .md diffère du fixture à la ligne {} :\n  produit : {}\n  fixture : {}",
            ligne, produit, fixture
        );
    }

    // Le fichier .json brut doit deja etre au format Python : round-trip exact.
    // (src/report.rs ecrivait un '\n' final que le Python n'ecrit pas :
    //  json.dump(...) n'ajoute jamais de saut de ligne final, alors que le .md
    //  en a un via "\n".join(rep["md"]) + "\n". Correction appliquee par le
    //  coordinateur dans src/report.rs : fs::write(&out_json, py_json_dump(...)).
    //  Les gardes ci-dessous verrouillent cette asymetrie md/json.)
    let json_brut = fs::read_to_string(json_path).unwrap();
    let json_produit: serde_json::Value = serde_json::from_str(&json_brut)
        .unwrap_or_else(|e| panic!(".json produit non parseable ({e}) : {}", &json_brut[..200.min(json_brut.len())]));
    assert_eq!(
        json_brut,
        py_json_dump(&json_produit, 0),
        "le .json Rust n'utilise pas la convention json.dumps(indent=1, ensure_ascii=False)"
    );
    // Pas de newline final cote JSON (contrairement au .md) : json.dump Python
    // n'en ecrit jamais un, le .md Python oui ("\n".join(...) + "\n").
    assert!(
        !json_brut.ends_with('\n'),
        "le .json Rust ne doit PAS se terminer par un newline (convention Python json.dump)"
    );
    assert!(
        json_brut.ends_with('}'),
        "le .json Rust doit se terminer par une accolade fermante (objet JSON complet)"
    );
    // Le .md, lui, se termine bien par un newline (asymetrie md/json).
    assert!(
        md_produit.last() == Some(&b'\n'),
        "le .md produit doit se terminer par un newline (convention Python)"
    );

    // 6. Vérifier les champs intégraux du JSON contre le digest.
    let digest_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("report_json_digest.json");
    let digest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&digest_path).unwrap()).unwrap();

    // `json_produit` vient d'être parsé depuis `json_brut` (plus haut) : les
    // gardes de forme et les gardes de valeurs portent donc sur le même contenu.

    // schema_version
    assert_eq!(
        json_produit["schema_version"], digest["schema_version"],
        "schema_version divergent"
    );

    // cles_racine DANS L'ORDRE
    let cles_racine_attendues = digest["cles_racine"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>();
    let cles_racine_produites: Vec<&str> = json_produit
        .as_object()
        .unwrap()
        .keys()
        .map(|s| s.as_str())
        .collect();
    assert_eq!(
        cles_racine_produites, cles_racine_attendues,
        "cles_racine divergentes (ordre compris)"
    );

    // cles_bilan
    let cles_bilan_attendues = digest["cles_bilan"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>();
    let cles_bilan_produites: Vec<&str> = json_produit["bilan"]
        .as_object()
        .unwrap()
        .keys()
        .map(|s| s.as_str())
        .collect();
    assert_eq!(
        cles_bilan_produites, cles_bilan_attendues,
        "cles_bilan divergentes (ordre compris)"
    );

    // fam_counts
    assert_eq!(
        json_produit["fam_counts"], digest["fam_counts"],
        "fam_counts divergents"
    );

    // nb_lignes_par_famille
    let nb_lignes_attendues = digest["nb_lignes_par_famille"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_u64().unwrap()))
        .collect::<BTreeMap<_, _>>();
    let nb_lignes_produites: BTreeMap<_, _> = json_produit["families"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_array().unwrap().len() as u64))
        .collect();
    assert_eq!(
        nb_lignes_produites, nb_lignes_attendues,
        "nb_lignes_par_famille divergent"
    );

    // bilan_totaux
    assert_eq!(
        json_produit["bilan"]["ipports"]
            .as_array()
            .unwrap()
            .len() as u64,
        digest["bilan_totaux"]["ipports"].as_u64().unwrap(),
        "bilan_totaux.ipports divergent"
    );
    assert_eq!(
        json_produit["bilan"]["urls"].as_array().unwrap().len() as u64,
        digest["bilan_totaux"]["urls"].as_u64().unwrap(),
        "bilan_totaux.urls divergent"
    );
    assert_eq!(
        json_produit["bilan"]["files"].as_array().unwrap().len() as u64,
        digest["bilan_totaux"]["files"].as_u64().unwrap(),
        "bilan_totaux.files divergent"
    );

    // 7. sha256_normalise : le JSON Rust normalisé doit donner le même sha que
    //    le fixture.
    let (sha_produit, octets_normalise_produit) = digest_normalise(&json_produit);
    let sha_attendu = digest["sha256_normalise"].as_str().unwrap();
    assert_eq!(
        sha_produit, sha_attendu,
        "sha256_normalise divergent (produit={} attendu={})",
        sha_produit, sha_attendu
    );

    // PIÈGE octets_bruts : le fixture vaut 551447, la taille du .json PYTHON. La
    // taille du .json Rust depend du repertoire de travail (le chemin source est
    // dans `sample.file`) : 551437 avec un scratch de 78 caracteres, pas 551447.
    // L'asserter reviendrait a tester le nom d'un repertoire temporaire, donc on
    // ne compare PAS octets_bruts a la taille du fichier Rust. On vérifie seulement
    // que le champ existe et est un entier positif.
    let octets_bruts = digest["octets_bruts"].as_u64().unwrap();
    assert!(octets_bruts > 0, "octets_bruts doit être positif");

    // Ce qui est comparable, et ce qui verrouille la forme du fichier : la taille
    // du document NORMALISE (champs horloge/chemin remplacés par des marqueurs).
    // Elle ne depend plus du chemin de travail, et un newline final ajoute, une
    // indentation differente ou un champ en trop la deplacerait.
    let octets_normalise_attendu = digest["octets_normalise"].as_u64().unwrap() as usize;
    assert_eq!(
        octets_normalise_produit, octets_normalise_attendu,
        "taille du document normalise divergente (produit={} attendu={})",
        octets_normalise_produit, octets_normalise_attendu
    );

    // Nettoyage final du répertoire temporaire (pattern cli_test.rs).
    let _ = fs::remove_dir_all(&tmp_path);
}

/// Test de sensibilité : prouve que les COMPARAISONS du test principal sont
/// réellement sensibles, via la MÊME fonction de garde `premiere_differences_md`
/// (pas en modifiant le .md produit et en asserting qu'il diffère du fixture,
/// ce qui serait vrai par construction).
#[test]
fn sensibilite_modification_caractere_md() {
    // Fixture absente : skip propre avec message visible (eprintln! + return).
    if fixture().is_none() {
        return;
    }

    let tmp_path = temp_dir_unique("sensibilite");

    let parquet_path = copie_fixture_parquet(&tmp_path);
    let cfg = nukunai_rust::cfg::load_cfg(None);
    let base = nukunai_rust::load::load_base(&parquet_path, 50000, false, None).unwrap();

    let ts = "20261212_184302";
    let out = nukunai_rust::report::write_report(&cfg, &base, &parquet_path, ts, false).unwrap();

    let md_path = &out.md;
    let md_ref_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("report_md_ref.md");

    let md_produit = fs::read(md_path).unwrap();
    let md_ref = fs::read(&md_ref_path).unwrap();

    // (a) Le .md produit est identique au fixture : la garde renvoie None.
    assert_eq!(
        premiere_differences_md(&md_produit, &md_ref),
        None,
        "le .md produit devrait être identique au fixture (garde None)"
    );

    // (b) On altere UN seul octet d'une ligne de donnee (pas la 1re ligne,
    //     qui porte des marqueurs dynamiques). Le fixture contient des 'R'
    //     (verifie dans le journal : 11 occurrences, ex. `sshd-auth -D -R`).
    let pos = md_produit
        .iter()
        .position(|&b| b == b'R')
        .expect("le fixture .md doit contenir au moins un 'R' (verifie dans le journal)");
    let mut md_altere = md_produit.clone();
    md_altere[pos] = md_altere[pos].wrapping_add(1);

    // La garde DOIT signaler la divergence, avec le bon numero de ligne.
    let diff = premiere_differences_md(&md_altere, &md_ref)
        .expect("la garde doit signaler la divergence du .md altere");
    let ligne_attendue = md_produit[..pos].iter().filter(|&&b| b == b'\n').count() + 1;
    assert_eq!(
        diff.0, ligne_attendue,
        "la garde doit signaler la ligne {} (octet altere en position {})",
        ligne_attendue, pos
    );

    // (c) Garde de sensibilite sur le JSON : sha256_normalise recalcule sur un
    //     document Rust dont on a altere UN caractere d'une valeur de chaine
    //     (`bilan.ipports[0].ip`) doit etre DIFFERENT de celui du fixture.
    let digest_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("report_json_digest.json");
    let digest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&digest_path).unwrap()).unwrap();
    let json_produit: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(out.json.as_ref().unwrap()).unwrap()).unwrap();

    let sha_fixtures = digest["sha256_normalise"].as_str().unwrap().to_string();
    let (sha_produit, octets_normalise_produit) = digest_normalise(&json_produit);
    assert_eq!(
        sha_produit, sha_fixtures,
        "sha256_normalise du JSON produit != fixture"
    );
    assert_eq!(
        octets_normalise_produit,
        digest["octets_normalise"].as_u64().unwrap() as usize,
        "taille du document normalise != fixture"
    );

    let mut json_altere = json_produit.clone();
    json_altere["bilan"]["ipports"][0]["ip"] =
        serde_json::Value::String("90.113.119.213".to_string());
    let (sha_altere, octets_altere) = digest_normalise(&json_altere);
    assert_ne!(
        sha_altere, sha_fixtures,
        "sha256_normalise doit changer quand on altere un caractere du JSON (chaine de hachage insensible ?)"
    );
    // Un caractere change dans une valeur : la taille normalisee, elle, ne bouge
    // pas. Le sha seul capte donc les substitutions de valeur, la taille capte
    // les ajouts/suppressions de contenu. Les deux gardes sont complementaires.
    assert_eq!(
        octets_altere, octets_normalise_produit,
        "la taille normalisee ne doit pas varier sur une substitution de caractere"
    );

    // Nettoyage final du repertoire temporaire (pattern cli_test.rs).
    let _ = fs::remove_dir_all(&tmp_path);
}

/// Test : le SHA-256 pur Rust est correct (vecteurs de test RFC 6234).
#[test]
fn sha256_pur_rust_correct() {
    // Vecteur de test RFC 6234 : "abc"
    let hash = sha256::sha256_hex(b"abc");
    assert_eq!(
        hash,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        "SHA-256 de 'abc' incorrect"
    );

    // Vecteur de test : chaîne vide
    let hash_empty = sha256::sha256_hex(b"");
    assert_eq!(
        hash_empty,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "SHA-256 de la chaîne vide incorrect"
    );
}
