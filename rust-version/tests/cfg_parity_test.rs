//! Test de PARITE cfg : `cfg::load_cfg(profil)` (Rust) contre la VERITE TERRAIN
//! versionnee `tests/cfg_profiles_refs.json`, generee par
//! `kunai_py/local_cfg.py::load_cfg` (generateur note dans le fixture).
//!
//! Contrat : pour chacun des 11 profils du fixture, les 12 cles doivent etre
//! identiques ELEMENT PAR ELEMENT - ordre, multiplicite (doublons compris),
//! chaines exactement egales. Aucun test de longueur seule : le test echoue si
//! un seul element diverge ou change de position (message d'echec avec
//! profil/cle/index/attendu/obtenu).
//!
//! `allowlist_egress_ports` : le fixture Python stocke les ports en CHAINES
//! ('443', ...) ; cote Rust la cle est `Vec<u16>`. La comparaison parse les
//! chaines du fixture en u16 puis compare element par element.
use nukunai_rust::cfg;
use serde_json::Value;
use std::sync::Mutex;

/// Les 11 profils du fixture, dans l'ordre du fixture.
const PROFILES: [&str; 11] = [
    "", // defaut / all
    "dns",
    "network",
    "docker",
    "elk",
    "kube",
    "dns,docker",
    "elk,network",
    "network,dns,docker,elk,kube",
    "docker,docker", // doublon -> deduplique
    "xyz",           // profil inconnu -> base seule
];

/// Les 12 cles comparees (ordre du fixture).
const KEYS: [&str; 12] = [
    "legit_agents",
    "benign_utilities",
    "dns_ips",
    "allowlist_public_networks",
    "allowlist_egress_ports",
    "allowlist_egress_procs",
    "allowlist_egress_paths",
    "allowlist_dns_queries",
    "allowlist_build_procs",
    "allowlist_build_paths",
    "benign_signals",
    "allowlist_initramfs_paths",
];

/// `current_profile` lit `$KUNAI_PROFILE` (variable d'env PROCESSUELLE, partagee
/// entre threads de test). Miroir du PROFILE_LOCK de src/cfg.rs : on le retire
/// sous verrou pour que chaque profil du fixture soit resolu explicitement.
static PROFILE_LOCK: Mutex<()> = Mutex::new(());

fn fixture() -> Value {
    serde_json::from_str(include_str!("cfg_profiles_refs.json"))
        .expect("cfg_profiles_refs.json valide")
}

fn load_for(profile: &str) -> cfg::Cfg {
    if profile.is_empty() {
        cfg::load_cfg(None)
    } else {
        cfg::load_cfg(Some(profile))
    }
}

fn fixture_strings(v: &Value, profile: &str, key: &str) -> Vec<String> {
    v[key]
        .as_array()
        .unwrap_or_else(|| panic!("fixture : profil {profile:?} cle {key} absente ou non-tableau"))
        .iter()
        .map(|e| {
            e.as_str()
                .unwrap_or_else(|| panic!("fixture : profil {profile:?} cle {key} : element non-chaine"))
                .to_string()
        })
        .collect()
}

/// Comparaison ELEMENT PAR ELEMENT : ordre, multiplicite, chaines exactement
/// egales. Echoue des le premier element divergent avec profil/cle/index.
fn assert_str_vec(profile: &str, key: &str, expected: &[String], actual: &[String]) {
    assert_eq!(
        expected.len(),
        actual.len(),
        "profil {profile:?} cle {key} : longueur diverge - attendu {expected:?} ({})",
        expected.len()
    );
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        assert_eq!(
            e, a,
            "profil {profile:?} cle {key} : element #{i} diverge - attendu {e:?}, obtenu {a:?}"
        );
    }
}

fn assert_u16_vec(profile: &str, key: &str, expected: &[u16], actual: &[u16]) {
    assert_eq!(
        expected.len(),
        actual.len(),
        "profil {profile:?} cle {key} : longueur diverge - attendu {expected:?}, obtenu {actual:?}"
    );
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        assert_eq!(e, a, "profil {profile:?} cle {key} : element #{i} diverge");
    }
}

fn fixture_ports(v: &Value, profile: &str, key: &str) -> Vec<u16> {
    fixture_strings(v, profile, key)
        .iter()
        .map(|s| s.parse::<u16>().unwrap_or_else(|_| panic!("fixture : port non-numerique {s:?}")))
        .collect()
}

fn compare_all_keys(profile: &str, got: &cfg::Cfg) {
    let fx = fixture();
    let prof = &fx["profils"][profile];
    // Les 12 cles du fixture sont toutes presentes et comparees.
    for key in KEYS {
        assert!(
            prof[key].is_array(),
            "fixture : profil {profile:?} cle {key} absente"
        );
    }
    assert_str_vec(profile, "legit_agents", &fixture_strings(prof, profile, "legit_agents"), &got.legit_agents);
    assert_str_vec(profile, "benign_utilities", &fixture_strings(prof, profile, "benign_utilities"), &got.benign_utilities);
    assert_str_vec(profile, "dns_ips", &fixture_strings(prof, profile, "dns_ips"), &got.dns_ips);
    assert_str_vec(
        profile,
        "allowlist_public_networks",
        &fixture_strings(prof, profile, "allowlist_public_networks"),
        &got.allowlist_public_networks,
    );
    assert_u16_vec(
        profile,
        "allowlist_egress_ports",
        &fixture_ports(prof, profile, "allowlist_egress_ports"),
        &got.allowlist_egress_ports,
    );
    assert_str_vec(profile, "allowlist_egress_procs", &fixture_strings(prof, profile, "allowlist_egress_procs"), &got.allowlist_egress_procs);
    assert_str_vec(profile, "allowlist_egress_paths", &fixture_strings(prof, profile, "allowlist_egress_paths"), &got.allowlist_egress_paths);
    assert_str_vec(profile, "allowlist_dns_queries", &fixture_strings(prof, profile, "allowlist_dns_queries"), &got.allowlist_dns_queries);
    assert_str_vec(profile, "allowlist_build_procs", &fixture_strings(prof, profile, "allowlist_build_procs"), &got.allowlist_build_procs);
    assert_str_vec(profile, "allowlist_build_paths", &fixture_strings(prof, profile, "allowlist_build_paths"), &got.allowlist_build_paths);
    assert_str_vec(profile, "benign_signals", &fixture_strings(prof, profile, "benign_signals"), &got.benign_signals);
    assert_str_vec(profile, "allowlist_initramfs_paths", &fixture_strings(prof, profile, "allowlist_initramfs_paths"), &got.allowlist_initramfs_paths);
}

// =====================================================================
// 1. Parite complete : 11 profils x 12 cles, element par element
// =====================================================================
#[test]
fn cfg_profiles_parity_element_par_element() {
    let _guard = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("KUNAI_PROFILE");
    let fx = fixture();
    // Le fixture couvre EXACTEMENT les 11 profils attendus (ni plus, ni moins).
    let obj = fx["profils"]
        .as_object()
        .expect("fixture : 'profils' est un objet");
    assert_eq!(
        obj.len(),
        PROFILES.len(),
        "fixture : {} profils attendus, {} presents",
        PROFILES.len(),
        obj.len()
    );
    for p in PROFILES {
        assert!(
            obj.contains_key(p),
            "fixture : profil {p:?} absent du fixture"
        );
    }
    for profile in PROFILES {
        compare_all_keys(profile, &load_for(profile));
    }
}

// =====================================================================
// 2. Pieces sensibles a la bonne place (profil '' = base + toutes les
//    fonctions, ordre canonique dns/network/docker/elk/kube)
// =====================================================================
#[test]
fn cfg_sensitive_pieces_placement() {
    let _guard = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("KUNAI_PROFILE");
    let c = cfg::load_cfg(None);
    // ::ffff:172.16. (apport docker) a l'index 32 de allowlist_public_networks.
    assert_eq!(
        c.allowlist_public_networks.get(32),
        Some(&"::ffff:172.16.".to_string()),
        "::ffff:172.16. doit etre a l'index 32 (base 32 prefixes, puis docker)"
    );
    // 34.120. (apport elk) en DERNIER.
    assert_eq!(
        c.allowlist_public_networks.last(),
        Some(&"34.120.".to_string()),
        "34.120. doit etre le dernier prefixe (apport elk)"
    );
    // allowlist_egress_procs == ['https'] EXACT : le profil network REMPLACE la
    // base (pas de __append__) - pas de fusion avec les 18 procs de default.
    assert_eq!(
        c.allowlist_egress_procs,
        vec!["https".to_string()],
        "allowlist_egress_procs doit etre exactement ['https'] (remplacement, pas fusion)"
    );
    // dns_ips : base + dns + docker, deduplique dans l'ordre de saisie.
    assert_eq!(
        c.dns_ips,
        vec![
            "10.6.255.106".to_string(),
            "127.0.0.11".to_string(),
            "127.0.0.1".to_string()
        ],
        "dns_ips attendu ['10.6.255.106', '127.0.0.11', '127.0.0.1']"
    );
    // allowlist_dns_queries : 4 elements exactement (pool.ntp.org + 3 elk).
    assert_eq!(
        c.allowlist_dns_queries,
        vec![
            "pool.ntp.org".to_string(),
            "epr.elastic.co".to_string(),
            "infra-cdn.elastic.co".to_string(),
            "elasticsearch".to_string()
        ],
        "allowlist_dns_queries attendu a 4 elements, dans cet ordre"
    );
}

// =====================================================================
// 3. docker,docker : le doublon de saisie est deduplique -> profil docker seul
// =====================================================================
#[test]
fn cfg_docker_docker_deduplique() {
    let _guard = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("KUNAI_PROFILE");
    assert_eq!(cfg::current_profile(Some("docker,docker")), vec!["docker".to_string()]);
    // Et le resultat charge == profil docker simple (element par element via
    // la comparaison complete du fixture, deja couverte ci-dessus).
    let a = cfg::load_cfg(Some("docker,docker"));
    let b = cfg::load_cfg(Some("docker"));
    assert_str_vec("docker,docker", "allowlist_public_networks", &b.allowlist_public_networks, &a.allowlist_public_networks);
    assert_str_vec("docker,docker", "dns_ips", &b.dns_ips, &a.dns_ips);
    assert_str_vec("docker,docker", "allowlist_egress_procs", &b.allowlist_egress_procs, &a.allowlist_egress_procs);
}

// =====================================================================
// 4. xyz : profil inconnu -> AUCUNE fonction active -> base seule
// =====================================================================
#[test]
fn cfg_profil_inconnu_base_seule() {
    let _guard = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("KUNAI_PROFILE");
    assert!(cfg::current_profile(Some("xyz")).is_empty());
    let c = cfg::load_cfg(Some("xyz"));
    let base = cfg::default_defs();
    assert_str_vec("xyz", "dns_ips", &base.dns_ips, &c.dns_ips);
    assert_str_vec("xyz", "allowlist_public_networks", &base.allowlist_public_networks, &c.allowlist_public_networks);
    assert_str_vec("xyz", "allowlist_egress_procs", &base.allowlist_egress_procs, &c.allowlist_egress_procs);
    assert_str_vec("xyz", "allowlist_dns_queries", &base.allowlist_dns_queries, &c.allowlist_dns_queries);
    // Et parite complete avec la reference terrain du fixture pour 'xyz'.
    compare_all_keys("xyz", &c);
}