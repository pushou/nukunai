//! Port de `kunai_py/local_cfg.py` : base générique stricte + profils par thème.
//!
//! FICHIER DE DONNEES parametrable (allowlists) :
//!   1. une base generique `default` (commune a toutes les machines, stricte) ;
//!   2. des profils PAR FONCTION (themes d'allowlist) combinables :
//!      dns / network / docker / elk / kube. Le profil `all` (DEFAUT) les prend TOUS.
//!
//! Selection des fonctions (priorite decroissante) :
//!   1. `local_cfg(key, profile="a,b")`      (liste CSV explicite)
//!   2. `env::var("KUNAI_PROFILE")`          (pose par le moteur depuis --profile)
//!   3. sinon -> `all`                       (toutes les fonctions, ordre canonique)
//!
//! Fusion base+fonctions : chaque fonction n'etend QUE les cles de son theme ;
//! liste SANS marqueur -> REMPLACE la base ; liste portant `__append__` en tete
//! -> CONCATENE (deduplique) dans l'ordre des fonctions actives.

use std::collections::HashSet;

/// Ordre canonique des fonctions pour le profil `all` (et l'affichage).
pub const FN_ORDER: [&str; 5] = ["dns", "network", "docker", "elk", "kube"];

/// Marqueur de fusion : concatene la base au lieu de la remplacer.
pub const APPEND: &str = "__append__";

/// Config resolue : cles connues -> valeurs (chaines ou ports).
#[derive(Debug, Clone)]
pub struct Cfg {
    pub legit_agents: Vec<String>,
    pub benign_utilities: Vec<String>,
    pub dns_ips: Vec<String>,
    pub allowlist_public_networks: Vec<String>,
    pub allowlist_egress_ports: Vec<u16>,
    pub allowlist_egress_procs: Vec<String>,
    pub allowlist_egress_paths: Vec<String>,
    pub allowlist_dns_queries: Vec<String>,
    pub allowlist_build_procs: Vec<String>,
    pub allowlist_build_paths: Vec<String>,
    pub benign_signals: Vec<String>,
    pub allowlist_initramfs_paths: Vec<String>,
}

/// Base generique — commune a toutes les machines analysees. STRICTE :
/// uniquement ce qui est vrai sur toutes les plateformes (depots/CDN/miroirs
/// publics, agents et utilitaires universels). Le contexte local (reseaux
/// docker, IP lab, services ELK, resolver DNS embarque...) vit dans un profil.
/// (Mirror 1:1 de default_defs de kunai_local_cfg.nu)
pub fn default_defs() -> Cfg {
    Cfg {
        // vrais agents / services de plateforme a retirer du bruit.
        legit_agents: vec![
            "dpkg",
            "dpkg-deb",
            "dpkg-db-backup",
            "dpkg-trigger",
            "apt",
            "apt-get",
            "apt-cache",
            "apt-key",
            "gitlab-runner",
            "gitlab-workhorse",
            "gitlab-shell",
            "git",
            "dockerd",
            "containerd",
            "containerd-shim",
            "containerd-shim-runc-v2",
            "runc",
            "runc:[0:PARENT]",
            "runc:[1:CHILD]",
            "runc:[2:INIT]",
            "docker-init",
            "6",
            "systemd",
            "systemctl",
            "journalctl",
            "wazuh-agent",
            "wazuh-check-mk",
            "wazuh-agentd",
            "wazuh-modulesd",
            "wazuh-syscheckd",
            "wazuh-logcollec",
            "wazuh-analysisd",
            "wazuh-execd",
            "wazuh-db",
            "wazuh-authd",
            "crowdsec",
            "cscli",
            "splunk",
            "splunkforwarder",
            "check_mk_agent",
            "cmk-agent-ctl",
            "sqv",
            "nginx",
            "nginx-worker",
            "sshd",
            "sshd-auth",
            "cron",
            "crond",
            "dbus-daemon",
            "polkitd",
            "NetworkManager",
            "unattended-upgrade",
            "chronyd",
            "chrony",
            "systemd-timesyn",
            "systemd-timesyncd",
            "auditd",
            "auditctl",
            "auditd-manager",
            "augenrules",
            "aureport",
            "ausearch",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // utilitaires banaux / commandes systeme standard. Benins UNIQUEMENT
        // s'ils viennent d'une chaine legitime (voir not_legit).
        benign_utilities: vec![
            "docker",
            "grep",
            "sed",
            "cat",
            "tar",
            "gzip",
            "bzip2",
            "xz",
            "gpg",
            "gpgv",
            "gpgconf",
            "sh",
            "bash",
            "curl",
            "wget",
            "chmod",
            "chown",
            "install",
            "cp",
            "mv",
            "rm",
            "cmp",
            "mktemp",
            "rmdir",
            "touch",
            "mkdir",
            "ln",
            "readlink",
            "basename",
            "dirname",
            "date",
            "sleep",
            "printf",
            "echo",
            "nproc",
            "lsblk",
            "df",
            "free",
            "pgrep",
            "ps",
            "ss",
            "ip",
            "hostname",
            "uname",
            "stat",
            "awk",
            "python3",
            "python",
            "perl",
            "timedatectl",
            "tr",
            "cut",
            "postconf",
            "find",
            "wc",
            "du",
            "ls",
            "locale",
            "paste",
            "head",
            "sort",
            "timeout",
            "dmsetup",
            "nohup",
            "ipmitool",
            "netstat",
            "last",
            "iptables",
            "ip6tables",
            "nft",
            "findmnt",
            "sysctl",
            "unix_chkpwd",
            "crontab",
            "login",
            "systemd-timesyn",
            "sshd-session",
            "sftp-server",
            "su",
            "gpg-agent",
            "loginctl",
            "udevadm",
            "vim",
            "view",
            "sed",
            "nano",
            "fuser",
            "sudo",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // DNS legitimement legittimes (contexte machine => profils).
        dns_ips: vec!["10.6.255.106".into()],
        // EGRESS network ALLOWLIST : destinations publiques CONNUES/BENIGNES
        // (prefixes d'IP, CDN/miroirs/depots).
        allowlist_public_networks: vec![
            "151.101.",
            "151.101", // crates.io / static.rust-lang.org (Fastly)
            "140.82.",
            "185.199.", // GitHub
            "172.65.",
            "104.18.",
            "172.64.", // GitLab (Cloudflare)
            "104.16.",
            "104.17.",
            "104.19.",                // Cloudflare public
            "2a04:4e42",              // Cloudflare IPv6 (crates.io egress)
            "registry.iutbeziers.fr", // Docker Hub / docker.io registry mirror
            "52.85.",
            "52.84.",
            "52.222.", // aws CloudFront (apt Debian)
            "3.174.",
            "18.161.",
            "18.160.", // aws global accelerator (apt Debian)
            "13.248.",
            "13.224.",
            "13.35.", // aws CloudFront (apt Debian)
            "99.86.",
            "3.162.", // aws CloudFront (apt Debian mirrors)
            "143.204.",
            "99.84.",
            "99.83.", // aws CloudFront (apt Debian)
            "76.223.",
            "15.197.",
            "3.33.", // aws Global Accelerator/CloudFront (apt Debian)
            "172.67.",
            "104.21.", // Cloudflare (apt Debian deb.debian.org)
            "10.6.",   // NTP/paquets/miroirs locaux
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // Ports de service vers lesquels un "public_egress"/"send_data" n'est PAS
        // suspect quand la destination est deja allowlistee.
        allowlist_egress_ports: vec![443, 80, 53, 123],
        // Processes (task_name) dont l'activite reseau sortante est legitime.
        // NB : ne filtre que par task_name exact.
        allowlist_egress_procs: vec![
            "rustup",
            "rustup-init",
            "cargo",
            "git",
            "git-remote-http",
            "git-remote-https",
            "docker",
            "docker-buildx",
            "dockerd",
            "containerd",
            "apt",
            "apt-get",
            "dpkg",
            "wget",
            "curl",
            "ssl_client",
            "wazuh-agentd",
            "https",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // Chemins command_line dont l'activite reseau sortante est legitime.
        allowlist_egress_paths: vec![],
        // Requetes DNS benignes (query, substring) a ne pas signaler.
        allowlist_dns_queries: vec!["pool.ntp.org".into()],
        // Chaine de build Rust.
        allowlist_build_procs: vec![
            "rustup",
            "rustup-init",
            "cargo",
            "rustc",
            "rustdoc",
            "cc",
            "cc1",
            "cc1plus",
            "cc1obj",
            "cc1objplus",
            "as",
            "as1",
            "ar",
            "ranlib",
            "llvm-ar",
            "llvm-ranlib",
            "nm",
            "collect2",
            "ld.lld",
            "rust-lld",
            "cargo-git-checkout",
            "clippy-driver",
            "cargo-clippy",
            "cargo-build",
            "CloseHandle",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // Chemins de compilation/cache legitimes de la chaine de build.
        allowlist_build_paths: vec![
            "/tmp/cargo-",
            "/tmp/rustc",
            "/tmp/tmp.",
            "/tmp/cargo-install",
            "/tmp/cc",
            "/tmp/as",
            "/home/nushell/.cargo/",
            "/home/nushell/.rustup/",
            "/root/.cargo/",
            "/root/.rustup/",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // Signaux de gestion de process/runtime BENINS (jamais un kill suspect).
        benign_signals: vec![
            "SIGURG", "SIGCHLD", "SIGCONT", "SIGWINCH", "SIGIO", "SIGPIPE",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // Chaine de build INITRAMFS (mkinitramfs/dracut/update-initramfs).
        allowlist_initramfs_paths: vec!["/var/tmp/mkinitramfs", "/usr/lib/dracut"]
            .into_iter()
            .map(String::from)
            .collect(),
    }
}

/// Extension d'un theme pour une fonction donnee.
/// `Some(liste)` : la liste du profil (eventuellement prefixee par `__append__`).
/// `None` : cle absente du profil (la base reste tel quel).
#[derive(Debug, Clone)]
pub struct ProfileEntry {
    pub key: &'static str,
    pub values: Vec<String>,
}

/// Profils PAR FONCTION (themes d'allowlist), combinables et INDEPENDANTS.
/// (Mirror 1:1 de function_profiles de kunai_local_cfg.nu)
pub fn function_profiles(fn_name: &str) -> Vec<ProfileEntry> {
    match fn_name {
        // ── dns : resolvers et requetes DNS legitimes ────────────────────
        "dns" => vec![
            ProfileEntry {
                key: "dns_ips",
                values: vec![APPEND.into(), "127.0.0.11".into(), "127.0.0.1".into()],
            },
            ProfileEntry {
                key: "allowlist_dns_queries",
                values: vec![
                    APPEND.into(),
                    "epr.elastic.co".into(),
                    "infra-cdn.elastic.co".into(),
                    "elasticsearch".into(),
                ],
            },
        ],
        // ── network : egress reseau legitime universel ───────────────────
        "network" => vec![
            ProfileEntry {
                key: "allowlist_egress_ports",
                values: vec!["443".into(), "80".into(), "53".into(), "123".into()],
            },
            ProfileEntry {
                key: "allowlist_egress_procs",
                values: vec!["https".into()],
            },
        ],
        // ── docker : reseaux docker/host internes vus en ::ffff: ─────────
        "docker" => vec![
            ProfileEntry {
                key: "allowlist_public_networks",
                values: [
                    APPEND,
                    "::ffff:172.16.",
                    "::ffff:172.17.",
                    "::ffff:172.18.",
                    "::ffff:172.19.",
                    "::ffff:172.20.",
                    "::ffff:172.21.",
                    "::ffff:172.22.",
                    "::ffff:172.23.",
                    "::ffff:172.24.",
                    "::ffff:172.25.",
                    "::ffff:172.26.",
                    "::ffff:172.27.",
                    "::ffff:172.28.",
                    "::ffff:172.29.",
                    "::ffff:172.30.",
                    "::ffff:172.31.",
                    "::ffff:10.6.",
                    "::ffff:127.0.0.",
                    "::ffff:51.89.", // OVH tpot host
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            },
            ProfileEntry {
                key: "dns_ips",
                values: vec![APPEND.into(), "127.0.0.11".into()],
            },
        ],
        // ── elk : pile Elasticsearch/Logstash/Kibana ─────────────────────
        "elk" => vec![
            ProfileEntry {
                key: "allowlist_egress_paths",
                values: vec![
                    "/usr/share/elasticsearch/".into(),
                    "/usr/share/logstash/".into(),
                    "/usr/share/kibana/".into(),
                ],
            },
            ProfileEntry {
                key: "allowlist_public_networks",
                values: vec![APPEND.into(), "34.120.".into()],
            },
            ProfileEntry {
                key: "allowlist_dns_queries",
                values: vec![
                    APPEND.into(),
                    "epr.elastic.co".into(),
                    "infra-cdn.elastic.co".into(),
                    "elasticsearch".into(),
                ],
            },
        ],
        // ── kube : (reservé) Kubernetes networks/services ────────────────
        "kube" => vec![],
        _ => vec![],
    }
}

// =====================================================================
// Fusion et selection — NE PAS MODIFIER
// =====================================================================

/// concat base + extra si extra commence par `__append__`, sinon remplace.
/// Deduplique en preservant l'ordre.
fn merge_lists(base: &[String], extra: &[String]) -> Vec<String> {
    if extra.first().map(|s| s.as_str()) == Some(APPEND) {
        let mut out: Vec<String> = base.to_vec();
        out.extend_from_slice(&extra[1..]);
        // deduplique en preservant l'ordre
        let mut seen = HashSet::new();
        let mut deduped: Vec<String> = Vec::with_capacity(out.len());
        for v in out {
            if seen.insert(v.clone()) {
                deduped.push(v);
            }
        }
        deduped
    } else {
        extra.to_vec()
    }
}

/// Liste des FONCTIONS actives. Priorite : profile explicite >
/// `KUNAI_PROFILE` > `all`. 'all' (ou vide/inconnu) = toutes dans l'ordre
/// canonique ; "a,b" = base + a + b (ordre canonique filtre).
pub fn current_profile(profile: Option<&str>) -> Vec<String> {
    let env_prof = std::env::var("KUNAI_PROFILE").unwrap_or_default();
    let explicit = profile.map(str::trim).unwrap_or("");
    let sel: String = if !explicit.is_empty() {
        explicit.to_string()
    } else if !env_prof.trim().is_empty() {
        env_prof
    } else {
        "all".to_string()
    };
    if sel.trim() == "all" {
        return FN_ORDER.iter().map(|s| s.to_string()).collect();
    }
    // filtre la selection CSV sur l'ordre canonique, en ITERANT SUR LA SELECTION
    // SAISIE (ordre de saisie, deduplique) : miroir de local_cfg.py:201-206.
    let order = FN_ORDER;
    let sel_items: Vec<&str> = sel.split(',').map(|s| s.trim()).collect();
    let mut result: Vec<String> = Vec::new();
    for s in sel_items {
        if !s.is_empty() && order.contains(&s) && !result.iter().any(|r| r == s) {
            result.push(s.to_string());
        }
    }
    result
}

/// Charge la config resolue pour les FONCTIONS actives (base + fonctions).
pub fn load_cfg(profile: Option<&str>) -> Cfg {
    let mut cfg = default_defs();
    let fns = current_profile(profile);
    for fn_name in &fns {
        for entry in function_profiles(fn_name) {
            match entry.key {
                "dns_ips" => cfg.dns_ips = merge_lists(&cfg.dns_ips, &entry.values),
                "allowlist_public_networks" => {
                    cfg.allowlist_public_networks =
                        merge_lists(&cfg.allowlist_public_networks, &entry.values)
                }
                "allowlist_egress_procs" => {
                    cfg.allowlist_egress_procs =
                        merge_lists(&cfg.allowlist_egress_procs, &entry.values)
                }
                "allowlist_egress_paths" => {
                    cfg.allowlist_egress_paths =
                        merge_lists(&cfg.allowlist_egress_paths, &entry.values)
                }
                "allowlist_dns_queries" => {
                    cfg.allowlist_dns_queries =
                        merge_lists(&cfg.allowlist_dns_queries, &entry.values)
                }
                "allowlist_egress_ports" => {
                    // les valeurs du profil network sont des ports (remplacent la base)
                    let ports: Vec<u16> =
                        entry.values.iter().filter_map(|v| v.parse().ok()).collect();
                    if !ports.is_empty() {
                        cfg.allowlist_egress_ports = ports;
                    }
                }
                _ => {}
            }
        }
    }
    cfg
}

#[cfg(test)]
mod tests {
    use super::*;

    // Verrou de serialisation : les tests ci-dessous posent/retirent $KUNAI_PROFILE
    // (variable d'ENV processus, partagee par tous les tests qui tournent en
    // parallele dans le meme binaire). Sans verrou, un test qui lit le profil
    // pendant qu'un autre l'ecrit devient non deterministe. Miroir du NOISE_LOCK
    // de rules_test : la reproductibilite fait partie de la validation.
    static PROFILE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn profile_all_toutes_fonctions() {
        let _g = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("KUNAI_PROFILE");
        assert_eq!(
            current_profile(None),
            vec!["dns", "network", "docker", "elk", "kube"]
        );
    }

    #[test]
    fn profile_explicit_csv_ordre_saisi() {
        let _g = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("KUNAI_PROFILE");
        // Miroir de local_cfg.py:201-206 : on ITERE la selection saisie (ordre de
        // saisie), on filtre sur l'appartenance a FN_ORDER, on deduplique, on ne
        // REORDONNE JAMAIS en canonique. (L'ancien nom "filtre_canonique" figeait
        // l'ancienne semantique fautive.)
        assert_eq!(current_profile(Some("kube,dns")), vec!["kube", "dns"]);
        assert_eq!(current_profile(Some("dns,kube")), vec!["dns", "kube"]);
        // jeton inconnu filtre, doublon deduplique, ordre de saisie preserve :
        assert_eq!(
            current_profile(Some("kube,bogus,dns,kube")),
            vec!["kube", "dns"]
        );
    }

    #[test]
    fn append_dedup_docker_dns() {
        let _g = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("KUNAI_PROFILE");
        let cfg = load_cfg(Some("dns,docker"));
        // base: 10.6.255.106 ; dns: 127.0.0.11, 127.0.0.1 ; docker: 127.0.0.11 (dedup)
        assert_eq!(cfg.dns_ips, vec!["10.6.255.106", "127.0.0.11", "127.0.0.1"]);
    }

    #[test]
    fn elk_remplace_egress_paths() {
        let _g = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("KUNAI_PROFILE");
        let cfg = load_cfg(Some("elk"));
        assert_eq!(
            cfg.allowlist_egress_paths,
            vec![
                "/usr/share/elasticsearch/",
                "/usr/share/logstash/",
                "/usr/share/kibana/"
            ]
        );
    }
}
