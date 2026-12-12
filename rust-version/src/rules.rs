//! `rules.rs` — POT COMMUN de règles génériques (port 1:1 de `kunai_rules.py`).
//!
//! Chaque règle générique `r_<fam>_<nom>` renvoie une Expr polars SANS contexte
//! machine (contrairement au contexte local qui vit dans `cfg.rs`) ; le moteur
//! (`engine.rs`) compose générique + local.
//! Les libellés `r_ev_<fam>_<nom>` donnent l'évidence associée.
//!
//! Convention polars : les booléens nullable se composent avec & / | / ~ entre
//! parenthèses comme le `or`/`and` nushell (null se propage : cohérent avec
//! `polars or/and`).

use polars::prelude::*;

// =====================================================================
// execve — suspicious execution
// =====================================================================

/// T1059.004 — reverse shell natif : ouverture /dev/tcp ou /dev/udp par un
/// interpréteur de shell, sans exiger -i.
pub fn r_execve_reverse_shell() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:\b(bash|sh|zsh|ksh|dash)\b[^|]*?\b(?:/dev/tcp/|/dev/udp/))"),
        true,
    )
}

pub fn r_ev_execve_reverse_shell() -> &'static str {
    "reverse_shell"
}

/// T1059.004 — shell interactif (-i) avec outil réseau (nc/ncat/socat)
/// ou redirection.
pub fn r_execve_shell_tool() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:/bin/(?:bash|sh|zsh|ksh) -[ic].*(?:nc |ncat|/dev/tcp/|/dev/udp/|socat)|(?:bash|sh|zsh) -[ic].*(?:/dev/tcp/|/dev/udp/))"),
        true,
    )
}

pub fn r_ev_execve_shell_tool() -> &'static str {
    "reverse_shell"
}

/// T1105 / T1059.004 — télécharge puis exécute sur une seule ligne
/// (curl|wget ... | sh).
pub fn r_execve_download_exec() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:curl|wget) .*(?:\|| \-o| \-O).*(?:sh|bash|python3?|perl)"),
        true,
    )
}

pub fn r_ev_execve_download_exec() -> &'static str {
    "download_and_execute"
}

/// T1027 / T1140 — exécution obfusquée / décodage inline (base64, perl -e,
/// py -c).
pub fn r_execve_obfuscated() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:base64 -d|base64 -D|xxd -r|openssl enc|perl -e|python3? -c|php -r)"),
        true,
    )
}

pub fn r_ev_execve_obfuscated() -> &'static str {
    "obfuscated_exec"
}

/// T1588.002 — outil offensif connu (scanners, crackers, droppers, implant).
pub fn r_execve_offensive_tool() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:nmap|masscan|hydra|medusa|john|hashcat|mimikatz|msfconsole|meterpreter|procdump|sqlmap|nikto|dirb|gobuster)"),
        true,
    )
}

pub fn r_ev_execve_offensive_tool() -> &'static str {
    "offensive_tool"
}

/// T1204 / T1059 — exécution depuis un répertoire temporaire
/// (/tmp, /dev/shm...). Pattern atomique ; la levée réelle exige la
/// non-appartenance à la chaîne build (contexte local, cf. detect_execve).
pub fn r_execve_from_tmp() -> Expr {
    col("command_line").str().contains(
        lit(r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/)[^ ]*(?:\.sh|\.py|\.pl|\.elf|\.bin|\.out| )"),
        true,
    )
}

pub fn r_ev_execve_from_tmp() -> &'static str {
    "exec_from_tmp"
}

// =====================================================================
// file_create — drop / persistence
// =====================================================================

/// T1505.003 — webshell : création d'un script serveur (php/asp/jsp/cgi/
/// py/rb/pl) dans une racine document web.
pub fn r_filecreate_webshell() -> Expr {
    let docroot = col("main_path").str().contains(
        lit(r"^/var/www(/|$)|^/srv/www(/|$)|^/usr/share/nginx/html(/|$)|^/usr/share/apache2(/|$)|^/opt/[^/]*/(htdocs|www|public_html|webroot)(/|$)"),
        true,
    );
    let ext = col("main_path").str().contains(
        lit(r"\.(php|php5|php7|phtml|asp|aspx|jsp|cgi|py|rb|pl)$"),
        true,
    );
    docroot.and(ext)
}

pub fn r_ev_filecreate_webshell() -> &'static str {
    "webshell_drop"
}

/// T1564.001 — fichier caché ('.' préfixe) déposé dans /tmp|/dev/shm|/var/tmp.
/// Côté moteur il est corrélé à l'exécution réelle (drop-and-run).
pub fn r_filecreate_hidden_tmp() -> Expr {
    col("main_path").str().contains(
        lit(r"^/tmp/\.[^/]+|^/dev/shm/\.[^/]+|^/var/tmp/\.[^/]+"),
        true,
    )
}

pub fn r_ev_filecreate_hidden_tmp() -> &'static str {
    "hidden_tmp"
}

// =====================================================================
// connect — suspicious outgoing network
// =====================================================================

/// T1095 / T1496 — ports C2 / backdoor / Tor / mining pools. Le test dst_public
/// est appliqué par le moteur.
pub const UNUSUAL_PORTS: [u16; 25] = [
    4444, 4445, 6667, 31337, 9001, 8888, 8443, 1337, 2222, 161, 137, 445, 9999, 49152, 9050, 9051,
    9150, 5555, 7777, 14444, 14433, 45700, 3256, 20535, 3333,
];

pub fn r_connect_unusual_port() -> Expr {
    // polars n'a pas de dtype u16 : les ports sont portes en Int32.
    let ports = Series::new(
        PlSmallStr::from_static("dst_port"),
        UNUSUAL_PORTS
            .iter()
            .map(|&p| p as i32)
            .collect::<Vec<i32>>(),
    );
    // implode(true) : evite le Deprecation polars 0.55 sur is_in a collection
    // de meme datatype (semantique identique a pl.col("dst_port").is_in([...])).
    col("dst_port").is_in(lit(ports).implode(true), false)
}

pub fn r_ev_connect_unusual_port() -> &'static str {
    "unusual_port"
}

/// T1041 — egress destination publique (dst_public==true). Le fix kunai
/// (plages privées ::ffff: mappées) est composé par le moteur.
pub fn r_connect_public_egress() -> Expr {
    col("dst_public").eq(lit(true))
}

pub fn r_ev_connect_public_egress() -> &'static str {
    "public_egress"
}

// =====================================================================
// send_data — exfiltration
// =====================================================================

/// T1041 — volume d'envoi anormal (> 1 Mo) vers destination publique.
pub fn r_senddata_large() -> Expr {
    col("data_size").gt(lit(1_000_000_i64))
}

pub fn r_ev_senddata_large() -> &'static str {
    "large_data"
}

/// T1030 / T1001 — entropie d'envoi élevée (contenu chiffré/randomisé).
pub fn r_senddata_high_entropy() -> Expr {
    col("data_entropy").gt(lit(7.5_f64))
}

pub fn r_ev_senddata_high_entropy() -> &'static str {
    "high_entropy"
}

// =====================================================================
// dns_query — recon / tunneling
// =====================================================================

/// T1568.002 — TLD dynamiques / suspects (.tk, .ml, .ga, ..., .onion, .i2p).
pub fn r_dns_suspicious_tld() -> Expr {
    col("query").str().contains(
        lit(r"(?:\.tk$|\.ml$|\.ga$|\.cf$|\.gq$|\.top$|\.xyz$|\.pw$|\.onion$|\.i2p$)"),
        true,
    )
}

pub fn r_ev_dns_suspicious_tld() -> &'static str {
    "suspicious_tld"
}

/// T1071.004 — requête DNS anormalement longue (> 60) : candidat tunneling.
pub fn r_dns_long_query() -> Expr {
    col("query").str().len_chars().gt(lit(60_i64))
}

pub fn r_ev_dns_long_query() -> &'static str {
    "suspicious_length"
}

/// Reverse-DNS (PTR) : *.in-addr.arpa / *.ip6.arpa — jamais du tunneling ;
/// critère de FLUX (forme du FQDN), jamais une evidence dns_query.
pub fn r_dns_reverse() -> Expr {
    col("query")
        .str()
        .contains(lit(r"(?:\.in-addr\.arpa$|\.ip6\.arpa$)"), true)
}

pub fn r_ev_dns_reverse() -> &'static str {
    "dns_reverse"
}

// =====================================================================
// kill — disruption / evasion
// =====================================================================

/// T1489 — arrêt d'un service critique (agents, daemon sécurité, systemd).
pub fn r_kill_critical_target() -> Expr {
    col("target_task_name").str().contains(
        lit(r"(?:docker|containerd|sshd|systemd|wazuh|crowdsec|splunk|check_mk|auditd|cron|agent)"),
        true,
    )
}

pub fn r_ev_kill_critical_target() -> &'static str {
    "kill_critical"
}

/// T1489 — termination SIGKILL forcée hors cycle de vie normal.
pub fn r_kill_hard_signal() -> Expr {
    col("signal").eq(lit("SIGKILL"))
}

pub fn r_ev_kill_hard_signal() -> &'static str {
    "SIGKILL_hard"
}

// =====================================================================
// mmap_exec — injection / drop-and-run
// =====================================================================

/// T1055.001 — exécution (mmap exec) depuis zone temporaire / fd / memfd.
/// La levée réelle exclut la chaîne build (contexte local).
pub fn r_mmapexec_from_tmp() -> Expr {
    col("mapped_path").str().contains(
        lit(r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/|/proc/self/fd/|memfd:)"),
        true,
    )
}

pub fn r_ev_mmapexec_from_tmp() -> &'static str {
    "mmap_exec_suspicious"
}

// =====================================================================
// prctl — evasion
// =====================================================================

/// T1622 — modification PR_SET_DUMPABLE (évasion / anti-core-dump).
pub fn r_prctl_dumpable() -> Expr {
    col("option").eq(lit("PR_SET_DUMPABLE"))
}

pub fn r_ev_prctl_dumpable() -> &'static str {
    "dumpable_change"
}
