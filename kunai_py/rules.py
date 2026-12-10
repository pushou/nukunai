"""kunai_rules.py — POT COMMUN de regles generiques (port 1:1 de kunai_rules.nu).

Chaque regle generique r_<fam>_<nom> renvoie une Expr polars SANS contexte
machine (contrairement au contexte local qui vit dans kunai_local_cfg.py) ;
le moteur (kunai_engine.py) compose generique + local.
Les libelles r_ev_<fam>_<nom> donnent l'evidence associee.

Convention polars : les booléens nullable se composent avec & / | / ~ entre
parentheses comme le `or`/`and` nushell (null se propage : cohérent avec
`polars or/and`). Les helpers starts_with_any / contains_any renvoient
lit(False) sur une liste VIDE (une allowlist vide ne doit jamais tout matcher).
"""

from __future__ import annotations

import re

import polars as pl

# =====================================================================
# execve — suspicious execution
# =====================================================================


def r_execve_reverse_shell() -> pl.Expr:
    """T1059.004 — reverse shell natif : ouverture /dev/tcp ou /dev/udp par un
    interpreteur de shell, sans exiger -i."""
    return pl.col("command_line").str.contains(
        r"(?:\b(bash|sh|zsh|ksh|dash)\b[^|]*?\b(?:/dev/tcp/|/dev/udp/))"
    )


def r_ev_execve_reverse_shell() -> str:
    return "reverse_shell"


def r_execve_shell_tool() -> pl.Expr:
    """T1059.004 — shell interactif (-i) avec outil reseau (nc/ncat/socat)
    ou redirection."""
    return pl.col("command_line").str.contains(
        r"(?:/bin/(?:bash|sh|zsh|ksh) -[ic].*(?:nc |ncat|/dev/tcp/|/dev/udp/|socat)"
        r"|(?:bash|sh|zsh) -[ic].*(?:/dev/tcp/|/dev/udp/))"
    )


def r_ev_execve_shell_tool() -> str:
    return "reverse_shell"


def r_execve_download_exec() -> pl.Expr:
    """T1105 / T1059.004 — telecharge puis execute sur une seule ligne
    (curl|wget ... | sh)."""
    return pl.col("command_line").str.contains(
        r"(?:curl|wget) .*(?:\|| \-o| \-O).*(?:sh|bash|python3?|perl)"
    )


def r_ev_execve_download_exec() -> str:
    return "download_and_execute"


def r_execve_obfuscated() -> pl.Expr:
    """T1027 / T1140 — execution obfusquee / decodage inline (base64, perl -e,
    py -c)."""
    return pl.col("command_line").str.contains(
        r"(?:base64 -d|base64 -D|xxd -r|openssl enc|perl -e|python3? -c|php -r)"
    )


def r_ev_execve_obfuscated() -> str:
    return "obfuscated_exec"


def r_execve_offensive_tool() -> pl.Expr:
    """T1588.002 — outil offensif connu (scanners, crackers, droppers, implant)."""
    return pl.col("command_line").str.contains(
        r"(?:nmap|masscan|hydra|medusa|john|hashcat|mimikatz|msfconsole"
        r"|meterpreter|procdump|sqlmap|nikto|dirb|gobuster)"
    )


def r_ev_execve_offensive_tool() -> str:
    return "offensive_tool"


def r_execve_from_tmp() -> pl.Expr:
    """T1204 / T1059 — execution depuis un repertoire temporaire
    (/tmp, /dev/shm...). Pattern atomique ; la lever reelle exige la
    non-appartenance a la chaine build (contexte local, cf. detect_execve)."""
    return pl.col("command_line").str.contains(
        r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/)[^ ]*(?:\.sh|\.py|\.pl|\.elf|\.bin|\.out| )"
    )


def r_ev_execve_from_tmp() -> str:
    return "exec_from_tmp"


# =====================================================================
# file_create — drop / persistence
# =====================================================================


def r_filecreate_webshell() -> pl.Expr:
    """T1505.003 — webshell : creation d'un script serveur (php/asp/jsp/cgi/
    py/rb/pl) dans une racine document web."""
    docroot = pl.col("main_path").str.contains(
        r"^/var/www(/|$)|^/srv/www(/|$)|^/usr/share/nginx/html(/|$)"
        r"|^/usr/share/apache2(/|$)|^/opt/[^/]*/(htdocs|www|public_html|webroot)(/|$)"
    )
    ext = pl.col("main_path").str.contains(
        r"\.(php|php5|php7|phtml|asp|aspx|jsp|cgi|py|rb|pl)$"
    )
    return docroot & ext


def r_ev_filecreate_webshell() -> str:
    return "webshell_drop"


def r_filecreate_hidden_tmp() -> pl.Expr:
    """T1564.001 — fichier cache ('.' prefix) depose dans /tmp|/dev/shm|/var/tmp.
    Cote moteur il est correle a l'execution reelle (drop-and-run)."""
    return pl.col("main_path").str.contains(
        r"^/tmp/\.[^/]+|^/dev/shm/\.[^/]+|^/var/tmp/\.[^/]+"
    )


def r_ev_filecreate_hidden_tmp() -> str:
    return "hidden_tmp"


# =====================================================================
# connect — suspicious outgoing network
# =====================================================================

#: T1095 / T1496 — ports C2 / backdoor / Tor / mining pools. Le test dst_public
#: est applique par le moteur.
UNUSUAL_PORTS = [
    4444, 4445, 6667, 31337, 9001, 8888, 8443, 1337, 2222, 161, 137, 445,
    9999, 49152, 9050, 9051, 9150, 5555, 7777, 14444, 14433, 45700, 3256,
    20535, 3333,
]


def r_connect_unusual_port() -> pl.Expr:
    """T1095 / T1496 — connexion a un port C2/backdoor/Tor/mining pool."""
    return pl.col("dst_port").is_in(UNUSUAL_PORTS)


def r_ev_connect_unusual_port() -> str:
    return "unusual_port"


def r_connect_public_egress() -> pl.Expr:
    """T1041 — egress destination publique (dst_public==true). Le fix kunai
    (plages privees ::ffff: mappees) est compose par le moteur."""
    return pl.col("dst_public") == True  # noqa: E712


def r_ev_connect_public_egress() -> str:
    return "public_egress"


# =====================================================================
# send_data — exfiltration
# =====================================================================


def r_senddata_large() -> pl.Expr:
    """T1041 — volume d'envoi anormal (> 1 Mo) vers destination publique."""
    return pl.col("data_size") > 1_000_000


def r_ev_senddata_large() -> str:
    return "large_data"


def r_senddata_high_entropy() -> pl.Expr:
    """T1030 / T1001 — entropie d'envoi elevee (contenu chiffre/randomise)."""
    return pl.col("data_entropy") > 7.5


def r_ev_senddata_high_entropy() -> str:
    return "high_entropy"


# =====================================================================
# dns_query — recon / tunneling
# =====================================================================


def r_dns_suspicious_tld() -> pl.Expr:
    """T1568.002 — TLD dynamiques / suspects (.tk, .ml, .ga, ..., .onion, .i2p)."""
    return pl.col("query").str.contains(
        r"(?:\.tk$|\.ml$|\.ga$|\.cf$|\.gq$|\.top$|\.xyz$|\.pw$|\.onion$|\.i2p$)"
    )


def r_ev_dns_suspicious_tld() -> str:
    return "suspicious_tld"


def r_dns_long_query() -> pl.Expr:
    """T1071.004 — requete DNS anormalement longue (> 60) : candidat tunneling."""
    return pl.col("query").str.len_chars() > 60


def r_ev_dns_long_query() -> str:
    return "suspicious_length"


def r_dns_reverse() -> pl.Expr:
    """Reverse-DNS (PTR) : *.in-addr.arpa / *.ip6.arpa — jamais du tunneling ;
    critere de FLUX (forme du FQDN), jamais une evidences dns_query."""
    return pl.col("query").str.contains(r"(?:\.in-addr\.arpa$|\.ip6\.arpa$)")


def r_ev_dns_reverse() -> str:
    return "dns_reverse"


# =====================================================================
# kill — disruption / evasion
# =====================================================================


def r_kill_critical_target() -> pl.Expr:
    """T1489 — arret d'un service critique (agents, daemon securite, systemd)."""
    return pl.col("target_task_name").str.contains(
        r"(?:docker|containerd|sshd|systemd|wazuh|crowdsec|splunk|check_mk"
        r"|auditd|cron|agent)"
    )


def r_ev_kill_critical_target() -> str:
    return "kill_critical"


def r_kill_hard_signal() -> pl.Expr:
    """T1489 — termination SIGKILL forcee hors cycle de vie normal."""
    return pl.col("signal") == "SIGKILL"


def r_ev_kill_hard_signal() -> str:
    return "SIGKILL_hard"


# =====================================================================
# mmap_exec — injection / drop-and-run
# =====================================================================


def r_mmapexec_from_tmp() -> pl.Expr:
    """T1055.001 — execution (mmap exec) depuis zone temporaire / fd / memfd.
    La lever reelle exclut la chaine build (contexte local)."""
    return pl.col("mapped_path").str.contains(
        r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/|/proc/self/fd/|memfd:)"
    )


def r_ev_mmapexec_from_tmp() -> str:
    return "mmap_exec_suspicious"


# =====================================================================
# prctl — evasion
# =====================================================================


def r_prctl_dumpable() -> pl.Expr:
    """T1622 — modification PR_SET_DUMPABLE (evasion / anti-core-dump)."""
    return pl.col("option") == "PR_SET_DUMPABLE"


def r_ev_prctl_dumpable() -> str:
    return "dumpable_change"