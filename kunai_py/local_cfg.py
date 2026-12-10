"""kunai_local_cfg.py — port Python de kunai_local_cfg.nu.

FICHIER DE DONNEES parametrable (allowlists) :
  1. une base generique `default` (commune a toutes les machines, stricte) ;
  2. des `function_profiles` PAR FONCTION (themes d'allowlist) combinables :
     dns / network / docker / elk / kube. Le profil `all` (DEFAUT) les prend TOUS.

Selection des fonctions (priorite decroissante) :
  1. `local_cfg(key, profile="a,b")`      (liste CSV explicite)
  2. `os.environ["KUNAI_PROFILE"]`        (pose par le moteur depuis --profile)
  3. sinon -> `all`                       (toutes les fonctions, ordre canonique)

Fusion base+fonctions : chaque fonction n'etend QUE les cles de son theme ;
liste SANS marqueur -> REMPLACE la base ; liste portant '__append__' en tete
-> CONCATENE (deduplique) dans l'ordre des fonctions actives.
"""

from __future__ import annotations

import os
from typing import Any

# Ordre canonique des fonctions pour le profil `all` (et l'affichage).
FN_ORDER = ["dns", "network", "docker", "elk", "kube"]


def _default_defs() -> dict[str, list[Any]]:
    """Base generique — commune a toutes les machines analysees. STRICTE :
    uniquement ce qui est vrai sur toutes les plateformes (depots/CDN/miroirs
    publics, agents et utilitaires universels). Le contexte local (reseaux
    docker, IP lab, services ELK, resolver DNS embarque...) vit dans un profil.
    (Mirror 1:1 de default_defs de kunai_local_cfg.nu)"""
    return {
        # vrais agents / services de plateforme a retirer du bruit.
        "legit_agents": [
            'dpkg', 'dpkg-deb', 'dpkg-db-backup', 'dpkg-trigger', 'apt', 'apt-get',
            'apt-cache', 'apt-key', 'gitlab-runner', 'gitlab-workhorse',
            'gitlab-shell', 'git', 'dockerd', 'containerd', 'containerd-shim',
            'containerd-shim-runc-v2', 'runc', 'runc:[0:PARENT]', 'runc:[1:CHILD]',
            'runc:[2:INIT]', 'docker-init', '6', 'systemd', 'systemctl',
            'journalctl', 'wazuh-agent', 'wazuh-check-mk', 'wazuh-agentd',
            'wazuh-modulesd', 'wazuh-syscheckd', 'wazuh-logcollec',
            'wazuh-analysisd', 'wazuh-execd', 'wazuh-db', 'wazuh-authd',
            'crowdsec', 'cscli', 'splunk', 'splunkforwarder', 'check_mk_agent',
            'cmk-agent-ctl', 'sqv', 'nginx', 'nginx-worker', 'sshd', 'sshd-auth',
            'cron', 'crond', 'dbus-daemon', 'polkitd', 'NetworkManager',
            'unattended-upgrade', 'chronyd', 'chrony', 'systemd-timesyn',
            'systemd-timesyncd', 'auditd', 'auditctl', 'auditd-manager',
            'augenrules', 'aureport', 'ausearch',
        ],
        # utilitaires banaux / commandes systeme standard. Benins UNIQUEMENT
        # s'ils viennent d'une chaine legitime (voir not_legit).
        "benign_utilities": [
            'docker', 'grep', 'sed', 'cat', 'tar', 'gzip', 'bzip2', 'xz', 'gpg',
            'gpgv', 'gpgconf', 'sh', 'bash', 'curl', 'wget', 'chmod', 'chown',
            'install', 'cp', 'mv', 'rm', 'cmp', 'mktemp', 'rmdir', 'touch',
            'mkdir', 'ln', 'readlink', 'basename', 'dirname', 'date', 'sleep',
            'printf', 'echo', 'nproc', 'lsblk', 'df', 'free', 'pgrep', 'ps',
            'ss', 'ip', 'hostname', 'uname', 'stat', 'awk', 'python3', 'python',
            'perl', 'timedatectl', 'tr', 'cut', 'postconf', 'find', 'wc', 'du',
            'ls', 'locale', 'paste', 'head', 'sort', 'timeout', 'dmsetup',
            'nohup', 'ipmitool', 'netstat', 'last', 'iptables', 'ip6tables',
            'nft', 'findmnt', 'sysctl', 'unix_chkpwd', 'crontab', 'login',
            'systemd-timesyn', 'sshd-session', 'sftp-server', 'su', 'gpg-agent',
            'loginctl', 'udevadm', 'vim', 'view', 'sed', 'nano', 'fuser', 'sudo',
        ],
        # DNS legitimement legittimes (contexte machine => profils).
        "dns_ips": ['10.6.255.106'],
        # EGRESS network ALLOWLIST : destinations publiques CONNUES/BENIGNES
        # (prefixes d'IP, CDN/miroirs/depots).
        "allowlist_public_networks": [
            '151.101.', '151.101',             # crates.io / static.rust-lang.org (Fastly)
            '140.82.', '185.199.',             # GitHub
            '172.65.', '104.18.', '172.64.',   # GitLab (Cloudflare)
            '104.16.', '104.17.', '104.19.',   # Cloudflare public
            '2a04:4e42',                       # Cloudflare IPv6 (crates.io egress)
            'registry.iutbeziers.fr',          # Docker Hub / docker.io registry mirror
            '52.85.', '52.84.', '52.222.',     # aws CloudFront (apt Debian)
            '3.174.', '18.161.', '18.160.',    # aws global accelerator (apt Debian)
            '13.248.', '13.224.', '13.35.',    # aws CloudFront (apt Debian)
            '99.86.', '3.162.',                # aws CloudFront (apt Debian mirrors)
            '143.204.', '99.84.', '99.83.',    # aws CloudFront (apt Debian)
            '76.223.', '15.197.', '3.33.',     # aws Global Accelerator/CloudFront (apt Debian)
            '172.67.', '104.21.',              # Cloudflare (apt Debian deb.debian.org)
            '10.6.',                           # NTP/paquets/miroirs locaux
        ],
        # Ports de service vers lesquels un "public_egress"/"send_data" n'est PAS
        # suspect quand la destination est deja allowlistee.
        "allowlist_egress_ports": [443, 80, 53, 123],
        # Processes (task_name) dont l'activite reseau sortante est legitime.
        # NB : ne filtre que par task_name exact.
        "allowlist_egress_procs": [
            'rustup', 'rustup-init', 'cargo', 'git', 'git-remote-http',
            'git-remote-https', 'docker', 'docker-buildx', 'dockerd',
            'containerd', 'apt', 'apt-get', 'dpkg', 'wget', 'curl',
            'ssl_client', 'wazuh-agentd', 'https',
        ],
        # Chemins command_line dont l'activite reseau sortante est legitime.
        "allowlist_egress_paths": [],
        # Requetes DNS benignes (query, substring) a ne pas signaler.
        "allowlist_dns_queries": ['pool.ntp.org'],
        # Chaine de build Rust.
        "allowlist_build_procs": [
            'rustup', 'rustup-init', 'cargo', 'rustc', 'rustdoc', 'cc', 'cc1',
            'cc1plus', 'cc1obj', 'cc1objplus', 'as', 'as1', 'ar', 'ranlib',
            'llvm-ar', 'llvm-ranlib', 'nm', 'collect2', 'ld.lld', 'rust-lld',
            'cargo-git-checkout', 'clippy-driver', 'cargo-clippy', 'cargo-build',
            'CloseHandle',
        ],
        # Chemins de compilation/cache legitimes de la chaine de build.
        "allowlist_build_paths": [
            '/tmp/cargo-', '/tmp/rustc', '/tmp/tmp.', '/tmp/cargo-install',
            '/tmp/cc', '/tmp/as',
            '/home/nushell/.cargo/', '/home/nushell/.rustup/',
            '/root/.cargo/', '/root/.rustup/',
        ],
        # Signaux de gestion de process/runtime BENINS (jamais un kill suspect).
        "benign_signals": ['SIGURG', 'SIGCHLD', 'SIGCONT', 'SIGWINCH', 'SIGIO',
                           'SIGPIPE'],
        # Chaine de build INITRAMFS (mkinitramfs/dracut/update-initramfs).
        "allowlist_initramfs_paths": ['/var/tmp/mkinitramfs', '/usr/lib/dracut'],
    }


def _function_profiles() -> dict[str, dict[str, list[Any]]]:
    """Profils PAR FONCTION (themes d'allowlist), combinables et INDEPENDANTS.
    (Mirror 1:1 de function_profiles de kunai_local_cfg.nu)"""
    return {
        # ── dns : resolvers et requetes DNS legitimes ────────────────────
        "dns": {
            "dns_ips": ['__append__', '127.0.0.11', '127.0.0.1'],
            "allowlist_dns_queries": ['__append__', 'epr.elastic.co',
                                      'infra-cdn.elastic.co', 'elasticsearch'],
        },
        # ── network : egress reseau legitime universel ───────────────────
        "network": {
            "allowlist_egress_ports": [443, 80, 53, 123],
            "allowlist_egress_procs": ['https'],
        },
        # ── docker : reseaux docker/host internes vus en ::ffff: ─────────
        "docker": {
            "allowlist_public_networks": ['__append__',
                                          '::ffff:172.16.', '::ffff:172.17.',
                                          '::ffff:172.18.', '::ffff:172.19.',
                                          '::ffff:172.20.', '::ffff:172.21.',
                                          '::ffff:172.22.', '::ffff:172.23.',
                                          '::ffff:172.24.', '::ffff:172.25.',
                                          '::ffff:172.26.', '::ffff:172.27.',
                                          '::ffff:172.28.', '::ffff:172.29.',
                                          '::ffff:172.30.', '::ffff:172.31.',
                                          '::ffff:10.6.', '::ffff:127.0.0.',
                                          '::ffff:51.89.'],   # OVH tpot host
            "dns_ips": ['__append__', '127.0.0.11'],
        },
        # ── elk : pile Elasticsearch/Logstash/Kibana ─────────────────────
        "elk": {
            "allowlist_egress_paths": ['/usr/share/elasticsearch/',
                                       '/usr/share/logstash/',
                                       '/usr/share/kibana/'],
            "allowlist_public_networks": ['__append__', '34.120.'],
            "allowlist_dns_queries": ['__append__', 'epr.elastic.co',
                                      'infra-cdn.elastic.co', 'elasticsearch'],
        },
        # ── kube : (reservé) Kubernetes networks/services ────────────────
        "kube": {},
    }


# =====================================================================
# Fusion et selection — NE PAS MODIFIER
# =====================================================================

def _merge_lists(base: list, extra: list) -> list:
    """concat base + extra si extra commence par '__append__', sinon remplace."""
    if extra and extra[0] == '__append__':
        out = base + extra[1:]
        # deduplique en preservant l'ordre
        seen = set()
        deduped = []
        for v in out:
            if v not in seen:
                seen.add(v)
                deduped.append(v)
        return deduped
    return extra


def current_profile(profile: str | None = None) -> list[str]:
    """Liste des FONCTIONS actives. Priorite : profile explicite >
    $KUNAI_PROFILE > `all`. 'all' (ou vide/inconnu) = toutes dans l'ordre
    canonique ; "a,b" = base + a + b (ordre canonique filtre)."""
    env_prof = os.environ.get("KUNAI_PROFILE", "") or ""
    if profile and profile.strip():
        sel = profile
    elif env_prof.strip():
        sel = env_prof
    else:
        sel = 'all'
    if sel.strip() == 'all':
        return list(FN_ORDER)
    # filtre l'ordre canonique sur la selection CSV (deduplique et ordonne).
    order = FN_ORDER
    result: list[str] = []
    for s in (x.strip() for x in sel.split(',')):
        if s and s in order and s not in result:
            result.append(s)
    return result


def load_cfg(profile: str | None = None) -> dict[str, list[Any]]:
    """Charge la config resolue pour les FONCTIONS actives (base + fonctions).
    Retourne un dict plat contenant TOUTES les cles attendues par le moteur."""
    base = _default_defs()
    fns = current_profile(profile)
    profiles = _function_profiles()
    acc = base
    for fn in fns:
        prof = profiles.get(fn) or {}
        for k, fn_v in prof.items():
            base_v = acc.get(k, [])
            acc[k] = base_v if fn_v is None else _merge_lists(base_v, fn_v)
    return acc
