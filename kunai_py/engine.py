"""kunai_engine.py — port Python 1:1 du moteur kunai_detect_compromise.nu.

Detection de compromission sur les logs kunai (.gz / .jsonl / .parquet), en
mode lazy polars. Le .parquet (issu de kunai_py_to_parquet.py) est lu
directement sans separateur ndjson : data/info y sont deja deplats.

Architecture (miroir du depot nushell) :
  kunai_local_cfg.py  donnees parametrables (base generique stricte +
                      profils par fonction dns/network/docker/elk/kube) ;
  kunai_rules.py      pot commun de regles generiques r_<fam>_<nom> ;
  kunai_engine.py     moteur : compose generique + local, 9 familles + ioc,
                      conversions gz/jsonl->parquet, rapports md/json/parquet.

Convention polars (cf. MEMORIES.md) :
  - select() sur colonne absente -> ColumnNotFoundError (meme en lazy) :
    toute selection de colonne est protegee par le schema (cols_keep) ;
  - is_in recoit toujours une liste Python PLATE (pas un Series :
    DeprecationWarning polars #22149) ; liste vide OK, jamais de melange
    de types sur une colonne Utf8 ;
  - join eager -> use lazy().join().collect() ;
  - concat diagonal_relaxed : colonnes distinctes -> None ; meme nom dtypes
    differents -> coercion silencieuse (casts explicites requis) ;
  - utc_time est une String ISO-8601 (ne pas parser par defaut).
"""

from __future__ import annotations

import datetime as _dt
import gzip
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from kunai_py import rules as R
from kunai_py.local_cfg import load_cfg

# =====================================================================
# ---- Contexte "machine" (registry) : config locale --------------------
# =====================================================================


def local_cfg(key: str, profile: str | None = None) -> list[Any]:
    """Interface fine vers kunai_local_cfg : cle -> liste resolue (base +
    fonctions actives). Mirror de `use kunai_rules_local.nu local_cfg`."""
    return load_cfg(profile).get(key, [])


# =====================================================================
# ---- Helpers d'expressions (mirror du moteur nushell) -----------------
# =====================================================================

_RE_META = re.compile(r"([.+*?()\[\]{}$^|\\])")


def _escape_literals(prefixes: Iterable[str]) -> str:
    """Echappe les metacaracteres regex de chaque prefixe comme litteraux
    (equivalent du `str replace -a -r '([\\.\\+\\*\\?\\(\\)\\[\\]\\{\\}\\$\\^\\|\\\\])'`
    nushell), puis joint en alternative regex."""
    return "|".join(_RE_META.sub(r"\\\1", p) for p in prefixes)


def is_in_df(col: str, values: list[Any]) -> pl.Expr:
    """True si la colonne `col` est dans la liste (liste Python plate, jamais
    un Series polars : cf. pitfe polars #22149)."""
    return pl.col(col).is_in(list(values))


def starts_with_any(col: str, prefixes: list[str]) -> pl.Expr:
    """True si la colonne commence par UN des prefixes (regex ancrée
    `^(p1|p2|...)`, chaque prefixe echappe). Une allowlist VIDE ne doit
    jamais matcher -> lit(False)."""
    if not prefixes:
        return pl.lit(False)
    return pl.col(col).str.contains("^(" + _escape_literals(prefixes) + ")")


def contains_any(col: str, prefixes: list[str]) -> pl.Expr:
    """True si la colonne CONTIENT (n'importe ou) un des prefixes.
    Variante non ancrée ; liste vide -> lit(False)."""
    if not prefixes:
        return pl.lit(False)
    return pl.col(col).str.contains("(?:" + _escape_literals(prefixes) + ")")


def not_legit() -> pl.Expr:
    """Expression 'cette ligne N EST PAS legitime' (a garder via filter).
    Une ligne est benigne si :
      - la tache est un agent legitime (legit_agents), OU
      - la tache est un outil benigne (benign_utilities) ET son PARENT est
        legitime (agent OU outil, chaine parentale).
    Le PARENT SEUL ne suffit PAS : un rootkit daemonise sous systemd
    (perfctl -> oom_reaper) ne serait pas masque."""
    legit = local_cfg("legit_agents")
    utils = local_cfg("benign_utilities")
    task_legit = pl.col("task_name").is_in(legit)
    task_utils = pl.col("task_name").is_in(utils)
    parent_legit = pl.col("parent_task_name").is_in(legit)
    parent_utils = pl.col("parent_task_name").is_in(utils)
    parent_ok = parent_legit | parent_utils
    benign = task_legit | (task_utils & parent_ok)
    return ~benign


def is_private_dst() -> pl.Expr:
    """True si dst_ip est prive / loopback / link-local IPv4, brut OU mappe
    IPv4 `::ffff:`. FIX bug kunai : dst_public=true est rendu a tort pour
    les RFC1918 mappees (docker interne)."""
    raw = ["127.", "10.", "169.254.", "192.168."] + [f"172.{b}." for b in range(16, 32)]
    mapped = [f"::ffff:{p}" for p in raw]
    return starts_with_any("dst_ip", raw + mapped)


def is_wildcard_dst() -> pl.Expr:
    """True si dst_ip est une adresse WILDCARD/LOOPBACK (0.0.0.0, ::, ::1) :
    bind d'ecoute, jamais une exfiltration."""
    return is_in_df("dst_ip", ["0.0.0.0", "::", "::1"])


# =====================================================================
# ---- Mode NOISE -------------------------------------------------------
# =====================================================================
# Par defaut le moteur VOIT tout le trafic reel (bruit systeme benign : NTP
# chronyd, reverse-DNS iptables, resolutions ELK/docker). `--no-noise`
# (flag main -> $KUNAI_NOISE / os.environ) passe en mode SUPPRESSION.


def noise_off() -> bool:
    return (os.environ.get("KUNAI_NOISE", "") or "") == "true"


def noise_keep() -> pl.Expr:
    """'bruit present' (true quand NOISE OFF) pour neutraliser un critere."""
    return pl.lit(not noise_off())


# =====================================================================
# ---- Lecture de la base commune (unnests basiques) --------------------
# =====================================================================


def _read_ndjson(file: str, infer_schema: int) -> pl.LazyFrame:
    """Ouvre un .jsonl/.gz kunai brut (data/info a deplier) en lazy.

    DEUX CORRECTIONS MESUREES (la version precedente etait inutilisable, et
    fausse quand elle aurait marche) :

      1. `import pyarrow.ndjson` etait FAUX : ce module n'existe dans aucune
         version de pyarrow (mesure : pyarrow 24.0.0 ->
         `ModuleNotFoundError: No module named 'pyarrow.ndjson'`). La levee
         `lecture .jsonl/.gz requiert pyarrow` etait donc une impasse
         permanente : `build_base` sur un .gz/.jsonl echouait AVANT de lire
         la moindre ligne. Le lecteur utilise polars (`read_ndjson` pour
         l'inference du schema, `scan_ndjson` pour le lazy), qui decompresse
         le .gz nativement.

      2. `unnest(data|info, separator="_")` etait FAUX : les deux pipelines
         qui produisent le `.parquet` aplati deplient ces colonnes SANS
         separateur - `kunai_py_to_parquet.py:73` (`frame.unnest(["data",
         "info"])`) et `kunai_to_parquet.nu:67` /
         `kunai_detect_compromise.nu:157` (`polars unnest data info`). Le
         separateur `_` y produirait `data_entropy`/`info_...` : le schema
         obtenu n'a plus `name`, `id`, `socket`, `dst`, et
         `has_events("execve")` chercherait `event_info_name`, introuvable.
         Le lecteur d'origine ne rendait donc pas la MEME base que le cache :
         une source .gz et son parquet donnaient deux corpora differents,
         silencieusement.

    Mesure apres correction (`python3 .scratch/compare_gz_parquet.py`) : sur
    15e6723, 22e4a57, 233e297, 44c21f9, le .gz suivi par git et son parquet
    donnent des compteurs de familles Python STRICTEMENT egaux.
    """
    path = Path(file)
    # Inference sur un echantillon, puis scan lazy avec le schema resolu :
    # sans schema fige, le scan ndjson de polars s'arrete au premier bloc lu
    # et peut manquer des champs vus plus loin dans un fichier de 24 Mo.
    schema = pl.read_ndjson(path, infer_schema_length=infer_schema).schema
    lf = pl.scan_ndjson(path, schema=schema)
    # unnest data / info (presents dans les 2 formats bruts kunai) SANS
    # separateur : miroir exact des pipelines parquet (cf. docstring).
    for c in ("data", "info"):
        if c in lf.collect_schema().names():
            lf = lf.unnest(c)
    return lf


def build_base(file: str, infer_schema: int = 200000) -> pl.LazyFrame:
    """Base lazy commune : lecture selon format, rename event -> event_info
    (evite la collision data.name/data.id (bpf) vs event.name/event.id),
    unnests conditionnels (event_info/host/task/parent_task), puis
    path -> main_path (rename conditionnel : la colonne n'existe que si au
    moins un evenement du lot expose `path`)."""
    ext = Path(file).suffix.lstrip(".")
    if ext == "parquet":
        lf = pl.scan_parquet(file)
    else:
        lf = _read_ndjson(file, infer_schema)

    cols = lf.collect_schema().names()
    if "event" in cols:
        lf = lf.rename({"event": "event_info"})
    for c in ("event_info", "host", "task", "parent_task"):
        if c in lf.collect_schema().names():
            lf = lf.unnest(c, separator="_")
    if "path" in lf.collect_schema().names():
        lf = lf.rename({"path": "main_path"})
    return lf


# =====================================================================
# ---- Conversion automatique gz/jsonl -> parquet (mode par defaut) -----
# =====================================================================


def ensure_parquet(
    file: str,
    infer_schema: int = 200000,
    force: bool = False,
    cache_dir: str | None = None,
) -> dict[str, Any]:
    """Un .gz/.jsonl est d'abord converti en .parquet (a cote de la source, ou
    dans --cache-dir), puis analyse sur le parquet : bien plus rapide que de
    parser le ndjson intact a chaque run. Retourne {file, converted}."""
    ext = Path(file).suffix.lstrip(".")
    if ext == "parquet":
        return {"file": file, "converted": False}

    # Cible : regle convergente (default_output de kunai_py_to_parquet.py) :
    # on retire un `.gz` eventuel, on garde le reste du nom + `.parquet`.
    name = Path(file).name
    if ext == "gz":
        no_gz = re.sub(r"\.gz$", "", name)
        target = (
            Path(cache_dir) / f"{no_gz}.parquet" if cache_dir else str(Path(file).with_name(no_gz + ".parquet"))
        )
    elif cache_dir:
        target = str(Path(cache_dir) / f"{name}.parquet")
    else:
        target = f"{file}.parquet"

    # Reutilise le cache s'il existe et est a jour, sauf --force.
    if (not force) and Path(target).exists():
        src_m = Path(file).stat().st_mtime
        dst_m = Path(target).stat().st_mtime
        if dst_m >= src_m:
            return {"file": target, "converted": False}

    # Conversion via kunai_py_to_parquet.py (subprocess), lazy par defaut.
    print(f"\033[33m⚙ conversion ({file}) → ({target})\033[0m")
    repo_root = Path(__file__).resolve().parent.parent
    script = repo_root / "kunai_py_to_parquet.py"
    import subprocess

    res = subprocess.run(
        [sys.executable, str(script), file, "--output", target, "--infer-schema", str(infer_schema)],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(f"conversion of {file} failed: {res.stderr}")
    return {"file": target, "converted": True}


# =====================================================================
# ---- Petits utilitaires de frame --------------------------------------
# =====================================================================


def ev(df: pl.LazyFrame, name: str) -> pl.LazyFrame:
    """Filtre court sur le nom d'evenement kunai."""
    return df.filter(pl.col("event_info_name") == name)


def unnestif(df: pl.LazyFrame, col: str) -> pl.LazyFrame:
    """unnest conditionnel : seulement si la colonne existe (les formats kunai
    varient : socket/src/dns_server/target/prog_type/mapped absents selon les
    versions). Un unnest sur colonne absente casse la resolution du plan."""
    if col in df.collect_schema().names():
        return df.unnest(col, separator="_")
    return df


def normalize_mapped(df: pl.LazyFrame) -> pl.LazyFrame:
    """Normalise le chemin d'un mmap execute : mapped.path (mapped_path via
    unnestif) ou mapped_file (ancien format) -> toujours mapped_path."""
    cols = df.collect_schema().names()
    if "mapped_path" in cols:
        return df
    if "mapped_file" in cols:
        return df.rename({"mapped_file": "mapped_path"})
    return df


def cols_keep(df: pl.LazyFrame, cols: list[str]) -> pl.LazyFrame:
    """select ne garde que les colonnes reellement presentes dans le frame
    lazy (unnests conditionnels : colonnes variables par format). Si AUCUNE
    colonne de travail n'existe : frame vide (0 ligne, seule utc_time) pour
    ne pas exposer les colonnes Int128 ni casser le collect."""
    present = set(df.collect_schema().names())
    keep = [c for c in cols if c in present]
    if not keep:
        return df.filter(pl.lit(False)).select(["utc_time"])
    return df.select(keep)


def has_events(base: pl.LazyFrame, evname: str) -> bool:
    """True si au moins un evenement du nom donne est present dans le fichier.
    Coute une petite collecte mais evite de referer des colonnes absentes
    (ex. kill sans target_task_name) quand l'evenement n'existe pas."""
    df = (
        base.filter(pl.col("event_info_name") == evname)
        .select(["utc_time"])
        .collect()
    )
    return len(df) > 0


def empty_like(base: pl.LazyFrame) -> pl.LazyFrame:
    """Frame lazy vide (0 ligne) sans referer de colonne specifique :
    sortie 'aucune alerte' quand l'evenement est absent."""
    return base.filter(pl.col("event_info_name") == "kunai__no_such_event").select(["utc_time"])


# =====================================================================
# ---- MISP IOC (misp-to-kunai) -----------------------------------------
# =====================================================================


def _misp_rows(path: str) -> list[dict[str, Any]]:
    """Lit le fichier IOC JSONL (une ligne = un IOC). File absent -> []."""
    if not Path(path).exists():
        return []
    rows: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(o, dict):
                rows.append(o)
    return rows


def load_misp_iocs(path: str) -> dict[str, list[str]]:
    """Indicateurs de compromission extraits de MISP (JSONL). Types exploits :
    sha256 / sha1 / md5 / ip-dst / domain ; les autres sont ignores."""
    if not Path(path).exists():
        print(f"\033[33m⚠ no IOC file: {path} — ioc family inactive\033[0m")
        return {"sha256": [], "sha1": [], "md5": [], "ip": [], "domain": []}
    rows = _misp_rows(path)
    out: dict[str, list[str]] = {k: [] for k in ("sha256", "sha1", "md5", "ip", "domain")}
    tm = {"sha256": "sha256", "sha1": "sha1", "md5": "md5", "ip-dst": "ip", "domain": "domain"}
    seen: dict[str, set[str]] = {k: set() for k in out}
    for r in rows:
        t = r.get("type")
        if t in tm:
            v = str(r.get("value", ""))
            if v not in seen[tm[t]]:
                seen[tm[t]].add(v)
                out[tm[t]].append(v)
    return out


def misp_ioc_table(path: str) -> pl.LazyFrame:
    """Table polars de TOUS les IOC exploitables pour une jointure.
    Colonnes : ioc_type, ioc_value, ioc_severity, ioc_source.
    Vide (0 ligne) si fichier absent / vide / sans IOC utile."""
    schema = {
        "ioc_type": pl.Utf8,
        "ioc_value": pl.Utf8,
        "ioc_severity": pl.Int64,
        "ioc_source": pl.Utf8,
    }
    rows: list[dict[str, Any]] = []
    if Path(path).exists():
        for r in _misp_rows(path):
            if r.get("type") in ("sha256", "sha1", "md5", "ip-dst", "domain"):
                rows.append(
                    {
                        "ioc_type": r.get("type"),
                        "ioc_value": str(r.get("value", "")),
                        "ioc_severity": r.get("severity"),
                        "ioc_source": r.get("source"),
                    }
                )
    if not rows:
        return pl.DataFrame(schema=schema).lazy()
    return pl.DataFrame(rows, schema=schema).lazy()


# =====================================================================
# ---- Correlation DNS -> FQDN (Option A, analyse de flux reseau) -------
# =====================================================================


def dns_fqdn_map(base: pl.LazyFrame) -> pl.LazyFrame:
    """Map (task_pid, resolved_ip) -> fqdn depuis les dns_query (reponse
    'ip;ip;...' explosée en une ligne par IP resolue). DNS rare (1-4/echantillon) :
    la collecte eager est negligeable."""
    schema = {"task_pid": pl.Int64, "resolved_ip": pl.Utf8, "fqdn": pl.Utf8}
    cols = base.collect_schema().names()
    if "response" not in cols:
        return pl.DataFrame(schema=schema).lazy()
    dns = (
        base.filter(pl.col("event_info_name") == "dns_query")
        .filter(pl.col("response").is_not_null())
        .select(["task_pid", "query", "response"])
        .collect()
    )
    flat: list[dict[str, Any]] = []
    for r in dns.iter_rows(named=True):
        for ip in (r["response"] or "").split(";"):
            ip = ip.strip()
            if ip:
                flat.append({"task_pid": r["task_pid"], "resolved_ip": ip, "fqdn": r["query"]})
    if not flat:
        return pl.DataFrame(schema=schema).lazy()
    return pl.DataFrame(flat, schema=schema).lazy()


def annotate_fqdn(df: pl.DataFrame, dmap: pl.LazyFrame) -> pl.DataFrame:
    """Annote un frame reseau (expose deja task_pid et dst_ip) d'une colonne
    `fqdn` = domaine resolu (correlation DNS -> connect), "" si inconnu.
    Le fqdn est un CONTEXTE de rapport (egress decide par IP/port reputable)."""
    left = df.lazy()
    joined = (
        left.join(
            dmap, left_on=["task_pid", "dst_ip"], right_on=["task_pid", "resolved_ip"], how="left"
        )
        .collect()
    )
    fqdn = (
        pl.when(pl.col("fqdn").is_null()).then(pl.lit("")).otherwise(pl.col("fqdn")).alias("fqdn")
    )
    return joined.with_columns(fqdn)


# =====================================================================
# ---- FAMILLE execve : execution suspecte ------------------------------
# =====================================================================


def detect_execve(base: pl.LazyFrame) -> pl.LazyFrame:
    c_shell = R.r_execve_shell_tool()
    c_revsh = R.r_execve_reverse_shell()
    c_dl = R.r_execve_download_exec()
    c_obf = R.r_execve_obfuscated()
    c_tool = R.r_execve_offensive_tool()
    c_tmp = R.r_execve_from_tmp()
    is_build = is_in_df("task_name", local_cfg("allowlist_build_procs"))
    # chaine INITRAMFS (mkinitramfs/dracut) : signal base UNIQUEMENT sur le
    # chemin de staging /var/tmp/mkinitramfs_* (jamais de persistance malveillante).
    is_initramfs = contains_any("command_line", local_cfg("allowlist_initramfs_paths"))
    c_build_ok = is_build | is_initramfs
    # vrai "dropper" : execution depuis /tmp par un process NI build NI initramfs.
    c_tmp_real = c_tmp & ~c_build_ok
    if not has_events(base, "execve"):
        return empty_like(base)

    evidence = (
        pl.when(c_revsh).then(pl.lit("reverse_shell"))
        .when(c_shell).then(pl.lit("reverse_shell"))
        .when(c_dl).then(pl.lit("download_and_execute"))
        .when(c_obf).then(pl.lit("obfuscated_exec"))
        .when(c_tool).then(pl.lit("offensive_tool"))
        .when(c_tmp_real).then(pl.lit("exec_from_tmp"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "execve")
        .filter(not_legit())
        .select(["utc_time", "task_name", "task_pid", "command_line"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


# =====================================================================
# ---- FAMILLE file_create : persistance / drop -------------------------
# =====================================================================


def detect_file_create(base: pl.LazyFrame) -> pl.LazyFrame:
    c_persist = pl.col("main_path").str.contains(
        r"(?:/etc/cron\.|/var/spool/cron|/etc/systemd/system/|/etc/rc\.d/|/root/\.|/home/[^/]+/\.ssh/|/usr/local/bin/|/usr/bin/[^ ]+\.old)"
    )
    # limite de mot (\b) apres l'extension : evite ".sh" dans "shlex" ou ".so"
    # dans "socks" (artefacts codegen rustc *.cgu.*.rcgu.o).
    c_tmpdl = pl.col("main_path").str.contains(
        r"(?:/tmp/|/dev/shm/)[^ ]*(?:\.sh|\.py|\.pl|\.elf|\.so|\.bin|\.out|\.jar|\.tar|\.gz|\.zip)\b"
    )
    c_tmpdir = pl.col("main_path").str.contains(
        r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/|/dev/mqueue/)"
    )
    # zone scratch build/toolchain LEGITIME (~/.rustup, ~/.cargo, /tmp/cargo-*…) :
    # ecritures des threads codegen rustc et de l'extraction rustup.
    is_build = (
        is_in_df("task_name", local_cfg("allowlist_build_procs"))
        | starts_with_any("task_name", ["opt cgu", "lto cgu", "coordinator", "rustc_backtrace"])
    )
    build_path = starts_with_any("main_path", local_cfg("allowlist_build_paths"))
    benign_zone = build_path
    # tmp_dropper = depot d'un ARTEFACT EXECUTABLE en zone temporaire, sauf si
    # l'ecrivain est la chaine build. tmp_write = toute autre ecriture /tmp.
    c_tmpdl_real = c_tmpdl & ~(benign_zone & is_build)
    c_tmpdir_real = c_tmpdir & ~benign_zone
    is_webshell_file = R.r_filecreate_webshell()
    c_hidden_tmp = R.r_filecreate_hidden_tmp()
    if not has_events(base, "file_create"):
        return empty_like(base)

    # ---- correlation drop-and-run ----
    # un fichier depose en zone temporaire n'est suspect QUE s'il est reellement
    # execute : mmapped (mmap_exec.mapped_path) ou lance comme script/interpreteur
    # (premier mot de command_line sous /tmp|/dev/shm|/var/tmp).
    exec_paths = _exec_paths(base)
    c_exec = is_in_df("main_path", exec_paths)

    evidence = (
        pl.when(is_webshell_file).then(pl.lit("webshell_drop"))
        .when(c_persist).then(pl.lit("persistence_path"))
        .when(c_tmpdl_real & c_exec).then(pl.lit("tmp_dropper"))
        .when(c_tmpdir_real & c_exec).then(pl.lit("tmp_write"))
        .when(c_hidden_tmp & c_exec).then(pl.lit("hidden_tmp"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "file_create")
        .filter(not_legit())
        .pipe(unnestif, "exe")
        .select(["utc_time", "task_name", "task_pid", "main_path"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


def _exec_paths(base: pl.LazyFrame) -> list[str]:
    """Chemins reellement executes : mmap_exec.mapped_path non nuls + premier
    mot de command_line execve sous /tmp|/dev/shm|/var/tmp (uniques)."""
    mmap: list[Any] = []
    cols = base.collect_schema().names()
    if "mapped" in cols or "mapped_file" in cols:
        mm = (
            base.filter(pl.col("event_info_name") == "mmap_exec")
            .pipe(unnestif, "mapped")
            .pipe(normalize_mapped)
        )
        if "mapped_path" in mm.collect_schema().names():
            mmap = (
                mm.filter(pl.col("mapped_path").is_not_null())
                .pipe(cols_keep, ["mapped_path"])
                .unique()
                .collect()
                .get_column("mapped_path")
                .to_list()
            )
    cfgs: list[str] = []
    if "command_line" in cols:
        cfgs = (
            base.filter(pl.col("event_info_name") == "execve")
            .pipe(unnestif, "exe")
            .filter(pl.col("command_line").is_not_null())
            .pipe(cols_keep, ["command_line"])
            .collect()
            .get_column("command_line")
            .to_list()
        )
    tmp = []
    for x in cfgs:
        if not x:
            continue
        f = x.split(" ")[0]
        if f.startswith(("/tmp/", "/dev/shm/", "/var/tmp/")):
            tmp.append(f)
    # deduplique en conservant l'ordre.
    seen: set[Any] = set()
    out: list[Any] = []
    for x in list(mmap) + tmp:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


# =====================================================================
# ---- FAMILLE connect : egress sortant suspect -------------------------
# =====================================================================


def detect_connect(base: pl.LazyFrame) -> pl.LazyFrame:
    # REWORK FLUX RESEAU (Option A) : l'egress est juge sur la REPUTATION de la
    # DESTINATION (IP publique CDN/miroir/depot reputable + port standard), SANS
    # confiance dans le NOM/IDENTITE du process. Le domaine resolu par la
    # correlation DNS -> connect (annotate_fqdn) enrichit le rapport en CONTEXTE.
    c_lbl_public = R.r_connect_public_egress()
    # FIX bug kunai : dst_public=true a tort pour les RFC1918 mappees ::ffff:.
    c_private = is_private_dst()
    c_wildcard = is_wildcard_dst()
    c_public = c_lbl_public & ~c_private & ~c_wildcard
    c_port = R.r_connect_unusual_port()
    # reputation de FLUX de la destination.
    c_reput_net = starts_with_any("dst_ip", local_cfg("allowlist_public_networks"))
    c_reput_port = pl.col("dst_port").is_in(local_cfg("allowlist_egress_ports"))
    # EXCEPTION NTP (port 123, UDP) : seulement en mode --no-noise (le pool NTP
    # public change d'IP, synchro systeme benigne). Sans --no-noise on VOIT ce
    # bruit systeme (chronyd NTP en public_egress).
    c_ntp_port = pl.col("dst_port").is_in([123])
    c_ntp_benign = c_ntp_port & pl.lit(noise_off())
    c_reput = (c_reput_net & c_reput_port) | c_ntp_benign
    c_egress_susp = c_public & ~c_reput
    if not has_events(base, "connect"):
        return empty_like(base)

    dmap = dns_fqdn_map(base)

    out = (
        base.filter(pl.col("event_info_name") == "connect")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "socket")
        .pipe(unnestif, "src")
        .pipe(unnestif, "dst")
        .filter(pl.col("dst_ip").is_not_null())
        # dst_port 0 = events de preparation socket/RAW (resolution, bind via fd)
        # sans connexion sortante reelle : bruit systematique.
        .filter(pl.col("dst_port") != 0)
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                           "src_ip", "dst_ip", "dst_port", "dst_public", "fqdn"])
    )
    # annotation fqdn : faite AVANT cols_keep sur le frame complet puis resélection,
    # equivalent du pipeline nushell (annotate_fqdn entre filtre et cols_keep).
    df = (
        base.filter(pl.col("event_info_name") == "connect")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "socket")
        .pipe(unnestif, "src")
        .pipe(unnestif, "dst")
        .filter(pl.col("dst_ip").is_not_null())
        .filter(pl.col("dst_port") != 0)
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "src_ip", "dst_ip", "dst_port", "dst_public"])
        .collect()
    )
    df = annotate_fqdn(df, dmap)
    evidence = (
        pl.when(c_egress_susp).then(pl.lit("public_egress"))
        .when(c_port).then(pl.lit("unusual_port"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return df.lazy().with_columns(evidence).filter(pl.col("evidence") != "none")


# =====================================================================
# ---- FAMILLE send_data : exfiltration ---------------------------------
# =====================================================================


def detect_send_data(base: pl.LazyFrame) -> pl.LazyFrame:
    # MEMME logique que connect : l'exfiltration est jugee sur la DESTINATION
    # (IP publique reputable + port standard), SANS confiance dans le process.
    # Un envoi vers une cible NON reputable est suspect (large_data /
    # high_entropy -> exfil) ; vers une cible reputable, silencieux.
    c_lbl_public = R.r_connect_public_egress()
    c_private = is_private_dst()
    c_wildcard = is_wildcard_dst()
    c_public = c_lbl_public & ~c_private & ~c_wildcard
    c_big = R.r_senddata_large()
    c_hi = R.r_senddata_high_entropy()
    c_reput_net = starts_with_any("dst_ip", local_cfg("allowlist_public_networks"))
    c_reput_port = pl.col("dst_port").is_in(local_cfg("allowlist_egress_ports"))
    c_ntp_port = pl.col("dst_port").is_in([123])
    c_ntp_benign = c_ntp_port & pl.lit(noise_off())
    c_reput = (c_reput_net & c_reput_port) | c_ntp_benign
    c_egress_susp = c_public & ~c_reput
    # SUSPECT high_entropy / large_data = envoi vers l'exterieur NON reputable.
    c_hi_susp = c_hi & c_egress_susp
    c_big_susp = c_big & c_egress_susp
    if not has_events(base, "send_data"):
        return empty_like(base)

    dmap = dns_fqdn_map(base)

    df = (
        base.filter(pl.col("event_info_name") == "send_data")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "src")
        .pipe(unnestif, "dst")
        .filter(pl.col("dst_ip").is_not_null())
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "src_ip", "dst_ip", "dst_port", "data_size",
                          "data_entropy", "dst_public"])
        .collect()
    )
    df = annotate_fqdn(df, dmap)
    evidence = (
        pl.when(c_egress_susp).then(pl.lit("public_egress"))
        .when(c_big_susp).then(pl.lit("large_data"))
        .when(c_hi_susp).then(pl.lit("high_entropy"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return df.lazy().with_columns(evidence).filter(pl.col("evidence") != "none")


# =====================================================================
# ---- FAMILLE dns_query : recon / tunneling ----------------------------
# =====================================================================


def detect_dns_query(base: pl.LazyFrame) -> pl.LazyFrame:
    c_tld = R.r_dns_suspicious_tld()
    c_long = R.r_dns_long_query()
    c_nondns = ~is_in_df("dns_server_ip", local_cfg("dns_ips"))
    # requetes DNS benignes (contexte LOCAL, profil) : noms de services internes
    # resolus par Kibana/libuv via le resolver docker 127.0.0.11 ; reverse-DNS
    # (PTR) *.in-addr.arpa / *.ip6.arpa. ONLY in --no-noise mode : par defaut on
    # VOIT le bruit dns (pool.ntp.org, reverse-DNS iptables).
    c_benign_nn = (contains_any("query", local_cfg("allowlist_dns_queries")) | R.r_dns_reverse()) & pl.lit(noise_off())
    c_tld_s = c_tld & ~c_benign_nn
    c_long_s = c_long & ~c_benign_nn
    c_nondns_s = c_nondns & ~c_benign_nn
    if not has_events(base, "dns_query"):
        return empty_like(base)

    evidence = (
        pl.when(c_long_s).then(pl.lit("suspicious_length"))
        .when(c_nondns_s).then(pl.lit("non_standard_dns_server"))
        .when(c_tld_s).then(pl.lit("suspicious_tld"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "dns_query")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "src")
        .pipe(unnestif, "dns_server")
        .filter(pl.col("query").is_not_null())
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "query", "response", "dns_server_ip"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


# =====================================================================
# ---- FAMILLE kill : disruption / evasion ------------------------------
# =====================================================================


def detect_kill(base: pl.LazyFrame) -> pl.LazyFrame:
    c_target = R.r_kill_critical_target()
    c_hard = R.r_kill_hard_signal()
    c_benign_sig = is_in_df("signal", local_cfg("benign_signals"))
    c_crit_susp = c_target & ~c_benign_sig
    c_hard_susp = c_hard & ~c_benign_sig
    if not has_events(base, "kill"):
        return empty_like(base)

    evidence = (
        pl.when(c_crit_susp).then(pl.lit("kill_critical"))
        .when(c_hard_susp).then(pl.lit("SIGKILL_hard"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "kill")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "target")
        .pipe(unnestif, "target_exe")
        .pipe(unnestif, "target_task")
        .filter(pl.col("target_task_name").is_not_null())
        # ne garde que les signaux de termination/destruction (pas les signaux
        # runtime benins SIGURG/SIGCHLD) : court-circuite le bruit docker.
        .filter(~c_benign_sig)
        .filter(not_legit())
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "target_task_name", "target_task_pid", "signal"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


# =====================================================================
# ---- FAMILLE bpf_prog_load : rootkit / contournement EDR --------------
# =====================================================================


def detect_bpf(base: pl.LazyFrame) -> pl.LazyFrame:
    if not has_events(base, "bpf_prog_load"):
        return empty_like(base)
    return (
        base.filter(pl.col("event_info_name") == "bpf_prog_load")
        .filter(not_legit())
        .pipe(unnestif, "exe")
        .pipe(unnestif, "prog_type")
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "ksym", "prog_type_name", "tag"])
        .with_columns(pl.lit("bpf_by_non_system").alias("evidence"))
    )


# =====================================================================
# ---- FAMILLE mmap_exec : injection / drop-and-run ---------------------
# =====================================================================


def detect_mmap_exec(base: pl.LazyFrame) -> pl.LazyFrame:
    c_mapped = R.r_mmapexec_from_tmp()
    # rustc/cc chargent legitiment leurs .so proc-macro depuis /tmp/cargo-* :
    # artefact de build, pas une injection. On ne rapporte le mmap /tmp que
    # pour un process NON build.
    is_build = is_in_df("task_name", local_cfg("allowlist_build_procs"))
    build_path = starts_with_any("mapped_path", local_cfg("allowlist_build_paths"))
    benign_mmap = is_build & build_path
    c_susp = c_mapped & ~benign_mmap
    if not has_events(base, "mmap_exec"):
        return empty_like(base)

    evidence = (
        pl.when(c_susp).then(pl.lit("mmap_exec_suspicious"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "mmap_exec")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "mapped")
        .pipe(normalize_mapped)
        .filter(pl.col("mapped_path").is_not_null())
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line", "mapped_path"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


# =====================================================================
# ---- FAMILLE prctl : evasion (dumpable / seccomp) ---------------------
# =====================================================================


def detect_prctl(base: pl.LazyFrame) -> pl.LazyFrame:
    c_dump = R.r_prctl_dumpable()
    if not has_events(base, "prctl"):
        return empty_like(base)

    evidence = (
        pl.when(c_dump).then(pl.lit("dumpable_change"))
        .otherwise(pl.lit("none"))
        .alias("evidence")
    )
    return (
        base.filter(pl.col("event_info_name") == "prctl")
        .filter(not_legit())
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "option", "arg2", "arg3", "arg4", "arg5"])
        .with_columns(evidence)
        .filter(pl.col("evidence") != "none")
    )


# =====================================================================
# ---- FAMILLE ioc : match MISP (hash / IP / domaine) -------------------
# =====================================================================


def detect_ioc(base: pl.LazyFrame) -> pl.LazyFrame:
    """10e famille : match EXACT contre un feed externe MISP (JSONL).
      - sha256/sha1/md5  -> execve / file_create (exe_*) / mmap_exec (mapped_*) ;
      - ip-dst           -> dst_ip d'un connect / send_data ;
      - domain           -> query d'un dns_query.
    Chemu via $KUNAI_IOC (pose par --ioc de main), defaut 'misp.iocs'."""
    ioc_path = os.environ.get("KUNAI_IOC", "") or "misp.iocs"
    itab = misp_ioc_table(ioc_path)

    common = ["utc_time", "task_name", "task_pid", "command_line",
              "ioc_type", "ioc_value", "ioc_severity", "ioc_source"]

    all_parts: list[pl.LazyFrame] = []

    # ---- HASH : execve + file_create (exe_*) et mmap_exec (mapped_*) ----
    exec_frame = (
        base.filter(pl.col("event_info_name").is_in(["execve", "file_create"]))
        .pipe(unnestif, "exe")
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "exe_sha256", "exe_sha1", "exe_md5"])
    )
    mmap_frame = (
        base.filter(pl.col("event_info_name") == "mmap_exec")
        .pipe(unnestif, "exe")
        .pipe(unnestif, "mapped")
        .pipe(normalize_mapped)
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line",
                          "mapped_sha256", "mapped_sha1", "mapped_md5"])
    )
    for frame, col256, col1, colmd5 in (
        (exec_frame, "exe_sha256", "exe_sha1", "exe_md5"),
        (mmap_frame, "mapped_sha256", "mapped_sha1", "mapped_md5"),
    ):
        fcols = set(frame.collect_schema().names())
        parts: list[pl.LazyFrame] = []
        for t, col in (("sha256", col256), ("sha1", col1), ("md5", colmd5)):
            if col not in fcols:
                continue
            lookup = itab.filter(pl.col("ioc_type") == t)
            # inner join : la cle droite ioc_value disparait ; on la reconstruit
            # depuis $col (match exact, valeurs egales).
            parts.append(
                frame.join(lookup, left_on=[col], right_on=["ioc_value"], how="inner")
                .with_columns(pl.col(col).alias("ioc_value"))
                .pipe(cols_keep, common)
            )
        if len(parts) == 1:
            all_parts.append(parts[0])
        elif len(parts) > 1:
            all_parts.append(pl.concat(parts, how="diagonal_relaxed"))

    # ---- IP : dst_ip d'un connect / send_data (type ip-dst) ----
    ip_frame = (
        base.filter(pl.col("event_info_name").is_in(["connect", "send_data"]))
        .pipe(unnestif, "dst")
        .pipe(cols_keep, ["utc_time", "task_name", "task_pid", "command_line", "dst_ip"])
    )
    ip_has_col = "dst_ip" in ip_frame.collect_schema().names()
    itab_types = set(
        itab.select(["ioc_type"]).collect().get_column("ioc_type").to_list()
    )
    if ip_has_col and "ip-dst" in itab_types:
        lookup = itab.filter(pl.col("ioc_type") == "ip-dst")
        all_parts.append(
            ip_frame.join(lookup, left_on=["dst_ip"], right_on=["ioc_value"], how="inner")
            .with_columns(pl.col("dst_ip").alias("ioc_value"))
            .pipe(cols_keep, common)
        )

    # ---- DOMAIN : query d'un dns_query (type domain) ----
    dns_frame = base.filter(pl.col("event_info_name") == "dns_query").pipe(
        cols_keep, ["utc_time", "task_name", "task_pid", "command_line", "query"]
    )
    dns_has_col = "query" in dns_frame.collect_schema().names()
    if dns_has_col and "domain" in itab_types:
        lookup = itab.filter(pl.col("ioc_type") == "domain")
        all_parts.append(
            dns_frame.join(lookup, left_on=["query"], right_on=["ioc_value"], how="inner")
            .with_columns(pl.col("query").alias("ioc_value"))
            .pipe(cols_keep, common)
        )

    if not all_parts:
        return empty_like(base)

    # Union : chaque branche est deja au schema $common ; une seule branche =
    # directe, plusieurs = concat. On ajoute evidence et c'est tout.
    union = all_parts[0] if len(all_parts) == 1 else pl.concat(all_parts, how="diagonal_relaxed")
    return union.with_columns(pl.lit("misp_ioc").alias("evidence"))


# =====================================================================
# ---- Dispatch familles -------------------------------------------------
# =====================================================================

FAMILY_DETECTORS = {
    "execve": detect_execve,
    "file_create": detect_file_create,
    "connect": detect_connect,
    "send_data": detect_send_data,
    "dns_query": detect_dns_query,
    "kill": detect_kill,
    "bpf_prog_load": detect_bpf,
    "mmap_exec": detect_mmap_exec,
    "prctl": detect_prctl,
    "ioc": detect_ioc,
}


def detect_family(base: pl.LazyFrame, family: str) -> pl.DataFrame:
    if family not in FAMILY_DETECTORS:
        raise ValueError(f"unknown family: {family}")
    return FAMILY_DETECTORS[family](base).collect()


def show_family(base: pl.LazyFrame, family: str, num: int = 20, explore: bool = False) -> None:
    """Affichage console colore d'une famille (equivalent de show_family.nu)."""
    rows = detect_family(base, family)
    n = len(rows)
    print(f"\033[32m≡≡  Family: {family}   —  {n} alerts\033[0m")
    if n > 0:
        if explore:
            try:
                rows.explore()
            except Exception:
                print(rows.head(num))
        else:
            print(rows.head(num))
    print("")


# =====================================================================
# ---- Bilan : IP / ports / URLs de telechargement ----------------------
# =====================================================================


def bilan_data(
    connects: pl.DataFrame,
    sends: pl.DataFrame,
    execves: pl.DataFrame,
    files: pl.DataFrame,
    num: int = 50,
) -> dict[str, Any]:
    """Version structuree (pour le JSON) :
      - ipports : paires ip:port contactees avec leur nombre de connexions ;
      - urls    : URLs http(s) extraites des lignes de commande ;
      - files   : main_path (depot / persistance)."""
    # ---- 1. IP/port contactes (egress public + ports inhabituels) ----
    ipports: list[tuple[str, int]] = []
    for df in (connects, sends):
        cols = df.columns
        if "dst_ip" in cols and "dst_port" in cols:
            for ip, port in df.select(["dst_ip", "dst_port"]).iter_rows():
                if ip is not None and port is not None:
                    ipports.append((str(ip), int(port)))
    counts: dict[tuple[str, int], int] = {}
    for k in ipports:
        counts[k] = counts.get(k, 0) + 1
    ipports_sorted = sorted(counts.items(), key=lambda kv: -kv[1])[:num]
    ipports_out = [
        {"ip": ip, "port": port, "count": c} for (ip, port), c in ipports_sorted
    ]

    # ---- 2. URLs de telechargement malware ----
    seen: set[str] = set()
    urls: list[str] = []
    for df in (execves, connects, sends):
        if "command_line" not in df.columns:
            continue
        for c in df.get_column("command_line").to_list():
            if not c:
                continue
            for w in c.split(" "):
                if w.startswith("http"):
                    w2 = w.strip('"').strip("'")
                    if w2 and w2 not in seen:
                        seen.add(w2)
                        urls.append(w2)

    # ---- 3. Fichiers deposes (drop-and-run, persistance) ----
    files_deposes: list[str] = []
    if "main_path" in files.columns and len(files) > 0:
        seen_p: set[str] = set()
        for p in files.get_column("main_path").to_list():
            if p and p not in seen_p:
                seen_p.add(p)
                files_deposes.append(str(p))
                if len(files_deposes) >= num:
                    break

    return {"ipports": ipports_out, "urls": urls, "files": files_deposes}


def bilan_sections(
    connects: pl.DataFrame,
    sends: pl.DataFrame,
    execves: pl.DataFrame,
    files: pl.DataFrame,
    num: int = 50,
) -> list[str]:
    """Lignes markdown du resume (IP/ports, URLs, fichiers deposes)."""
    data = bilan_data(connects, sends, execves, files, num)
    lines = ["## Summary — IP, ports and downloads", ""]
    lines.append("### Detected IPs / ports")
    if not data["ipports"]:
        lines.append("_No suspicious outbound connection detected._")
    else:
        lines += ["| IP | Port | Connections |", "|---|---|---|"]
        for r in data["ipports"][:num]:
            lines.append(f"| {r['ip']} | {r['port']} | {r['count']} |")
        if len(data["ipports"]) > num:
            lines.append(f"… and {len(data['ipports']) - num} other IP:port pairs")
    lines.append("")
    lines.append("### Download URLs")
    if not data["urls"]:
        lines.append("_No download URL detected in the commands._")
    else:
        for u in data["urls"][:num]:
            lines.append(f"- `{u}`")
    lines.append("")
    lines.append("### Dropped / persistent files")
    if not data["files"]:
        lines.append("_No suspicious dropped file._")
    else:
        for p in data["files"][:num]:
            lines.append(f"- `{p}`")
    lines.append("")
    return lines


# =====================================================================
# ---- Rapport complet (familles + bilan) -------------------------------
# =====================================================================


def report_families() -> list[str]:
    """Liste canonique (ordonnee) des familles de detection."""
    return ["execve", "file_create", "connect", "send_data", "dns_query", "kill",
            "bpf_prog_load", "mmap_exec", "prctl", "ioc"]


def report_basename(hash_: str, fam_counts: dict[str, int]) -> str:
    """Nom descriptif du rapport depuis les familles DETECTEES (famille+compte),
    prefixe du hash court. E.g. 15e67237_execve1_connect35_send_data9286.md"""
    short = hash_[:7]
    sig = "_".join(f"{fam}{n}" for fam, n in fam_counts.items() if n > 0)
    label = sig if sig else "no_alert"
    return f"{short}_{label}"


def render_report(base: pl.LazyFrame, max_rows: int = 25) -> dict[str, Any]:
    """Detecte TOUTES les familles UNE FOIS (materialisees en DataFrame) puis
    construit le markdown ET les donnees structurees. max_rows borne les lignes
    AFFICHEES en markdown ; le JSON embarque toutes les detections.
    Retourne {md, fam_counts, data, bilan}."""
    data: dict[str, pl.DataFrame] = {}
    for fam in report_families():
        data[fam] = detect_family(base, fam)
    fam_counts = {fam: len(rows) for fam, rows in data.items()}

    md: list[str] = []
    for fam in report_families():
        n = fam_counts[fam]
        md.append(f"## {fam} — {n} alerts")
        md.append("")
        if n > 0:
            md += _df_to_md(data[fam].head(max_rows))
            more = n - max_rows
            if more > 0:
                md.append(f"… and {more} more alerts not shown")
        md.append("")

    bilan = bilan_data(data["connect"], data["send_data"], data["execve"], data["file_create"], 50)
    md += bilan_sections(data["connect"], data["send_data"], data["execve"], data["file_create"], 50)
    return {"md": md, "fam_counts": fam_counts, "data": data, "bilan": bilan}


def _df_to_md(df: pl.DataFrame) -> list[str]:
    """Tableau markdown minimal (equivalent approximatif de `to md` nushell)."""
    if len(df) == 0:
        return ["_none_"]
    cols = df.columns
    out = ["| " + " | ".join(cols) + " |", "|" + "|".join(["---"] * len(cols)) + "|"]
    for row in df.iter_rows():
        cells = []
        for v in row:
            s = "" if v is None else str(v)
            s = s.replace("|", "\\|").replace("\n", " ")
            cells.append(s)
        out.append("| " + " | ".join(cells) + " |")
    return out


def report_json(file: str, ts: str, rep: dict[str, Any]) -> dict[str, Any]:
    """Contenu structure du rapport JSON : metadata (source, hash court,
    horodatage), comptes par famille, listes completes de detections, bilan."""
    hash_ = Path(file).parent.name
    families = {fam: rows.to_dicts() for fam, rows in rep["data"].items()}
    return {
        "schema_version": 1,
        "generated_at": _dt.datetime.now().astimezone().strftime("%Y-%m-%dT%H:%M:%S%z"),
        "scan_ts": ts,
        "sample": {
            "file": str(Path(file).resolve()),
            "hash": hash_,
            "short_hash": hash_[:7],
        },
        "fam_counts": rep["fam_counts"],
        "families": families,
        "bilan": rep["bilan"],
    }


def write_report(
    base: pl.LazyFrame,
    file: str,
    ts: str | None = None,
    no_json: bool = False,
) -> dict[str, Any]:
    """Ecrit le rapport d'un echantillon dans logs/ngsoti/scanresult<TS>/
    <name>.md ET <name>.json (JSON actif par defaut ; --no-json : markdown
    seul) + detections_<fam>.parquet par famille non vide. Le hash/folder
    viennent de la SOURCE (la conversion peut viser ailleurs)."""
    if ts is None:
        ts = _dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    rep = render_report(base, 25)
    log_dir = Path(file).resolve().parent.parent
    out_dir = log_dir / f"scanresult{ts}"
    out_dir.mkdir(parents=True, exist_ok=True)
    hash_ = Path(file).parent.name
    base_name = report_basename(hash_, rep["fam_counts"])

    out_md = out_dir / f"{base_name}.md"
    out_md.write_text("\n".join(rep["md"]) + "\n", encoding="utf-8")

    if no_json:
        return {"md": str(out_md), "fam_counts": rep["fam_counts"]}

    out_json = out_dir / f"{base_name}.json"
    with open(out_json, "w", encoding="utf-8") as fh:
        json.dump(report_json(file, ts, rep), fh, indent=1, ensure_ascii=False, default=str)

    # PARQUET : une detection (non vide) par famille, directement ouvrable.
    parquets: list[str] = []
    for fam, rows in rep["data"].items():
        if len(rows) > 0:
            out_pq = out_dir / f"detections_{fam}.parquet"
            rows.write_parquet(out_pq)
            parquets.append(str(out_pq))
    return {
        "md": str(out_md),
        "json": str(out_json),
        "parquets": parquets,
        "fam_counts": rep["fam_counts"],
    }


# =====================================================================
# ---- MAIN -------------------------------------------------------------
# =====================================================================

REGISTRY_DIR = "/run/media/pouchou/SSD2T/ips-ids-siem-pcaps/kunai/kunai_registry/kunai"


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(
        prog="kunai_engine",
        description="Detection de compromission kunai (port Python 1:1 du moteur nushell).",
    )
    ap.add_argument("files", nargs="*", help="fichiers .gz/.jsonl/.parquet (defaut: 2 plus recents du registre)")
    ap.add_argument("--infer-schema", type=int, default=200000)
    ap.add_argument("-n", "--num", type=int, default=20, help="lignes affichees par famille")
    ap.add_argument("-f", "--family", default="all", help="all ou une seule famille")
    ap.add_argument("-x", "--explore", action="store_true", help="affichage dataframe interactif")
    ap.add_argument("--no-json", action="store_true", help="n'ecrit que le markdown (pas de .json)")
    ap.add_argument("--no-convert", action="store_true", help="desactive la conversion auto gz/jsonl->parquet")
    ap.add_argument("--force-convert", action="store_true", help="reconvertit meme si le cache parquet est a jour")
    ap.add_argument("--cache-dir", default=None, help="repertoire des parquets de conversion")
    ap.add_argument("-p", "--profile", default="", help="fonctions local_cfg actives: 'dns,network' (defaut: all)")
    ap.add_argument("-N", "--no-noise", action="store_true", help="SUPPRIME le bruit systeme benign")
    ap.add_argument("-I", "--ioc", default="misp.iocs", help="fichier IOC MISP (JSONL) pour la famille ioc")
    args = ap.parse_args(argv)

    # Selection des FONCTIONS de config locale (priorite : --profile explicite
    # > $KUNAI_PROFILE > all) : propage au module via var d'env processus.
    if args.profile.strip():
        os.environ["KUNAI_PROFILE"] = args.profile
    if args.no_noise:
        os.environ["KUNAI_NOISE"] = "true"
    if args.ioc:
        os.environ["KUNAI_IOC"] = args.ioc

    if args.files:
        file_list = list(args.files)
    else:
        # defaut : les 2 plus recents .gz/.parquet du registre (events.log exclu).
        reg = Path(REGISTRY_DIR)
        cand = []
        if reg.is_dir():
            for e in sorted(reg.iterdir(), key=lambda p: p.stat().st_mtime):
                n = e.name
                if n != "events.log" and (n.endswith(".gz") or n.endswith(".parquet")):
                    cand.append(e)
        file_list = [str(p) for p in cand[-2:]]

    nf = len(file_list)
    print(f"\033[36m🔍 Compromise detection — {nf} files\033[0m")

    scan_ts = _dt.datetime.now().strftime("%Y%m%d_%H%M%S")

    families = (
        report_families() if args.family == "all" else [args.family]
    )

    for file in file_list:
        if not Path(file).exists():
            print(f"\033[33m⚠ file not found: {file}\033[0m")
            continue
        # integrite .gz (fichier en cours d'ecriture / tronque).
        if Path(file).suffix == ".gz":
            try:
                with gzip.open(file, "rb"):
                    pass
            except (OSError, EOFError, gzip.BadGzipFile):
                print(f"\033[33m⚠ truncated/incomplete file, ignored: {file}\033[0m")
                continue
        # conversion auto gz/jsonl -> parquet (mode par defaut).
        eff = (
            {"file": file, "converted": False}
            if args.no_convert
            else ensure_parquet(file, args.infer_schema, force=args.force_convert, cache_dir=args.cache_dir)
        )
        base = build_base(eff["file"], args.infer_schema)
        badge = ""
        if eff["converted"]:
            badge = f"\033[33m [converted → {eff['file']}]\033[0m"
        elif not args.no_convert and eff["file"] != file:
            badge = f"\033[33m [parquet cache: {eff['file']}]\033[0m"
        print(f"\033[36m┌─ File: {file}{badge} ───────────────────────┐\033[0m")
        for fam in families:
            show_family(base, fam, args.num, args.explore)
        # ecrit le rapport markdown (+ JSON par defaut) dans scanresult<TS>/.
        wrote = write_report(base, file, scan_ts, no_json=args.no_json)
        if args.no_json:
            print(f"\033[36mReport written: {wrote['md']}\033[0m")
        else:
            pq = "\n".join(wrote.get("parquets", []))
            print(f"\033[36mReport written: {wrote['md']}\nJSON: {wrote.get('json')}\nParquet:\n{pq}\033[0m")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())