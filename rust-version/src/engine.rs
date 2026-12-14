//! Moteur de détection de compromission (portage Rust du `engine.py`).
//!
//! Lit un LazyFrame `base` (build_base : event_info_name, task_name, task_pid,
//! command_line, main_path, dst_ip, dst_port, data_size, data_entropy, query,
//! response, signal, option, arg2..arg5, …) et applique les 10 familles
//! (execve, file_create, connect, send_data, dns_query, kill, bpf_prog_load,
//! mmap_exec, prctl, ioc) et expose le bilan.

use std::path::Path;

use polars::prelude::*;
use polars::lazy::frame::IntoLazy;

use crate::cfg::Cfg;
use crate::load::*;
use crate::rules::*;

// =====================================================================
// Mode NOISE : miroir de kunai_py/engine.py `noise_off()`. Le defaut (variable
// absente) => bruit actif (noise off = faux). `KUNAI_NOISE=true` (passe par le
// CLI --no-noise) => bruit SUPPRIME (noise off = vrai), ce qui desactive
// l'exception NTP 123 et les allowlists "attenuation de bruit".
// =====================================================================

fn noise_off() -> bool {
    std::env::var("KUNAI_NOISE").map(|v| v == "true").unwrap_or(false)
}

// =====================================================================
// IOC MISP : lecture JSON simple (pas de vrai parser MISP, format "events")
// =====================================================================

/// Lit un fichier MISP (structure `events[].Attribute[]`) et renvoie les
/// lignes (type, value, severity, source). Format tolérant : un tableau d'objets
/// avec `type`/`value`.
fn misp_rows(path: &Path) -> Vec<serde_json::Value> {
    let Ok(content) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut rows: Vec<serde_json::Value> = Vec::new();
    // Format attendu : {"events": [{"Attribute": [{"type":..,"value":..,"severity":..,"source":..}]}]}
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(&content) {
        if let Some(events) = json.get("events").and_then(|v| v.as_array()) {
            for ev in events {
                if let Some(attrs) = ev.get("Attribute").and_then(|v| v.as_array()) {
                    rows.extend(attrs.iter().cloned());
                }
            }
            return rows;
        }
    }
    // Fallback JSONL : un objet {type,value,severity,source} par ligne.
    for line in content.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if v.get("type").is_some() || v.get("value").is_some() {
                rows.push(v);
            }
        }
    }
    rows
}

/// Construit le LazyFrame `ioc` (ioc_type/ioc_value/ioc_severity/ioc_source)
/// à partir du fichier MISP. Vide si le fichier est absent/invalide.
fn misp_ioc_table(path: &Path) -> LazyFrame {
    let schema = Schema::from_iter([
        Field::new(PlSmallStr::from_static("ioc_type"), DataType::String),
        Field::new(PlSmallStr::from_static("ioc_value"), DataType::String),
        Field::new(PlSmallStr::from_static("ioc_severity"), DataType::Int64),
        Field::new(PlSmallStr::from_static("ioc_source"), DataType::String),
    ]);
    let mut types: Vec<String> = Vec::new();
    let mut values: Vec<String> = Vec::new();
    let mut sevs: Vec<i64> = Vec::new();
    let mut sources: Vec<String> = Vec::new();
    if path.exists() {
        for r in misp_rows(path) {
            let t = r.get("type").and_then(|v| v.as_str()).unwrap_or("");
            if matches!(t, "sha256" | "sha1" | "md5" | "ip-dst" | "domain") {
                let v = r.get("value").and_then(|v| v.as_str()).unwrap_or("");
                let sev = r.get("severity").and_then(|v| v.as_i64()).unwrap_or(0);
                let src = r.get("source").and_then(|v| v.as_str()).unwrap_or("");
                types.push(t.to_string());
                values.push(v.to_string());
                sevs.push(sev);
                sources.push(src.to_string());
            }
        }
    }
    if types.is_empty() {
        return DataFrame::empty_with_schema(&schema).lazy();
    }
    let df = DataFrame::new_infer_height(vec![
        str_series("ioc_type", &types).into(),
        str_series("ioc_value", &values).into(),
        Series::new(PlSmallStr::from_static("ioc_severity"), sevs).into(),
        str_series("ioc_source", &sources).into(),
    ])
    .unwrap_or_default();
    df.lazy()
}

/// Series String depuis un Vec<String> (StringChunked + FromIterator).
fn str_series(name: &str, values: &[String]) -> Series {
    let ca: StringChunked = values.iter().map(|s| s.as_str()).collect();
    Series::from(ca).with_name(PlSmallStr::from_str(name))
}

// =====================================================================
// Corrélation DNS -> FQDN (Option A, analyse de flux réseau)
// =====================================================================

/// `dns_fqdn_map(base)` : map (task_pid, resolved_ip) -> fqdn depuis les
/// dns_query (réponse 'ip;ip;...' explosée en une ligne par IP résolue).
pub fn dns_fqdn_map(base: &LazyFrame) -> LazyFrame {
    let schema = Schema::from_iter([
        Field::new(PlSmallStr::from_static("task_pid"), DataType::Int64),
        Field::new(PlSmallStr::from_static("resolved_ip"), DataType::String),
        Field::new(PlSmallStr::from_static("fqdn"), DataType::String),
    ]);
    if !schema_has_col(base, "response") {
        return DataFrame::empty_with_schema(&schema).lazy();
    }
    let dns = base
        .clone()
        .filter(col("event_info_name").eq(lit("dns_query")))
        .filter(col("response").is_not_null())
        .cols_keep(&["task_pid", "query", "response"])
        .collect();
    let Ok(dns) = dns else {
        return DataFrame::empty_with_schema(&schema).lazy();
    };
    let pids: Vec<i64> = dns
        .column("task_pid")
        .ok()
        .and_then(|c| c.i64().ok().map(|s| s.iter().flatten().collect::<Vec<i64>>()))
        .unwrap_or_default();
    let queries: Vec<String> = dns
        .column("query")
        .ok()
        .and_then(|c| c.str().ok().map(|s| s.iter().flatten().map(String::from).collect::<Vec<String>>()))
        .unwrap_or_default();
    let responses: Vec<String> = dns
        .column("response")
        .ok()
        .and_then(|c| c.str().ok().map(|s| s.iter().flatten().map(String::from).collect::<Vec<String>>()))
        .unwrap_or_default();
    let mut task_pid: Vec<i64> = Vec::new();
    let mut resolved_ip: Vec<String> = Vec::new();
    let mut fqdn: Vec<String> = Vec::new();
    for ((pid, q), resp) in pids.iter().zip(queries.iter()).zip(responses.iter()) {
        for ip in resp.split(';') {
            let ip = ip.trim();
            if !ip.is_empty() {
                task_pid.push(*pid);
                resolved_ip.push(ip.to_string());
                fqdn.push(q.to_string());
            }
        }
    }
    if task_pid.is_empty() {
        return DataFrame::empty_with_schema(&schema).lazy();
    }
    let df = DataFrame::new_infer_height(vec![
        Series::new(PlSmallStr::from_static("task_pid"), task_pid).into(),
        str_series("resolved_ip", &resolved_ip).into(),
        str_series("fqdn", &fqdn).into(),
    ])
    .unwrap_or_default();
    df.lazy()
}

/// `annotate_fqdn(df, dmap)` : annote un frame réseau (expose déjà task_pid et
/// dst_ip) d'une colonne `fqdn` = domaine résolu (corrélation DNS -> connect),
/// "" si inconnu. Le fqdn est un CONTEXTE de rapport (l'egress décide par IP/port).
pub fn annotate_fqdn(df: &DataFrame, dmap: LazyFrame) -> DataFrame {
    let joined = df
        .clone()
        .lazy()
        .join(
            dmap,
            vec![col("task_pid"), col("dst_ip")],
            vec![col("task_pid"), col("resolved_ip")],
            JoinArgs::new(JoinType::Left),
        )
        .with_column(
            when(col("fqdn").is_null())
                .then(lit(""))
                .otherwise(col("fqdn"))
                .alias("fqdn"),
        )
        .collect();
    joined.unwrap_or_else(|_| df.clone())
}

/// Vrai si la colonne `name` existe dans le schéma du LazyFrame.
fn schema_has_col(lf: &LazyFrame, name: &str) -> bool {
    lf.clone().collect_schema().map(|s| s.contains(name)).unwrap_or(false)
}

/// Vrai si la colonne est un Struct dans le schéma.
fn schema_has_struct(lf: &LazyFrame, name: &str) -> bool {
    lf.clone()
        .collect_schema()
        .map(|s| matches!(s.get(name), Some(DataType::Struct(_))))
        .unwrap_or(false)
}

/// Unnest conditionnel d'une colonne struct (séparateur `_`), via unnestif.
fn maybe_unnest(lf: LazyFrame, name: &str) -> LazyFrame {
    if schema_has_struct(&lf, name) {
        unnestif(lf, name)
    } else {
        lf
    }
}

/// Équivalent du `.pipe(cols_keep, [...])` Python : chaînable sur LazyFrame.
trait LazyFrameExt {
    fn cols_keep(self, cols: &[&str]) -> LazyFrame;
}

impl LazyFrameExt for LazyFrame {
    fn cols_keep(self, cols: &[&str]) -> LazyFrame {
        cols_keep(self, cols)
    }
}

// =====================================================================
// FAMILLE execve : exécution suspecte
// =====================================================================

pub fn detect_execve(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_shell = r_execve_shell_tool();
    let c_revsh = r_execve_reverse_shell();
    let c_dl = r_execve_download_exec();
    let c_obf = r_execve_obfuscated();
    let c_tool = r_execve_offensive_tool();
    let c_tmp = r_execve_from_tmp();
    let is_build = is_in_df("task_name", &cfg.allowlist_build_procs);
    // chaîne INITRAMFS (mkinitramfs/dracut) : signal basé UNIQUEMENT sur le
    // chemin de staging /var/tmp/mkinitramfs_* (jamais de persistance malveillante).
    let is_initramfs = contains_any("command_line", &cfg.allowlist_initramfs_paths);
    let c_build_ok = is_build.or(is_initramfs);
    // vrai "dropper" : exécution depuis /tmp par un process NI build NI initramfs.
    let c_tmp_real = c_tmp.and(c_build_ok.not());
    if !has_events(base, "execve") {
        return empty_like(base);
    }

    let evidence = when(c_revsh)
        .then(lit("reverse_shell"))
        .when(c_shell)
        .then(lit("reverse_shell"))
        .when(c_dl)
        .then(lit("download_and_execute"))
        .when(c_obf)
        .then(lit("obfuscated_exec"))
        .when(c_tool)
        .then(lit("offensive_tool"))
        .when(c_tmp_real)
        .then(lit("exec_from_tmp"))
        .otherwise(lit("none"))
        .alias("evidence");

    let lf = maybe_unnest(
        base.clone()
            .filter(col("event_info_name").eq(lit("execve")))
            .filter(not_legit(cfg)),
        "exe",
    );
    lf.select([
        col("utc_time"),
        col("task_name"),
        col("task_pid"),
        col("command_line"),
    ])
    .with_column(evidence)
    .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE file_create : persistance / drop
// =====================================================================

/// `_exec_paths(base)` : chemins réellement exécutés : mmap_exec.mapped_path non
/// nuls + premier mot de command_line execve sous /tmp|/dev/shm|/var/tmp.
fn exec_paths(base: &LazyFrame) -> Vec<String> {
    let mut mmap: Vec<String> = Vec::new();
    let cols: Vec<String> = base
        .clone()
        .collect_schema()
        .map(|s| s.iter_names().map(|n| n.to_string()).collect::<Vec<_>>())
        .unwrap_or_default();
    if cols.iter().any(|c| c == "mapped") || cols.iter().any(|c| c == "mapped_file") {
        let mm = maybe_unnest(
            maybe_unnest(
                base.clone().filter(col("event_info_name").eq(lit("mmap_exec"))),
                "mapped",
            ),
            "exe",
        );
        let mm = normalize_mapped(mm);
        if schema_has_col(&mm, "mapped_path") {
            let got = mm
                .filter(col("mapped_path").is_not_null())
                .cols_keep(&["mapped_path"])
                .unique(None, UniqueKeepStrategy::Any)
                .collect();
            if let Ok(df) = got {
                if let Some(s) = df.column("mapped_path").ok() {
                    if let Ok(strs) = s.str() {
                        mmap = strs.iter().flatten().map(String::from).collect();
                    }
                }
            }
        }
    }
    let mut cfgs: Vec<String> = Vec::new();
    if cols.iter().any(|c| c == "command_line") {
        let lf = maybe_unnest(
            base.clone().filter(col("event_info_name").eq(lit("execve"))),
            "exe",
        );
        let lf = lf
            .filter(col("command_line").is_not_null())
            .cols_keep(&["command_line"])
            .collect()
            .unwrap_or_default();
        if let Some(s) = lf.column("command_line").ok() {
            if let Ok(strs) = s.str() {
                cfgs = strs.iter().flatten().map(String::from).collect();
            }
        }
    }
    let mut tmp: Vec<String> = Vec::new();
    for x in &cfgs {
        if x.is_empty() {
            continue;
        }
        let f = x.split(' ').next().unwrap_or("");
        if f.starts_with("/tmp/") || f.starts_with("/dev/shm/") || f.starts_with("/var/tmp/") {
            tmp.push(f.to_string());
        }
    }
    // déduplique en conservant l'ordre.
    let mut seen = std::collections::HashSet::new();
    let mut out: Vec<String> = Vec::new();
    for x in mmap.into_iter().chain(tmp) {
        if seen.insert(x.clone()) {
            out.push(x);
        }
    }
    out
}

pub fn detect_file_create(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_persist = col("main_path").str().contains(
        lit(r"(?:/etc/cron\.|/var/spool/cron|/etc/systemd/system/|/etc/rc\.d/|/root/\.|/home/[^/]+/\.ssh/|/usr/local/bin/|/usr/bin/[^ ]+\.old)"),
        true,
    );
    let c_tmpdl = col("main_path").str().contains(
        lit(r"(?:/tmp/|/dev/shm/)[^ ]*(?:\.sh|\.py|\.pl|\.elf|\.so|\.bin|\.out|\.jar|\.tar|\.gz|\.zip)\b"),
        true,
    );
    let c_tmpdir = col("main_path").str().contains(
        lit(r"(?:/tmp/|/var/tmp/|/dev/shm/|/run/shm/|/dev/mqueue/)"),
        true,
    );
    // zone scratch build/toolchain LÉGITIME (~/.rustup, ~/.cargo, /tmp/cargo-*…) :
    // écritures des threads codegen rustc et de l'extraction rustup.
    let build_prefixes: Vec<String> =
        ["opt cgu", "lto cgu", "coordinator", "rustc_backtrace"]
            .iter()
            .map(|s| s.to_string())
            .collect();
    let is_build = is_in_df("task_name", &cfg.allowlist_build_procs).or(starts_with_any(
        "task_name",
        &build_prefixes,
    ));
    let build_path = starts_with_any("main_path", &cfg.allowlist_build_paths);
    let benign_zone = build_path;
    // tmp_dropper = dépôt d'un ARTEFACT EXÉCUTABLE en zone temporaire, sauf si
    // l'écrivain est la chaîne build. tmp_write = toute autre écriture /tmp.
    let c_tmpdl_real = c_tmpdl.and((benign_zone.clone().and(is_build.clone())).not());
    let c_tmpdir_real = c_tmpdir.and(benign_zone.not());
    let is_webshell_file = r_filecreate_webshell();
    let c_hidden_tmp = r_filecreate_hidden_tmp();
    if !has_events(base, "file_create") {
        return empty_like(base);
    }

    // ---- corrélation drop-and-run ----
    // un fichier déposé en zone temporaire n'est suspect QUE s'il est réellement
    // exécuté : mmapped (mmap_exec.mapped_path) ou lancé comme script/interpreteur
    // (premier mot de command_line sous /tmp|/dev/shm|/var/tmp).
    let exec_paths_list = exec_paths(base);
    let c_exec = is_in_df("main_path", &exec_paths_list);

    let evidence = when(is_webshell_file)
        .then(lit("webshell_drop"))
        .when(c_persist)
        .then(lit("persistence_path"))
        .when(c_tmpdl_real.clone().and(c_exec.clone()))
        .then(lit("tmp_dropper"))
        .when(c_tmpdir_real.clone().and(c_exec.clone()))
        .then(lit("tmp_write"))
        .when(c_hidden_tmp.clone().and(c_exec))
        .then(lit("hidden_tmp"))
        .otherwise(lit("none"))
        .alias("evidence");

    let lf = maybe_unnest(
        base.clone()
            .filter(col("event_info_name").eq(lit("file_create")))
            .filter(not_legit(cfg)),
        "exe",
    );
    lf.select([
        col("utc_time"),
        col("task_name"),
        col("task_pid"),
        col("main_path"),
    ])
    .with_column(evidence)
    .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE connect : egress sortant suspect
// =====================================================================

pub fn detect_connect(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_lbl_public = r_connect_public_egress();
    // FIX bug kunai : dst_public=true à tort pour les RFC1918 mappées ::ffff:.
    let c_private = is_private_dst();
    let c_wildcard = is_wildcard_dst();
    let c_public = c_lbl_public.and(c_private.not()).and(c_wildcard.not());
    let c_port = r_connect_unusual_port();
    // réputation de FLUX de la destination.
    let c_reput_net = starts_with_any("dst_ip", &cfg.allowlist_public_networks);
    let c_reput_port = is_in_df_u16("dst_port", &cfg.allowlist_egress_ports);
    // EXCEPTION NTP (port 123, UDP) : seulement en mode --no-noise (le pool NTP
    // public change d'IP, synchro système bénigne).
    let c_ntp_port = is_in_df_u16("dst_port", &[123]);
    let c_ntp_benign = c_ntp_port.and(lit(noise_off()));
    let c_reput = (c_reput_net.and(c_reput_port)).or(c_ntp_benign);
    let c_egress_susp = c_public.and(c_reput.not());
    if !has_events(base, "connect") {
        return empty_like(base);
    }

    let dmap = dns_fqdn_map(base);

    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("connect")));
    for c in ["exe", "socket", "src", "dst"] {
        lf = maybe_unnest(lf, c);
    }
    // cols_keep (miroir Python) : les formats kunai n'exposent pas toutes les
    // colonnes (pas de `src` sur les échantillons ngsoti, par ex.) ; un `select`
    // à liste fixe fait échouer le collect, que `unwrap_or_default()` masquerait
    // en compteur 0.
    let lf = lf
        .filter(col("dst_ip").is_not_null())
        // dst_port 0 = events de préparation socket/RAW (résolution, bind via fd)
        // sans connexion sortante réelle : bruit systématique.
        .filter(col("dst_port").neq(lit(0_i64)));
    let df = cols_keep(
        lf,
        &[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "src_ip",
            "dst_ip",
            "dst_port",
            "dst_public",
        ],
    )
    .collect();
    let mut df = match df {
        Ok(d) => d,
        Err(_) => return empty_like(base),
    };
    df = annotate_fqdn(&df, dmap);
    let evidence = when(c_egress_susp)
        .then(lit("public_egress"))
        .when(c_port)
        .then(lit("unusual_port"))
        .otherwise(lit("none"))
        .alias("evidence");
    df.lazy()
        .with_column(evidence)
        .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE send_data : exfiltration
// =====================================================================

pub fn detect_send_data(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_lbl_public = r_connect_public_egress();
    let c_private = is_private_dst();
    let c_wildcard = is_wildcard_dst();

    let c_public = c_lbl_public.and(c_private.not()).and(c_wildcard.not());
    let c_big = r_senddata_large();
    let c_hi = r_senddata_high_entropy();
    let c_reput_net = starts_with_any("dst_ip", &cfg.allowlist_public_networks);
    let c_reput_port = is_in_df_u16("dst_port", &cfg.allowlist_egress_ports);
    let c_ntp_port = is_in_df_u16("dst_port", &[123]);
    let c_ntp_benign = c_ntp_port.and(lit(noise_off()));
    let c_reput = (c_reput_net.and(c_reput_port)).or(c_ntp_benign);
    let c_egress_susp = c_public.and(c_reput.not());
    // SUSPECT high_entropy / large_data = envoi vers l'extérieur NON réputationnel.
    let c_hi_susp = c_hi.and(c_egress_susp.clone());
    let c_big_susp = c_big.and(c_egress_susp.clone());
    if !has_events(base, "send_data") {
        return empty_like(base);
    }

    let dmap = dns_fqdn_map(base);

    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("send_data")));
    for c in ["exe", "src", "dst"] {
        lf = maybe_unnest(lf, c);
    }
    // cols_keep : `src` est absent de plusieurs formats kunai (échantillons
    // ngsoti) ; un select à liste fixe fait échouer le collect (compteur 0).
    let lf = lf.filter(col("dst_ip").is_not_null());
    let df = cols_keep(
        lf,
        &[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "src_ip",
            "dst_ip",
            "dst_port",
            "data_size",
            "data_entropy",
            "dst_public",
        ],
    )
    .collect();
    let mut df = match df {
        Ok(d) => d,
        Err(_) => return empty_like(base),
    };
    df = annotate_fqdn(&df, dmap);
    let evidence = when(c_egress_susp)
        .then(lit("public_egress"))
        .when(c_big_susp)
        .then(lit("large_data"))
        .when(c_hi_susp)
        .then(lit("high_entropy"))
        .otherwise(lit("none"))
        .alias("evidence");
    df.lazy()
        .with_column(evidence)
        .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE dns_query : recon / tunneling
// =====================================================================

pub fn detect_dns_query(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_tld = r_dns_suspicious_tld();
    let c_long = r_dns_long_query();
    let c_nondns = is_in_df("dns_server_ip", &cfg.dns_ips).not();
    // requêtes DNS bénignes (contexte LOCAL, profil) : noms de services internes
    // résolus par Kibana/libuv via le resolver docker 127.0.0.11 ; reverse-DNS.
    // ONLY in --no-noise mode.
    let c_benign_nn = (contains_any("query", &cfg.allowlist_dns_queries).or(r_dns_reverse()))
        .and(lit(noise_off()));
    let c_tld_s = c_tld.and(c_benign_nn.clone().not());
    let c_long_s = c_long.and(c_benign_nn.clone().not());
    let c_nondns_s = c_nondns.and(c_benign_nn.not());
    if !has_events(base, "dns_query") {
        return empty_like(base);
    }

    let evidence = when(c_long_s)
        .then(lit("suspicious_length"))
        .when(c_nondns_s)
        .then(lit("non_standard_dns_server"))
        .when(c_tld_s)
        .then(lit("suspicious_tld"))
        .otherwise(lit("none"))
        .alias("evidence");

    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("dns_query")));
    for c in ["exe", "src", "dns_server"] {
        lf = maybe_unnest(lf, c);
    }
    // cols_keep (miroir Python) : `response`/`dns_server` sont absents de
    // certains formats ; un select fixe ferait échouer le plan.
    cols_keep(
        lf.filter(col("query").is_not_null()),
        &[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "query",
            "response",
            "dns_server_ip",
        ],
    )
    .with_column(evidence)
    .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE kill : disruption / évasion
// =====================================================================

pub fn detect_kill(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_target = r_kill_critical_target();
    let c_hard = r_kill_hard_signal();
    let c_benign_sig = is_in_df("signal", &cfg.benign_signals);
    let c_crit_susp = c_target.and(c_benign_sig.clone().not());
    let c_hard_susp = c_hard.and(c_benign_sig.clone().not());
    if !has_events(base, "kill") {
        return empty_like(base);
    }

    let evidence = when(c_crit_susp)
        .then(lit("kill_critical"))
        .when(c_hard_susp)
        .then(lit("SIGKILL_hard"))
        .otherwise(lit("none"))
        .alias("evidence");

    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("kill")));
    for c in ["exe", "target", "target_exe", "target_task"] {
        lf = maybe_unnest(lf, c);
    }
    lf.filter(col("target_task_name").is_not_null())
        // ne garde que les signaux de termination/destruction (pas les signaux
        // runtime bénins SIGURG/SIGCHLD) : court-circuite le bruit docker.
        .filter(c_benign_sig.not())
        .filter(not_legit(cfg))
        .cols_keep(&[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "target_task_name",
            "target_task_pid",
            "signal",
        ])
        .with_column(evidence)
        .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE bpf_prog_load : rootkit / contournement EDR
// =====================================================================

pub fn detect_bpf(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    if !has_events(base, "bpf_prog_load") {
        return empty_like(base);
    }
    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("bpf_prog_load")))
        .filter(not_legit(cfg));
    for c in ["exe", "prog_type"] {
        lf = maybe_unnest(lf, c);
    }
    lf.cols_keep(&[
        "utc_time",
        "task_name",
        "task_pid",
        "command_line",
        "ksym",
        "prog_type_name",
        "tag",
    ])
    .with_column(lit("bpf_by_non_system").alias("evidence"))
}

// =====================================================================
// FAMILLE mmap_exec : injection / drop-and-run
// =====================================================================

pub fn detect_mmap_exec(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_mapped = r_mmapexec_from_tmp();
    // rustc/cc chargent légitimement leurs .so proc-macro depuis /tmp/cargo-* :
    // artefact de build, pas une injection.
    let is_build = is_in_df("task_name", &cfg.allowlist_build_procs);
    let build_path = starts_with_any("mapped_path", &cfg.allowlist_build_paths);
    let benign_mmap = is_build.and(build_path);
    let c_susp = c_mapped.and(benign_mmap.not());
    if !has_events(base, "mmap_exec") {
        return empty_like(base);
    }

    let evidence = when(c_susp)
        .then(lit("mmap_exec_suspicious"))
        .otherwise(lit("none"))
        .alias("evidence");

    let mut lf = base
        .clone()
        .filter(col("event_info_name").eq(lit("mmap_exec")));
    lf = maybe_unnest(lf, "exe");
    lf = maybe_unnest(lf, "mapped");
    lf = normalize_mapped(lf);
    lf.filter(col("mapped_path").is_not_null())
        .cols_keep(&[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "mapped_path",
        ])
        .with_column(evidence)
        .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE prctl : évasion (dumpable / seccomp)
// =====================================================================

pub fn detect_prctl(cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let c_dump = r_prctl_dumpable();
    if !has_events(base, "prctl") {
        return empty_like(base);
    }

    let evidence = when(c_dump)
        .then(lit("dumpable_change"))
        .otherwise(lit("none"))
        .alias("evidence");

    base.clone()
        .filter(col("event_info_name").eq(lit("prctl")))
        .filter(not_legit(cfg))
        .cols_keep(&[
            "utc_time",
            "task_name",
            "task_pid",
            "command_line",
            "option",
            "arg2",
            "arg3",
            "arg4",
            "arg5",
        ])
        .with_column(evidence)
        .filter(col("evidence").neq(lit("none")))
}

// =====================================================================
// FAMILLE ioc : match MISP (hash / IP / domaine)
// =====================================================================

/// `cfg` n'est pas consomme : comme cote Python, la famille ioc ne depende
/// que du feed externe ($KUNAI_IOC), pas du contexte local. La signature est
/// gardee identique aux autres familles pour la table de dispatch.
pub fn detect_ioc(_cfg: &Cfg, base: &LazyFrame) -> LazyFrame {
    let ioc_path = std::env::var("KUNAI_IOC").unwrap_or_default();
    let ioc_path = if ioc_path.is_empty() {
        std::path::PathBuf::from("misp.iocs")
    } else {
        std::path::PathBuf::from(ioc_path)
    };
    let itab = misp_ioc_table(&ioc_path);

    let mut all_parts: Vec<LazyFrame> = Vec::new();

    // ---- HASH : execve + file_create (exe_*) et mmap_exec (mapped_*) ----
    let mut exec_frame = base
        .clone()
        .filter(
            col("event_info_name")
                .is_in(lit(Series::new(PlSmallStr::EMPTY, ["execve", "file_create"])).implode(true), false),
        );
    exec_frame = maybe_unnest(exec_frame, "exe");
    let exec_frame = cols_keep(
        exec_frame,
        &["utc_time", "task_name", "task_pid", "command_line", "exe_sha256", "exe_sha1", "exe_md5"],
    );
    let mut mmap_frame = base
        .clone()
        .filter(col("event_info_name").eq(lit("mmap_exec")));
    mmap_frame = maybe_unnest(mmap_frame, "exe");
    mmap_frame = maybe_unnest(mmap_frame, "mapped");
    mmap_frame = normalize_mapped(mmap_frame);
    let mmap_frame = cols_keep(
        mmap_frame,
        &["utc_time", "task_name", "task_pid", "command_line", "mapped_sha256", "mapped_sha1", "mapped_md5"],
    );

    for (mut frame, col256, col1, colmd5) in [
        (exec_frame.clone(), "exe_sha256", "exe_sha1", "exe_md5"),
        (mmap_frame, "mapped_sha256", "mapped_sha1", "mapped_md5"),
    ] {
        let fcols: Vec<String> = frame
            .collect_schema()
            .map(|s| s.iter_names().map(|n| n.to_string()).collect::<Vec<_>>())
            .unwrap_or_default();
        let mut parts: Vec<LazyFrame> = Vec::new();
        for (t, c) in [("sha256", col256), ("sha1", col1), ("md5", colmd5)] {
            if !fcols.iter().any(|x| x == c) {
                continue;
            }
            let lookup = itab.clone().filter(col("ioc_type").eq(lit(t)));
            let joined = frame
                .clone()
                .join(
                    lookup,
                    vec![col(c)],
                    vec![col("ioc_value")],
                    JoinArgs::default(),
                )
                .with_column(col(c).alias("ioc_value"));
            parts.push(keep_common(joined));
        }
        match parts.len() {
            1 => all_parts.push(parts.remove(0)),
            n if n > 1 => all_parts.push(concat_lf_diagonal(parts, UnionArgs::default())
                .unwrap_or_else(|e| {
                    eprintln!("concat_lf_diagonal: {e}");
                    empty_like(base)
                })),
            _ => {}
        }
    }

    // ---- IP : dst_ip d'un connect / send_data (type ip-dst) ----
    let mut ip_frame = base
        .clone()
        .filter(
            col("event_info_name")
                .is_in(lit(Series::new(PlSmallStr::EMPTY, ["connect", "send_data"])).implode(true), false),
        );
    ip_frame = maybe_unnest(ip_frame, "dst");
    let ip_frame = cols_keep(
        ip_frame,
        &["utc_time", "task_name", "task_pid", "command_line", "dst_ip"],
    );
    let ip_has_col = schema_has_col(&ip_frame, "dst_ip");
    let itab_types: Vec<String> = itab
        .clone()
        .select([col("ioc_type")])
        .collect()
        .map(|df| {
            df.column("ioc_type")
                .ok()
                .and_then(|s| s.str().ok().map(|st| st.iter().flatten().map(String::from).collect::<Vec<_>>()))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    if ip_has_col && itab_types.iter().any(|x| x == "ip-dst") {
        let lookup = itab.clone().filter(col("ioc_type").eq(lit("ip-dst")));
        let joined = ip_frame
            .join(lookup, vec![col("dst_ip")], vec![col("ioc_value")], JoinArgs::default())
            .with_column(col("dst_ip").alias("ioc_value"));
        all_parts.push(keep_common(joined));
    }

    // ---- DOMAIN : query d'un dns_query (type domain) ----
    let dns_frame = cols_keep(
        base.clone().filter(col("event_info_name").eq(lit("dns_query"))),
        &["utc_time", "task_name", "task_pid", "command_line", "query"],
    );
    let dns_has_col = schema_has_col(&dns_frame, "query");
    if dns_has_col && itab_types.iter().any(|x| x == "domain") {
        let lookup = itab.filter(col("ioc_type").eq(lit("domain")));
        let joined = dns_frame
            .join(lookup, vec![col("query")], vec![col("ioc_value")], JoinArgs::default())
            .with_column(col("query").alias("ioc_value"));
        all_parts.push(keep_common(joined));
    }

    if all_parts.is_empty() {
        return empty_like(base);
    }

    let union = if all_parts.len() == 1 {
        all_parts.remove(0)
    } else {
        concat_lf_diagonal(all_parts, UnionArgs::default()).unwrap_or_else(|e| {
            eprintln!("concat_lf_diagonal: {e}");
            empty_like(base)
        })
    };
    union.with_column(lit("misp_ioc").alias("evidence"))
}

/// Colonnes communes du rapport IOC (issues de `detect_ioc`).
const COMMON_COLS: [&str; 8] = [
    "utc_time",
    "task_name",
    "task_pid",
    "command_line",
    "ioc_type",
    "ioc_value",
    "ioc_severity",
    "ioc_source",
];

/// `cols_keep` sur les colonnes communes IOC (remplace `.pipe(cols_keep2(..))`).
fn keep_common(lf: LazyFrame) -> LazyFrame {
    cols_keep(lf, &COMMON_COLS)
}

// =====================================================================
// Dispatch familles
// =====================================================================

/// `report_families()` : liste canonique (ordonnée) des familles de détection.
pub fn report_families() -> Vec<&'static str> {
    vec![
        "execve",
        "file_create",
        "connect",
        "send_data",
        "dns_query",
        "kill",
        "bpf_prog_load",
        "mmap_exec",
        "prctl",
        "ioc",
    ]
}

/// Familles connues du dispatch : `report_families()` en est la liste, et
/// l'unique liste. `famille_connue` sert au scan pour traiter une famille
/// inconnue comme le fait le `.nu` : un ARRET FATAL, pas un compteur à 0.
pub fn famille_connue(family: &str) -> bool {
    report_families().iter().any(|f| *f == family)
}

/// Le message du `.nu` (`show_family`, kunai_detect_compromise.nu:939) est
/// `unknown family: (<family>)`. Le port garde les mots exacts ; les
/// parentheses du `.nu` sont une interpolation nushell, pas une donnee.
/// Une seule source pour ce texte : le scan (main.rs) et le dispatch (ici)
/// doivent ecrire la meme ligne, l'un ne peut pas diverger de l'autre.
pub fn message_famille_inconnue(family: &str) -> String {
    format!("unknown family: {family}")
}

/// Meme message, sous forme d'erreur polars pour les appelants qui propagent.
pub fn erreur_famille_inconnue(family: &str) -> PolarsError {
    PolarsError::ComputeError(message_famille_inconnue(family).into())
}

/// Construit le LazyFrame de détection d'une famille (sans collecter).
///
/// Une famille inconnue est une ERREUR, pas un `panic!` : le `.nu` meurt via
/// `error make` (code 1), tandis qu'un `panic!` rougit le terminal d'un
/// backtrace et sort en code 101. Un plantage d'interpretation ne doit jamais
/// ressembler a un plantage d'implementation.
fn family_lazy(cfg: &Cfg, base: &LazyFrame, family: &str) -> PolarsResult<LazyFrame> {
    match family {
        "execve" => Ok(detect_execve(cfg, base)),
        "file_create" => Ok(detect_file_create(cfg, base)),
        "connect" => Ok(detect_connect(cfg, base)),
        "send_data" => Ok(detect_send_data(cfg, base)),
        "dns_query" => Ok(detect_dns_query(cfg, base)),
        "kill" => Ok(detect_kill(cfg, base)),
        "bpf_prog_load" => Ok(detect_bpf(cfg, base)),
        "mmap_exec" => Ok(detect_mmap_exec(cfg, base)),
        "prctl" => Ok(detect_prctl(cfg, base)),
        "ioc" => Ok(detect_ioc(cfg, base)),
        _ => Err(erreur_famille_inconnue(family)),
    }
}

/// Variante STRICTE : remonte l'erreur de `collect` au lieu de l'avaler.
/// Le test de convergence l'utilise, pour qu'un plantage de pipeline ne
/// puisse jamais etre confondu avec une absence de detection.
pub fn detect_family_result(
    cfg: &Cfg,
    base: &LazyFrame,
    family: &str,
) -> PolarsResult<DataFrame> {
    family_lazy(cfg, base, family)?.collect()
}

/// `detect_family(base, family)` : détecte une famille et collecte.
///
/// En cas d'échec du `collect`, on renvoie un frame vide MAIS on trace
/// l'erreur sur stderr : Python (`detect_family`) remonte l'exception, donc
/// un `unwrap_or_default()` silencieux ferait passer un plantage de pipeline
/// pour un compteur `0` (faux négatif). Le trace rend l'écart visible.
pub fn detect_family(cfg: &Cfg, base: &LazyFrame, family: &str) -> DataFrame {
    match detect_family_result(cfg, base, family) {
        Ok(df) => df,
        Err(e) => {
            eprintln!("alerte: echec du collect pour la famille {family}: {e}");
            DataFrame::empty()
        }
    }
}
