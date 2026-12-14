//! Outil de validation croisee : vide la config resolue cote Rust en JSON, pour
//! comparaison element par element avec la config resolue cote Python.
//!
//!   cargo run --release --quiet --example dump_cfg -- 'profils;separes;par;point-virgule'
//!
//! Une entree vide = aucun `--profile` (comportement `all`). L'ordre et la
//! multiplicite des valeurs sont conserves tels que produits par `load_cfg`.

use nukunai_rust::cfg;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut profiles = vec![String::new()]; // profil par defaut
    if let Some(first) = args.first() {
        profiles = first.split(';').map(|s| s.to_string()).collect();
    }

    let mut out = String::from("{\n");
    for (i, prof) in profiles.iter().enumerate() {
        let sel = if prof.is_empty() { None } else { Some(prof.as_str()) };
        let c = cfg::load_cfg(sel);
        out.push_str(&format!("  {}: {{\n", serde_json::to_string(prof).unwrap()));
        let rows: [(&str, Vec<String>); 12] = [
            ("legit_agents", c.legit_agents.clone()),
            ("benign_utilities", c.benign_utilities.clone()),
            ("dns_ips", c.dns_ips.clone()),
            ("allowlist_public_networks", c.allowlist_public_networks.clone()),
            (
                "allowlist_egress_ports",
                c.allowlist_egress_ports.iter().map(|p| p.to_string()).collect(),
            ),
            ("allowlist_egress_procs", c.allowlist_egress_procs.clone()),
            ("allowlist_egress_paths", c.allowlist_egress_paths.clone()),
            ("allowlist_dns_queries", c.allowlist_dns_queries.clone()),
            ("allowlist_build_procs", c.allowlist_build_procs.clone()),
            ("allowlist_build_paths", c.allowlist_build_paths.clone()),
            ("benign_signals", c.benign_signals.clone()),
            ("allowlist_initramfs_paths", c.allowlist_initramfs_paths.clone()),
        ];
        for (j, (k, v)) in rows.iter().enumerate() {
            out.push_str(&format!(
                "    {}: {}{}",
                serde_json::to_string(k).unwrap(),
                serde_json::to_string(v).unwrap(),
                if j + 1 < rows.len() { "," } else { "" }
            ));
            out.push('\n');
        }
        out.push_str(&format!("  }}{}", if i + 1 < profiles.len() { "," } else { "" }));
        out.push('\n');
    }
    out.push_str("}\n");
    print!("{out}");
}
