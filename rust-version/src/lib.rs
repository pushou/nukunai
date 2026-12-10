//! Nukunai Rust : détection de compromission sur les logs EDR kunai.
//! Portage 1:1 du pipeline Python (`kunai_py/`).

pub mod cfg;
pub mod engine;
pub mod load;
pub mod report;
pub mod rules;
