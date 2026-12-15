//! Chargeur de preuves : resout une SOURCE ou une FIXTURE du `manifeste des
//! preuves` et verifie ses octets AVANT de les confier a un test.
//!
//! POURQUOI CE MODULE EXISTE
//! -------------------------
//! `cli_test.rs`, `report_test.rs` et `report_truth_test.rs` lisaient jusqu'ici
//! `repo_root().join("events.log.parquet")`, un chemin code en dur. Ce fichier
//! est exclu par `.gitignore` (`*.parquet`) : il n'existe PAS sur un clone
//! propre, et le test « passait » en appelant `std::process::exit(0)` (un succes
//! sans assertion). Le contrat `preuve_manifest.tsv` declare lui la source, par
//! sa cle, sa taille et son sha256, et nomme un miroir compressé versionné. Ce
//! module est le seul chemin par lequel un test d'integration a le droit
//! d'obtenir un objet de preuve :
//!
//!   1. il ouvre le manifeste et retrouve la ligne `source` ou `fixture` de
//!      l'identite demandee ;
//!   2. il exige que le fichier annonce existe, ait la taille annoncee et le
//!      sha256 annonce (sinon : echec en francais, nom de la colonne et valeurs) ;
//!   3. pour une source compressee, il decomprime et verifie le sha256 du
//!      `contenu` annonce (les octets reellement charges par le moteur) ;
//!   4. il materialise ces octets dans un repertoire temporaire et rend le
//!      chemin, pret pour `load_base`.
//!
//! AUCUN repli silencieux : une entree absente ou dont les octets ne collent pas
//! au contrat fait ECHOUER le test, avec le grief ecrit en francais.
//!
//! LA CHAINE `"rust-version/tests/preuve_manifest.tsv"` est ecrite en dur dans
//! la constante `MANIFESTE_CHEMIN` : c'est le fait litteral que le generateur et
//! le verificateur mesurent pour accorder (ou retirer) les roles `cli`,
//! `report`, `truth` aux lignes `source`. Le role n'est accorde a un test que si
//! ce test peut LIRE le contrat, ce qui exige deux faits : la citation litterale
//! (cette constante) ET l'inclusion du module (`mod preuve;` dans le binaire de
//! test). Sans l'un ou l'autre, le role est RETIRE, pas affirme.
//!
//! LAYOUT CANONIQUE : `rust-version/tests/preuve/mod.rs`. C'est ce chemin que
//! le contrat nomme dans son commentaire `# consomme :` et que le verificateur
//! exige versionne par git : un chargeur non versionne rend le contrat
//! inverifiable sur un clone propre.

// Chaque binaire de test n'emploie qu'une partie de ce module commun (cli_test
// n'a que faire de `cles_parquet`, report_truth_test de `toutes_cles`). Un
// avertissement `dead_code` signalerait donc un item que le CRATE ne consomme
// pas, pas un item que le depot ne consomme pas : tous sont appeles par au
// moins un test, et `test_manifeste_contredit.py` exerce les chemins d'echec.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};

/// Chemin du contrat, relatif a la racine du depot. LITTERAL : c'est la mention
/// que l'analyse du code source des tests recherche pour decider si un test
/// charge reellement une entree du manifeste.
pub const MANIFESTE_CHEMIN: &str = "rust-version/tests/preuve_manifest.tsv";

/// Chemin de CE module, relatif au depot. LITTERAL, lui aussi : le contrat le
/// nomme dans son en-tete `# consomme :`, et le verificateur exige qu'il soit
/// versionne. Un test qui inclut le module herite de sa citation du contrat.
pub const MODULE_CHEMIN: &str = "rust-version/tests/preuve/mod.rs";

/// En-tete attendu du contrat, dans cet ordre. Le chargeur resout une colonne
/// par son NOM : un en-tete renomme rendrait le contrat chargeable mais mal
/// interprete.
pub const ENTETES: [&str; 10] = [
    "type", "cle", "fichier", "format", "octets", "sha256", "contenu", "suivi", "roles", "source",
];

/// Racine du depot parent (le crate est dans `rust-version/`).
pub fn racine_depot() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("rust-version est fils du depot")
        .to_path_buf()
}

/// Une ligne `source` du manifeste, telle qu'elle est declaree.
#[derive(Debug, Clone)]
pub struct Source {
    pub cle: String,
    pub fichier: String,
    pub format: String,
    pub octets: usize,
    pub sha256: String,
    pub contenu: String,
    pub suivi: String,
    pub roles: String,
}

/// Une ligne `fixture` du manifeste (contrat lu tel quel, fichier de lignes,
/// ou artefact de capture : sortie de rapport versionnee par le pipeline de
/// reference). `source` nomme la cle de contrat dont la fixture derive.
#[derive(Debug, Clone)]
pub struct Fixture {
    pub cle: String,
    pub fichier: String,
    pub format: String,
    pub octets: usize,
    pub sha256: String,
    pub suivi: String,
    pub roles: String,
    pub source: String,
}

/// Une ligne `attente` du manifeste : un total ou un digest que le generateur
/// derives d'un contrat et que le verificateur recalcule par un chemin
/// independant. La valeur est ecrite dans la colonne `sha256` (une attente n'a
/// pas de fichier) ; la colonne `source` porte la justification, et un prefixe
/// `MANQUANT :` signale une attente que le depot ne remplit pas.
#[derive(Debug, Clone)]
pub struct Attente {
    pub cle: String,
    pub valeur: String,
    pub roles: String,
    pub note: String,
}

fn hach(er: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(er);
    h.finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
}

/// Ce que le contrat declare : ses lignes `source` et ses lignes `fixture`,
/// indexees par cle. Échoue en francais si le contrat n'est pas la ou n'a pas
/// l'en-tete attendu : un test qui ne peut pas lire son contrat n'a rien prouve,
/// il ne doit pas « passer ».
fn lire_contrat(
) -> (BTreeMap<String, Source>, BTreeMap<String, Fixture>, BTreeMap<String, Attente>) {
    let chemin = racine_depot().join(MANIFESTE_CHEMIN);
    let texte = fs::read_to_string(&chemin).unwrap_or_else(|e| {
        panic!(
            "CONTRAT DE PREUVE INACCESSIBLE : {MANIFESTE_CHEMIN} (cherche en {}) : {e}\n\
             Un test qui ne peut pas lire le manifeste des preuves ne peut pas \
             resoudre son objet de preuve : regenere le contrat avec \
             `python3 rust-version/tests/gen_manifeste_preuves.py`.",
            chemin.display()
        )
    });
    let mut sources: BTreeMap<String, Source> = BTreeMap::new();
    let mut fixtures: BTreeMap<String, Fixture> = BTreeMap::new();
    let mut attentes: BTreeMap<String, Attente> = BTreeMap::new();
    let mut entete_vue = false;
    for (n, ligne) in texte.lines().enumerate() {
        if ligne.is_empty() || ligne.starts_with('#') {
            continue;
        }
        let champs: Vec<&str> = ligne.split('\t').collect();
        if !entete_vue {
            if champs == ENTETES.to_vec() {
                entete_vue = true;
                continue;
            }
            panic!(
                "CONTRAT DE PREUVE MAL EN-TETE (ligne {}) : {:?} au lieu de {:?} \
                 — le chargeur resout une ligne par le NOM des colonnes",
                n + 1,
                champs,
                ENTETES
            );
        }
        if champs.len() != ENTETES.len() {
            panic!(
                "CONTRAT DE PREUVE MAL FORME (ligne {}) : {} champs au lieu de {}",
                n + 1,
                champs.len(),
                ENTETES.len()
            );
        }
        let champ = |nom: &str| {
            let col = ENTETES
                .iter()
                .position(|h| *h == nom)
                .unwrap_or_else(|| panic!("colonne `{nom}` absente de l'en-tete du contrat"));
            champs[col].to_string()
        };
        // `octets` n'a un sens que pour une ligne qui designe un FICHIER. Une
        // ligne `attente` porte `-` dans cette colonne : la vouloir entier est
        // une faute de lecture qui ferait echouer tout test des l'en-tete
        // passe. Le type est donc dispatche AVANT de contraindre la colonne.
        let octets = || -> usize {
            champ("octets").parse().unwrap_or_else(|e| {
                panic!(
                    "CONTRAT DE PREUVE ILLISIBLE : octets `{}` de `{}` : {e}",
                    champ("octets"),
                    champ("cle")
                )
            })
        };
        match champ("type").as_str() {
            "source" => {
                let octets = octets();
                let source = Source {
                    cle: champ("cle"),
                    fichier: champ("fichier"),
                    format: champ("format"),
                    octets,
                    sha256: champ("sha256"),
                    contenu: champ("contenu"),
                    suivi: champ("suivi"),
                    roles: champ("roles"),
                };
                sources.insert(source.cle.clone(), source);
            }
            "fixture" => {
                let octets = octets();
                let fixture = Fixture {
                    cle: champ("cle"),
                    fichier: champ("fichier"),
                    format: champ("format"),
                    octets,
                    sha256: champ("sha256"),
                    suivi: champ("suivi"),
                    roles: champ("roles"),
                    source: champ("source"),
                };
                fixtures.insert(fixture.cle.clone(), fixture);
            }
            "attente" => {
                let attente = Attente {
                    cle: champ("cle"),
                    valeur: champ("sha256"),
                    roles: champ("roles"),
                    note: champ("source"),
                };
                attentes.insert(attente.cle.clone(), attente);
            }
            autre => {
                panic!(
                    "CONTRAT DE PREUVE MAL FORME (ligne {}) : type `{autre}` \
                     inconnu ; seuls `source`, `fixture` et `attente` sont emis \
                     par gen_manifeste_preuves.py",
                    n + 1
                )
            }
        }
    }
    if !entete_vue {
        panic!(
            "CONTRAT DE PREUVE SANS EN-TETE : {MANIFESTE_CHEMIN} ne contient pas \
             la ligne d'en-tete {:?} ; le contrat n'a pas ete genere par \
             gen_manifeste_preuves.py",
            ENTETES
        );
    }
    (sources, fixtures, attentes)
}

/// Résout la ligne `source` d'une cle. Échoue en francais, en listant les cles
/// reellement disponibles : un test obligatoire qui ne trouve pas sa ligne
/// echoue, il ne « skip » pas.
pub fn source(cle: &str) -> Source {
    let (sources, _, _) = lire_contrat();
    sources.get(cle).cloned().unwrap_or_else(|| {
        let dispo: Vec<&str> = sources.keys().map(String::as_str).collect();
        panic!(
            "SOURCE `{cle}` ABSENTE DU CONTRAT {MANIFESTE_CHEMIN} : \
             le manifeste des preuves ne declare que {dispo:?}.\n\
             Soit la cle est inventee, soit le contrat a perdu sa ligne : \
             dans les deux cas le test n'a pas de source prouvee et doit echouer."
        )
    })
}

/// Resout la ligne `fixture` d'une cle (cle relative a `rust-version/tests/`).
pub fn fixture(cle: &str) -> Fixture {
    let (_, fixtures, _) = lire_contrat();
    fixtures.get(cle).cloned().unwrap_or_else(|| {
        let dispo: Vec<&str> = fixtures.keys().map(String::as_str).collect();
        panic!(
            "FIXTURE `{cle}` ABSENTE DU CONTRAT {MANIFESTE_CHEMIN} : le manifeste \
             ne declare que {dispo:?}.\n\
             Un test qui lit un fichier que le contrat ne declare pas invente sa \
             propre preuve : il doit echouer."
        )
    })
}

/// Resout la ligne `attente` d'un nom (total ou digest derive d'un contrat).
pub fn attente(nom: &str) -> Attente {
    let (_, _, attentes) = lire_contrat();
    attentes.get(nom).cloned().unwrap_or_else(|| {
        let dispo: Vec<&str> = attentes.keys().map(String::as_str).collect();
        panic!(
            "ATTENTE `{nom}` ABSENTE DU CONTRAT {MANIFESTE_CHEMIN} : le manifeste \
             ne declare que {dispo:?}. Un test qui invente un total ou un digest \
             sans ligne contractuelle ne prouve rien : il doit echouer."
        )
    })
}

/// Exige qu'une attente ait exactement la valeur que le test constate. Une
/// attente marquee `MANQUANT :` fait echouer ici aussi : le generateur a deja
/// signale que le depot ne la remplit pas.
pub fn exiger_attente(nom: &str, valeur_constatee: &str) {
    let a = attente(nom);
    if a.valeur.starts_with("MANQUANT") {
        panic!(
            "ATTENTE `{nom}` NON REMPLIE PAR LE DEPOT : le contrat annonce {:?}. \
             Le test refuse de se comparer a une valeur que le generateur n'a pas \
             pu etablir depuis les octets du depot.",
            a.note
        );
    }
    if a.valeur != valeur_constatee {
        panic!(
            "ATTENTE `{nom}` CONTREDITE : le contrat annonce {}, le test constate \
             {valeur_constatee} (justification du contrat : {:?}). L'un des deux \
             ment sur les octets du depot : le test echoue plutot que de choisir."
            ,
            a.valeur,
            a.note
        );
    }
}

/// Declare les octets du miroir et verifie les trois faits du contrat :
/// existence, taille annoncee, sha256 annonce. Un miroir dont les octets ne
/// collent pas au contrat ne prouve rien : le test echoue en nommant l'ecart.
pub fn octets_miroir(src: &Source) -> Vec<u8> {
    let chemin = racine_depot().join(&src.fichier);
    let octets = fs::read(&chemin).unwrap_or_else(|e| {
        panic!(
            "MIROIR DE PREUVE INACCESSIBLE : `{}` (sha256 attendu {}), declare par \
             la ligne `{}` du contrat {MANIFESTE_CHEMIN} : {e}\n\
             Sur un clone propre, seul le miroir versionne existe : un miroir \
             manquant rend la source impossible a recharger, donc le test echoue.",
            src.fichier, src.sha256, src.cle
        )
    });
    if octets.len() != src.octets {
        panic!(
            "MIROIR DE PREUVE DE TAILLE INCOHERENTE : `{}` fait {} octets sur \
             disque, le contrat annonce {} octets pour `{}` (colonne `octets`)",
            src.fichier, octets.len(), src.octets, src.cle
        );
    }
    let mesure = hach(&octets);
    if mesure != src.sha256 {
        panic!(
            "MIROIR DE PREUVE NE CORRESPOND PAS AU CONTRAT : `{}` a le sha256 \
             {mesure} sur disque, le contrat annonce {} pour `{}` (colonne \
             `sha256`). Ces octets ne sont pas la source que la verite terrain \
             decrit : le test refuse de les charger.",
            src.fichier, src.sha256, src.cle
        );
    }
    octets
}

/// Declares les octets d'une fixture et verifie taille + sha256 annoncees.
pub fn octets_fixture(fix: &Fixture) -> Vec<u8> {
    let chemin = racine_depot().join(&fix.fichier);
    let octets = fs::read(&chemin).unwrap_or_else(|e| {
        panic!(
            "FIXTURE DE PREUVE INACCESSIBLE : `{}` (sha256 attendu {}), declaree \
             par la ligne `{}` du contrat {MANIFESTE_CHEMIN} : {e}",
            fix.fichier, fix.sha256, fix.cle
        )
    });
    if octets.len() != fix.octets {
        panic!(
            "FIXTURE DE PREUVE DE TAILLE INCOHERENTE : `{}` fait {} octets sur \
             disque, le contrat annonce {} octets pour `{}` (colonne `octets`)",
            fix.fichier,
            octets.len(),
            fix.octets,
            fix.cle
        );
    }
    let mesure = hach(&octets);
    if mesure != fix.sha256 {
        panic!(
            "FIXTURE DE PREUVE NE CORRESPOND PAS AU CONTRAT : `{}` a le sha256 \
             {mesure} sur disque, le contrat annonce {} pour `{}` (colonne \
             `sha256`).",
            fix.fichier, fix.sha256, fix.cle
        );
    }
    octets
}

/// Decomprime le miroir et verifie le sha256 de `contenu` : ce sont les octets
/// reellement charges par le moteur. Un miroir gzip peut etre recomprime avec
/// des octets identiques en apparence et differents en contenu : la garde porte
/// donc sur le flux decomprime.
pub fn octets_source(src: &Source) -> Vec<u8> {
    let bruts = octets_miroir(src);
    let decompresse = if src.fichier.ends_with(".gz") || src.format.ends_with("gz") {
        let mut d = GzDecoder::new(&bruts[..]);
        let mut sortie = Vec::new();
        d.read_to_end(&mut sortie)
            .unwrap_or_else(|e| panic!(
                "MIROIR DE PREUVE NON DECOMPRESSIONNABLE : `{}` (source `{}`) : {e}",
                src.fichier, src.cle
            ));
        sortie
    } else {
        bruts
    };
    if src.contenu != "-" {
        let mesure = hach(&decompresse);
        if mesure != src.contenu {
            panic!(
                "SOURCE DECOMPRESSEE NE CORRESPOND PAS AU CONTRAT : les octets \
                 charges pour `{}` ont le sha256 {mesure}, le contrat annonce {} \
                 (colonne `contenu`) depuis `{}`. La verite terrain serait \
                 appliquee a d'autres octets que ceux qu'elle decrit.",
                src.cle, src.contenu, src.fichier
            );
        }
    }
    decompresse
}

/// Ecrit `octets` dans `dossier`/`nom`, en creant le dossier. Un echec d'ecriture
/// est un echec du test, pas un skip.
fn ecrire(dossier: &Path, nom: &str, octets: &[u8]) -> PathBuf {
    fs::create_dir_all(dossier)
        .unwrap_or_else(|e| panic!("mkdir `{}` : {e}", dossier.display()));
    let destination = dossier.join(nom);
    fs::write(&destination, octets)
        .unwrap_or_else(|e| panic!("ecriture `{}` : {e}", destination.display()));
    destination
}

/// Materialise le MIROIR verifie d'une source dans `<travail>/<dossier>/<nom du
/// miroir>` et rend son chemin. `load_base` sait lire `.jsonl.gz` (gzip detecte)
/// et `.parquet` : aucun objet de preuve n'est donc converti pour etre charge.
///
/// `dossier` est choisi par l'appelant parce que `write_report` tire le hash
/// court du rapport du NOM du dossier parent (`<hash7>_<fam><n>...`) et depose
/// `scanresult<TS>/` dans le grand-parent : un repertoire temporaire evite de
/// polluer le depot, et le nom du dossier reste sous contrat.
pub fn source_dossier(cle: &str, travail: &Path, dossier: &str) -> PathBuf {
    let src = source(cle);
    let octets = octets_miroir(&src);
    // Le nom du miroir est celui que le contrat declare : c'est lui qui porte la
    // convention `kunai.jsonl.gz` / `kunai.parquet.gz` et donc l'extension que
    // `load_base` utilise pour dispatcher.
    let nom = src
        .fichier
        .rsplit('/')
        .next()
        .unwrap_or_else(|| panic!("ligne `source` `{cle}` : chemin de miroir vide"))
        .to_string();
    ecrire(&travail.join(dossier), &nom, &octets)
}

/// Materialise le flux DECOMPRESSE verifie d'une source en `.jsonl` dans
/// `dossier_parent` : pour les tests qui ont besoin de ndjson non compresse
/// (parite de conversion `to-parquet`).
pub fn source_materialise_ndjson(cle: &str, dossier_parent: &Path) -> PathBuf {
    let src = source(cle);
    let octets = octets_source(&src);
    ecrire(dossier_parent, &format!("{cle}.jsonl"), &octets)
}

/// Materialise le miroir DEJA PLAT d'une source (miroir `parquet.gz`) en
/// `.parquet` : `load_base` le scanne directement.
///
/// La cle doit designer un miroir `parquet.gz` ; une cle `jsonl.gz` echoue en
/// francais plutot que de charger silencieusement un autre format : la
/// decompression gzip d'un ndjson ne produit pas du parquet.
pub fn parquet_materialise(cle: &str, dossier_parent: &Path) -> PathBuf {
    let src = source(cle);
    if src.format != "parquet.gz" {
        panic!(
            "SOURCE `{cle}` INSERVABLE COMME PARQUET : le contrat declare le \
             format `{}` (miroir `{}`) ; seule une source `parquet.gz` peut \
             etre materialisee en `.parquet` sans conversion.",
            src.format, src.fichier
        );
    }
    let octets = octets_source(&src);
    ecrire(dossier_parent, &format!("{cle}.parquet"), &octets)
}

/// Materialise une fixture verifiee dans `dossier` et rend son chemin (pour les
/// consommateurs qui ouvrent un fichier, par exemple `pl.read_parquet`).
pub fn fixture_materialise(cle: &str, dossier: &Path) -> PathBuf {
    let fix = fixture(cle);
    let octets = octets_fixture(&fix);
    // Le nom seul serait ambigu entre deux familles de la meme source : la cle
    // entiere est donc encodee dans le nom du fichier materialise.
    let nom = nom_fixture(cle);
    ecrire(dossier, &nom, &octets)
}

/// Nom du fichier materialise d'une fixture : la cle (`<source>/rapport/
/// detections_<fam>.parquet`) est aplatie en un nom unique et lisible.
fn nom_fixture(cle: &str) -> String {
    cle.replace('/', "_")
}

/// Verifie qu'une cle de source est bien suivie par git dans le contrat, et
/// echoue sinon. Un test qui charge une source non versionnee ne prouve rien
/// sur un clone propre : le contrat ment sur sa propre reproductibilite.
pub fn exiger_suivi_garanti(cle: &str) {
    let src = source(cle);
    if src.suivi != "oui" {
        panic!(
            "SOURCE `{cle}` NON SUIVIE PAR GIT : le contrat declare `suivi={}` \
             pour le miroir `{}`. La source ne peut pas etre rechargee depuis \
             un clone propre, donc aucune parite ne peut etre revendiquee \
             depuis ses octets.",
            src.suivi, src.fichier
        );
    }
}

/// Garde CROISEE des roles : le contrat attribue des roles a une entree en
/// mesurant qui la cite (`gen_manifeste_preuves.py`, re-derive par
/// `check_manifeste_preuves.py`). Un test qui exerce un role sans que le contrat
/// le confirme invente sa preuve ; un contrat qui attribue un role sans citation
/// est contredit par le verificateur. Les deux sens sont gardes.
pub fn exiger_role(cle: &str, role: &str) {
    let (sources, fixtures, attentes) = lire_contrat();
    let (declares, fichier) = match (sources.get(cle), fixtures.get(cle), attentes.get(cle)) {
        (Some(s), _, _) => (s.roles.clone(), s.fichier.clone()),
        (_, Some(f), _) => (f.roles.clone(), f.fichier.clone()),
        (_, _, Some(a)) => (a.roles.clone(), format!("attente `{}`", a.cle)),
        _ => panic!(
            "ROLE `{role}` REVEQUE SUR `{cle}` ABSENTE DU CONTRAT {MANIFESTE_CHEMIN}"
        ),
    };
    if !declares.split(',').any(|r| r == role) {
        panic!(
            "LE CONTRAT NE CONFIRME PAS LE ROLE `{role}` pour `{cle}` : roles \
             declares [{}]. Le role d'une entree est MESURE sur la citation \
             litterale du contrat par le programme (et l'inclusion de \
             `{MODULE_CHEMIN}`) : si le contrat le retire, c'est que le test ne \
             lit plus le contrat. Objet : `{fichier}`.",
            declares
        );
    }
}

/// Jeu de cles de sources dont le format est un miroir `.parquet.gz` : ce sont
/// les seules que `parquet_materialise` peut rendre sans conversion.
pub fn cles_parquet() -> Vec<String> {
    lire_contrat()
        .0
        .values()
        .filter(|s| s.format == "parquet.gz")
        .map(|s| s.cle.clone())
        .collect()
}

/// Toutes les cles de sources du contrat, dans l'ordre trie.
pub fn toutes_cles() -> Vec<String> {
    lire_contrat().0.keys().cloned().collect()
}

/// Toutes les cles de fixtures du contrat, dans l'ordre trie.
pub fn toutes_fixtures() -> Vec<String> {
    lire_contrat().1.keys().cloned().collect()
}

/// Tous les noms d'attente du contrat, dans l'ordre trie.
pub fn toutes_attentes() -> Vec<String> {
    lire_contrat().2.keys().cloned().collect()
}

// =====================================================================
// Capture de rapport versionnee : la sortie du pipeline de reference
// =====================================================================

/// Les trois formes qu'une capture de rapport versionnee doit presenter : un
/// compte rendu markdown, son jumeau JSON, et au moins un parquet de detection.
const CAPTURE_MD: &str = ".md";
const CAPTURE_JSON: &str = ".json";
const CAPTURE_PARQUET: &str = "detections_";

/// Les fixtures de rapport derivees d'une cle de source : le `.md`, le `.json`
/// et chaque `detections_<famille>.parquet` que le pipeline de reference a
/// ecrits dans son `scanresult<TS>/`, versionnes octets pour octets.
///
/// La cle d'une fixture est `<cle_source>/rapport/<nom-du-fichier-de-capture>` :
/// convention posee par `gen_manifeste_preuves.py`, re-derivee par
/// `check_manifeste_preuves.py`. Une source sans aucune fixture de rapport
/// echoue en francais : un test qui compare un rapport a une sortie que le
/// contrat ne nomme pas invente sa preuve.
pub fn fixtures_capture(cle_source: &str) -> Vec<Fixture> {
    let prefixe = format!("{cle_source}/rapport/");
    let (_, fixtures, _) = lire_contrat();
    let trouvees: Vec<Fixture> = fixtures
        .iter()
        .filter(|(cle, _)| cle.starts_with(&prefixe))
        .map(|(_, f)| f.clone())
        .collect();
    if trouvees.is_empty() {
        let existantes: Vec<&str> = fixtures
            .keys()
            .filter(|k| k.contains("/rapport/"))
            .map(String::as_str)
            .collect();
        panic!(
            "AUCUNE CAPTURE DE RAPPORT DECLARREE POUR `{cle_source}` : le contrat \
             {MANIFESTE_CHEMIN} ne contient aucune fixture `{prefixe}...`. \
             Captures declarees pour d'autres sources : {existantes:?}. Un test \
             de rapport doit comparer a une sortie versionnee par le pipeline de \
             reference, pas a un fichier pose a la main dans un repertoire \
             gitignore."
        );
    }
    // Garde de FORME : une capture amputee (le .md sans le .json, ou les
    // parquets sans le .md) ne se teste pas « en partie » : le test pretendrait
    // verifier le rapport alors qu'un de ses trois produits est libre.
    for forme in [CAPTURE_MD, CAPTURE_JSON, CAPTURE_PARQUET] {
        let trouvee = if forme == CAPTURE_PARQUET {
            trouvees.iter().any(|f| f.cle.contains(CAPTURE_PARQUET))
        } else {
            trouvees.iter().any(|f| f.cle.ends_with(forme))
        };
        if !trouvee {
            panic!(
                "CAPTURE DE RAPPORT INCOMPLETE POUR `{cle_source}` : aucune \
                 fixture `{prefixe}{forme}...` dans le contrat (declarees : {:?}).",
                trouvees.iter().map(|f| f.cle.as_str()).collect::<Vec<_>>()
            );
        }
    }
    trouvees
}

/// Materialise chaque artefact verifie d'une capture dans `dossier` et rend la
/// carte `cle de fixture -> chemin`.
pub fn capture_materialise(cle_source: &str, dossier: &Path) -> BTreeMap<String, PathBuf> {
    let mut cartes = BTreeMap::new();
    for fix in fixtures_capture(cle_source) {
        let octets = octets_fixture(&fix);
        cartes.insert(
            fix.cle.clone(),
            ecrire(dossier, &nom_fixture(&fix.cle), &octets),
        );
    }
    cartes
}

/// Familles de detection d'une capture, dans l'ordre trie de leur cle.
pub fn familles_capture(cle_source: &str) -> Vec<String> {
    let prefixe = format!("{cle_source}/rapport/detections_");
    fixtures_capture(cle_source)
        .into_iter()
        .filter_map(|f| {
            f.cle
                .strip_prefix(&prefixe)
                .and_then(|n| n.strip_suffix(".parquet"))
                .map(str::to_string)
        })
        .collect()
}
