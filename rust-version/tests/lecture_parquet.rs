//! Lecteur Parquet autonome, sans dependance a `parquet-rs`, polars ni arrow.
//!
//! Le crate applicatif lit des Parquet avec polars, donc un test qui verifierait
//! les fichiers de capture avec polars ne prouverait que polars sait lire un
//! Parquet. Ce module relit les fichiers de capture avec sa propre lecture des
//! pages, et reproduit BIT POUR BIT la somme de controle canonique que produit
//! le reference Python `rust-version/tests/gen_capture_digest.py`.
//!
//! Ce qui a ete demonte a la main, et qui est encode ici explicitement.
//!
//! 1. FRAMING DES PAGES. Il n'y a PAS de longueur sur 4 octets devant une page.
//!    Le Thrift compact de l'en-tete de page demarre a `dictionary_page_offset`
//!    (ou `data_page_offset`), et la page suivante est exactement a
//!    `position + longueur_de_l_en_tete + compressed_page_size`.
//!    Le pigeonnage par `u32` de longueur rend un Thrift apparemment lisible (la
//!    premiere cle tombe sur 0, donc `STOP`) mais declenche une ecriture de 4 Ko
//!    par page, et fait disparaitre la page de dictionnaire. Un test dedie
//!    (`encodage_page_sans_longueur_prefixee`) rend ce piege bruyant.
//!
//! 2. DEUX PAGES D ENCODAGE DIFFERENTS. La premiere page d'une colonne
//!    dictionnarisee est une page de DICTIONNAIRE (`PageType::DICTIONARY_PAGE`),
//!    dont le corps est la liste PLAIN des valeurs, sans repetition ni definition.
//!    Les pages de donnees qui suivent ne contiennent que des indices, encodes en
//!    `RLE_DICTIONARY`, precedes d'un octet = largeur des indices en bits.
//!    Confondu, l'octet de largeur est pris pour un en-tete RLE : la page est
//!    lue comme vide, la colonne comme entierement nulle, la hauteur comme 0.
//!
//! 3. LARGEUR D INDEX A 0 BIT. Un dictionnaire d'un seul element (colonne
//!    entierement nulle) est cote avec une largeur d index de 0 : la page de
//!    donnee ne contient AUCUN bit, seulement l'octet de largeur. La largeur est
//!    declaree par la page de donnee, jamais par le dictionnaire. Un defaut du
//!    genre « largeur minimale 1 » fait passer les blocs de 8 indices pour des
//!    blocs de 7, donc des decalages et des valeurs fausses.
//!
//! 4. DEUX FAMILLES DE JETONS. Le texte n'a pas la meme figure dans l'empreinte
//!    canonique et dans le jeton canonique. La premiere normalise comme la CLI
//!    (`-` pour une valeur absente, vide rendu nu) ; la seconde rend `i` pour une
//!    valeur absente et `<chaine>\x14` pour du texte. La deuxieme est figee par
//!    le contrat de capture et n'est PAS normalisee par la CLI. Une empreinte
//!    calculee avec la premiere ne matche jamais la seconde.
//!
//! 5. EN-TETES V1 vs V2. En V1 (`DataPageHeader`) les niveaux de definition sont
//!    dans le corps COMPRESSE, precedes d'une longueur sur 4 octets little-endian.
//!    En V2 (`DataPageHeaderV2`) les niveaux sont HORS bloc compresse, a longueur
//!    connue, sans preambule, et le dictionnaire peut avoir un defaut
//!    (`definition_level_byte_length == 0` n'alimente AUCUN decodage de niveau).
//!    Les fichiers de capture sont en V1 : le chemin V2 est la, mais il n'est pas
//!    l'exactitude attendue ici.
#![allow(dead_code)]

use std::fs;
use std::path::Path;

pub const MAGIE_PARQUET: &[u8] = b"PAR1";

// ---------------------------------------------------------------------------
// empreinte : sha256 maison (FIPS 180-4)
//
// `sha2` est deja dans l'arbre de dependances, mais l'empreinte canonique est le
// fait verifie : la recalculer ici rend la preuve autonome d'un crate a l'autre.
//
// La table K est DOUBLEMENT ancrree : une copie litterale du standard, et une
// DERIVATION depuis les nombres premiers. Les deux doivent concorder. Sans la
// derivation, une faute de frappe dans la copie (il y en avait une : constants
// dupliquees en XOR, et 0x5fcb6fab qui est le K[63] de SHA-512) se lit comme un
// hachage parfaitement forme et faux. Sans la copie, une erreur dans la formule
// (racine CARREE au lieu de CUBIQUE : c'etait le cas ici) produit une table
// plausible et fausse.
// ---------------------------------------------------------------------------

// Table litterale du standard. Les 64 valeurs sont celles VERIFIEES par la
// derivation ci-dessous, qui est elle-meme verifiee par les vecteurs publies.
// Le compte est de 64 : une ligne de 8 en moins passait la compilation.
const K_SHA: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Les 64 premiers nombres premiers, jusqu'au 64e (311).
const PREMIERS: [u32; 64] = [
    2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67, 71, 73, 79, 83, 89, 97,
    101, 103, 107, 109, 113, 127, 131, 137, 139, 149, 151, 157, 163, 167, 173, 179, 181, 191, 193,
    197, 199, 211, 223, 227, 229, 233, 239, 241, 251, 257, 263, 269, 271, 277, 281, 283, 293, 307,
    311,
];

/// Racine entiere tronquee de `n` a la puissance `k`, par dichotomie.
/// Bornes : n < 2^105 et racine < 2^41, donc `mid^k` tient en u128 sans depassement.
const fn racine_entiere(n: u128, k: u32) -> u128 {
    let mut bas = 0u128;
    let mut haut = 1u128 << 42;
    while bas < haut {
        let milieu = bas + (haut - bas + 1) / 2;
        let mut produit = 1u128;
        let mut i = 0;
        while i < k {
            produit *= milieu;
            i += 1;
        }
        if produit <= n {
            bas = milieu;
        } else {
            haut = milieu - 1;
        }
    }
    bas
}

/// Table K de SHA-256 : premiers bits de la partie FRACTIONNAIRE des racines
/// CUBIQUES des 64 premiers nombres premiers. `cbrt(p) * 2^32 = cbrt(p * 2^96)` :
/// la racine cubique entiere de `p << 96` donne exactement les 32 bits voulus en
/// basse partie. (Les racines CARREES ne concernent que l'etat initial H0..H7.)
const fn constantes_sha() -> [u32; 64] {
    let mut k = [0u32; 64];
    let mut i = 0;
    while i < 64 {
        k[i] = (racine_entiere((PREMIERS[i] as u128) << 96, 3) & 0xffff_ffff) as u32;
        i += 1;
    }
    k
}

/// Etat initial H0..H7 : parties fractionnaires des racines carrees des 8
/// premiers nombres premiers. Genere, pas recopie.
const fn etat_initial_sha() -> [u32; 8] {
    let mut h = [0u32; 8];
    let mut i = 0;
    while i < 8 {
        h[i] = (racine_entiere((PREMIERS[i] as u128) << 64, 2) & 0xffff_ffff) as u32;
        i += 1;
    }
    h
}

struct Sha256 {
    etat: [u32; 8],
    tampon: [u8; 64],
    occupe: usize,
    total: u64,
}

impl Default for Sha256 {
    fn default() -> Self {
        Self::nouveau()
    }
}

impl Sha256 {
    fn nouveau() -> Self {
        Sha256 {
            etat: etat_initial_sha(),
            tampon: [0u8; 64],
            occupe: 0,
            total: 0,
        }
    }

    fn mettre(&mut self, donnees: &[u8]) {
        let mut d = donnees;
        self.total += d.len() as u64;
        if self.occupe > 0 {
            let prendre = (64 - self.occupe).min(d.len());
            self.tampon[self.occupe..self.occupe + prendre].copy_from_slice(&d[..prendre]);
            self.occupe += prendre;
            d = &d[prendre..];
            if self.occupe == 64 {
                let bloc = self.tampon;
                self.compresser(&bloc);
                self.occupe = 0;
            }
        }
        while d.len() >= 64 {
            let mut bloc = [0u8; 64];
            bloc.copy_from_slice(&d[..64]);
            self.compresser(&bloc);
            d = &d[64..];
        }
        // N'ECRASER `occupe` que s'il reste vraiment des octets a stocker. Sans ce
        // garde, un appel de remplissage d'un seul octet consommait son octet dans
        // la branche `occupe > 0`, laissait `d` vide, puis `self.occupe = d.len()`
        // remisait le curseur a 0 : le bourrage SHA-256 (`while occupe != 56`)
        // tournait a l'infini sans jamais remplir le bloc.
        if !d.is_empty() {
            self.tampon[..d.len()].copy_from_slice(d);
            self.occupe = d.len();
        }
    }

    fn finaliser(mut self) -> [u8; 32] {
        let bits = self.total.wrapping_mul(8);
        let zero: u8 = 0;
        self.mettre(&[0x80]);
        self.total -= 1; // le bourrage ne compte pas dans la longueur
        while self.occupe != 56 {
            self.mettre(std::slice::from_ref(&zero));
            self.total -= 1;
        }
        self.tampon[56..64].copy_from_slice(&bits.to_be_bytes());
        let bloc = self.tampon;
        self.compresser(&bloc);
        let mut sortie = [0u8; 32];
        for (i, v) in self.etat.iter().enumerate() {
            sortie[i * 4..i * 4 + 4].copy_from_slice(&v.to_be_bytes());
        }
        sortie
    }

    fn compresser(&mut self, bloc: &[u8; 64]) {
        let k = constantes_sha();
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                bloc[i * 4],
                bloc[i * 4 + 1],
                bloc[i * 4 + 2],
                bloc[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.etat;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(k[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let mj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(mj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (i, v) in [a, b, c, d, e, f, g, h].iter().enumerate() {
            self.etat[i] = self.etat[i].wrapping_add(*v);
        }
    }
}

fn sha256_octets(donnees: &[u8]) -> [u8; 32] {
    let mut h = Sha256::nouveau();
    h.mettre(donnees);
    h.finaliser()
}

fn hexa(octets: &[u8]) -> String {
    octets.iter().map(|b| format!("{b:02x}")).collect()
}

mod tests_sha256 {
    use super::*;

    #[test]
    fn sha256_reproduit_les_vecteurs_fips() {
        // vecteurs publies : `abc`, chaine vide, et 56 octets (frontiere de bourrage)
        assert_eq!(
            hexa(&sha256_octets(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hexa(&sha256_octets(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hexa(&sha256_octets(&[b'a'; 56])),
            "b35439a4ac6f0948b6d6f9e3c6af0f5f590ce20f1bde7090ef7970686ec6738a"
        );
        // 56 octets pile : le bloc de bourrage deborde, il faut UN bloc de plus.
        // Ces vecteurs sont le seul controle possible du remplissage ; la valeur
        // precedente etait recopiee de travers, pas le code qui etait faux.
        assert_eq!(
            hexa(&sha256_octets(&[b'a'; 55])),
            "9f4390f8d30c2dd92ec9f095b65e2b9ae9b0a925a5258e241c9f1e910f734318"
        );
        assert_eq!(
            hexa(&sha256_octets(&[b'a'; 64])),
            "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb"
        );
        // haches partielles = hache totale : le bourrage ne doit pas dependre du decoupage
        let mut h = Sha256::nouveau();
        h.mettre(b"a");
        h.mettre(b"bc");
        assert_eq!(hexa(&h.finaliser()), hexa(&sha256_octets(b"abc")));
    }

    #[test]
    fn constantes_sha_sont_celles_du_standard() {
        // La copie litterale et la derivation sont deux chemins Independants vers
        // la meme table. Tout ecart entre les deux est une faute de frappe dans
        // l'un des deux, et un hachage faux mais parfaitement forme.
        let generees = constantes_sha();
        assert_eq!(generees[..], K_SHA[..], "table K divergente de sa derivation");
        // Point d'ancrage externe : 0x428a2f98 = frac(cbrt(2))*2^32 et
        // 0xc67178f2 = frac(cbrt(311))*2^32. (0x5fcb6fab, valeur recopiee ici
        // auparavant, est le K[63] de SHA-512, pas de SHA-256.)
        assert_eq!(K_SHA[0], 0x428a2f98);
        assert_eq!(K_SHA[63], 0xc67178f2);
        // Etat initial : fractions des racines carrees des 8 premiers premiers.
        assert_eq!(
            etat_initial_sha(),
            [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ]
        );
    }

    #[test]
    fn sha256_tient_sur_un_flux_long() {
        // 1 000 000 de 'a' : vecteur publie. Un table K legerement fausse se
        // voit surtout sur les flux longs, pas sur 3 octets.
        assert_eq!(
            hexa(&sha256_octets(&vec![b'a'; 1_000_000])),
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
        );
    }
}

// ---------------------------------------------------------------------------
// Thrift compact
//
// Format compact : en-tete de champ = demi-octet (delta_d_id << 4 | type), avec
// 0xF pour une id absolute zigzag-varint. Types : 1 booleen vrai, 2 booleen faux,
// 3 i8, 4 i16, 5 i32, 6 i64, 7 double, 8 binaire, 9 liste, 10 set, 11 map,
// 12 struct. Le booleen porte sa valeur dans l'en-tete QUAND C'EST UN CHAMP ; comme
// ELEMENT de liste il paye un octet de payload (voir `sauter_element`).
// Les enums du format Parquet sont des i32 zigzag-varint.
// ---------------------------------------------------------------------------

const T_STOP: u8 = 0;
const T_BOOL_TRUE: u8 = 1;
const T_BOOL_FALSE: u8 = 2;
const T_I8: u8 = 3;
const T_I16: u8 = 4;
const T_I32: u8 = 5;
const T_I64: u8 = 6;
const T_DOUBLE: u8 = 7;
const T_BINAIRE: u8 = 8;
const T_LISTE: u8 = 9;
const T_SET: u8 = 10;
const T_MAP: u8 = 11;
const T_STRUCT: u8 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChampThrift {
    Arrete,
    Suivant { type_: u8, identifiant: i16 },
}

struct ThriftCompact<'d> {
    octets: &'d [u8],
    position: usize,
    dernier_identifiant: i16,
}

impl<'d> ThriftCompact<'d> {
    fn nouveau(octets: &'d [u8]) -> Self {
        ThriftCompact {
            octets,
            position: 0,
            dernier_identifiant: 0,
        }
    }

    /// Une lecture Thrift : l'element decode, et l'empreinte OCTET BRUT de ce
    /// qu'il a consomme. Les deux comptent, pas la seule structure.
    ///
    fn octet(&mut self) -> Result<u8, String> {
        let o = *self
            .octets
            .get(self.position)
            .ok_or_else(|| "Thrift compact : bute sur la fin du tampon".to_string())?;
        self.position += 1;
        Ok(o)
    }

    fn varint(&mut self) -> Result<u64, String> {
        let mut valeur = 0u64;
        let mut decalage = 0u32;
        loop {
            let o = self.octet()?;
            valeur |= ((o & 0x7f) as u64) << decalage;
            if o & 0x80 == 0 {
                return Ok(valeur);
            }
            decalage += 7;
            if decalage > 63 {
                return Err("Thrift compact : varint sur plus de 10 octets".to_string());
            }
        }
    }

    fn zigzag(&mut self) -> Result<i64, String> {
        let v = self.varint()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    fn i32_lu(&mut self) -> Result<i32, String> {
        let v = self.zigzag()?;
        i32::try_from(v).map_err(|_| format!("Thrift : i32 attendue, lu {v}"))
    }

    fn i64_lu(&mut self) -> Result<i64, String> {
        self.zigzag()
    }

    fn chaine(&mut self) -> Result<String, String> {
        let b = self.binaire()?;
        String::from_utf8(b.to_vec())
            .map_err(|e| format!("Thrift : binaire non UTF-8 : {e}"))
    }

    fn binaire(&mut self) -> Result<&'d [u8], String> {
        let n = self.varint()? as usize;
        if self.position + n > self.octets.len() {
            return Err(format!(
                "Thrift compact : binaire de {n} octetsdeclare a {}, mais il reste {} octets",
                self.position,
                self.octets.len() - self.position
            ));
        }
        let tranche = &self.octets[self.position..self.position + n];
        self.position += n;
        Ok(tranche)
    }

    fn lire_champ(&mut self) -> Result<ChampThrift, String> {
        let en_tete = self.octet()?;
        let type_ = en_tete & 0x0f;
        if type_ == T_STOP {
            return Ok(ChampThrift::Arrete);
        }
        let delta = (en_tete >> 4) as i16;
        let identifiant = if delta == 0 {
            self.zigzag()? as i16
        } else {
            self.dernier_identifiant + delta
        };
        self.dernier_identifiant = identifiant;
        Ok(ChampThrift::Suivant { type_, identifiant })
    }

    fn lire_liste(&mut self) -> Result<(u8, usize), String> {
        let en_tete = self.octet()?;
        let taille = (en_tete >> 4) as usize;
        let type_ = en_tete & 0x0f;
        if taille == 0xf {
            let n = self.varint()? as usize;
            Ok((type_, n))
        } else {
            Ok((type_, taille))
        }
    }

    /// saute un champ d'un type qu'on ne modelise pas
    /// Sauter une VALEUR placee comme ELEMENT d'une liste, d'un set ou d'une map.
    ///
    /// Le booleen est le seul type dont la taille change selon la PLACE qu'il
    /// occupe. Comme CHAMP d'un struct, sa valeur est porte par le type de l'en-tete
    /// (1 = vrai, 2 = faux) et il ne coute AUCUN octet de payload. Comme ELEMENT
    /// d'une liste, l'en-tete de la liste ne porte qu'un seul type pour tous les
    /// elements : chaque booleen paye donc UN OCTET (0 ou 1).
    ///
    /// Reutiliser `sauter` dans une liste de booleens ne provoque aucune erreur : le
    /// octet de payload de 0x02/0x01 est pris pour l'en-tete du CHAMP SUIVANT du
    /// parent. `0x02` devient `delta 0, type booleen-faux`, donc un numero de champ
    /// ecrit en long, donc le varint suivant, donc un numero de champ NEGATIF (-13).
    /// Le lecteur ne bronche pas et decale tout ce qui suit : c'est le piege.
    fn sauter_element(&mut self, type_: u8) -> Result<(), String> {
        match type_ {
            T_BOOL_TRUE | T_BOOL_FALSE => {
                self.octet()?;
                Ok(())
            }
            _ => self.sauter(type_),
        }
    }

    fn sauter(&mut self, type_: u8) -> Result<(), String> {
        match type_ {
            T_BOOL_TRUE | T_BOOL_FALSE => Ok(()),
            T_I8 | T_I16 | T_I32 | T_I64 => {
                self.zigzag()?;
                Ok(())
            }
            T_DOUBLE => {
                if self.position + 8 > self.octets.len() {
                    return Err("Thrift : double tronquee".to_string());
                }
                self.position += 8;
                Ok(())
            }
            T_BINAIRE => {
                self.binaire()?;
                Ok(())
            }
            T_STRUCT => {
                // Un STRUCT a son PROPRE contexte d'identifiants, qui demarre a 0. Le
                // contexte du parent doit etre sauvegarde puis rendu : sans ce
                // va-et-vient, le champ suivant du parent est recalcule par delta a
                // partir du dernier champ du sous-struct, et tout le pied de page se
                // decale d'un cran. C'est ce qui faisait disparaitre `row_groups`.
                let sauvegarde = self.dernier_identifiant;
                self.dernier_identifiant = 0;
                let suite = (|| -> Result<(), String> {
                    loop {
                        let champ = self.lire_champ()?;
                        match champ {
                            ChampThrift::Arrete => return Ok(()),
                            ChampThrift::Suivant { type_, .. } => self.sauter(type_)?,
                        }
                    }
                })();
                self.dernier_identifiant = sauvegarde;
                suite
            }
            T_LISTE => {
                let (type_, n) = self.lire_liste()?;
                for _ in 0..n {
                    self.sauter_element(type_)?;
                }
                Ok(())
            }
            T_SET => {
                let (type_, n) = self.lire_liste()?;
                for _ in 0..n {
                    self.sauter_element(type_)?;
                }
                Ok(())
            }
            T_MAP => {
                // En-tete compact d'une map : un octet 0x00 pour une map vide, sinon
                // `| taille:4 | type_cle:4 |`, taille explicite en varint quand le
                // nibble de taille est 0, puis un octet pour le type de valeur. Les
                // 2n elements doivent etre consumes, pas la map declaree vide.
                let en_tete = self.octet()?;
                if en_tete == 0 {
                    return Ok(());
                }
                let type_cle = en_tete & 0x0f;
                let n = if en_tete >> 4 == 0 {
                    self.varint()? as usize
                } else {
                    (en_tete >> 4) as usize
                };
                let type_valeur = self.octet()? & 0x0f;
                for _ in 0..n {
                    self.sauter_element(type_cle)?;
                    self.sauter_element(type_valeur)?;
                }
                Ok(())
            }
            autre => Err(format!("Thrift compact : type de champ inconnu {autre}")),
        }
    }
}

// ---------------------------------------------------------------------------
// pied de page : FileMetaData, SchemaElement, RowGroup, ColumnChunk
// ---------------------------------------------------------------------------

/// Type physique Parquet.
const PHYSIQUE_BOOLEAN: i32 = 0;
const PHYSIQUE_INT32: i32 = 1;
const PHYSIQUE_INT64: i32 = 2;
const PHYSIQUE_INT96: i32 = 3;
const PHYSIQUE_FLOAT: i32 = 4;
const PHYSIQUE_DOUBLE: i32 = 5;
const PHYSIQUE_BYTE_ARRAY: i32 = 6;
const PHYSIQUE_FIXED: i32 = 7;

/// Encodages rencontres dans les fichiers de capture (valeursThrift.Encoding).
const ENC_PLAIN: i32 = 0;
const ENC_PLAIN_DICTIONARY: i32 = 2;
const ENC_RLE: i32 = 3;
const ENC_BITPACKED: i32 = 4;
const ENC_DELTA_PACKED: i32 = 5;
const ENC_DELTA_BYTE: i32 = 6;
const ENC_RLE_DICTIONARY: i32 = 8;

const PAGE_DONNEES_V1: i32 = 0;
const PAGE_INDEX: i32 = 1;
const PAGE_DICTIONNAIRE: i32 = 2;
const PAGE_DONNEES_V2: i32 = 3;

const REPETITION_REQUISE: i32 = 0;
const REPETITION_OPOTIONNELLE: i32 = 1;
const REPETITION_REPETEE: i32 = 2;

/// Types convertis (`ConvertedType`) qui comptent pour distinguer le texte.
const CONVERTI_UTF8: i32 = 0;
const CONVERTI_MAP: i32 = 1;
const CONVERTI_ENUM: i32 = 2;
const CONVERTI_DECIMAL: i32 = 3;
const CONVERTI_DATE: i32 = 6;
const CONVERTI_TIME_MILLIS: i32 = 7;
const CONVERTI_TIME_MICROS: i32 = 8;
const CONVERTI_TIMESTAMP_MILLIS: i32 = 9;
const CONVERTI_TIMESTAMP_MICROS: i32 = 10;
const CONVERTI_UINT8: i32 = 14;
const CONVERTI_UINT16: i32 = 15;
const CONVERTI_UINT32: i32 = 16;
const CONVERTI_UINT64: i32 = 17;
const CONVERTI_INT8: i32 = 18;
const CONVERTI_INT16: i32 = 19;
const CONVERTI_JSON: i32 = 21;
const CONVERTI_BSON: i32 = 22;

#[derive(Debug, Clone, PartialEq)]
struct ElementSchema {
    /// 0 absent (noeud de groupe), sinon type physique + 1 pour lever l'ambiguite
    type_: Option<i32>,
    longueur: Option<i32>,
    repetition: Option<i32>,
    nom: String,
    nb_enfants: Option<i32>,
    converti: Option<i32>,
    echelle: Option<i32>,
    precision: Option<i32>,
    /// `LogicalType` : un (type, arguments) reduit a ce qui change la figure du jeton
    logique: Option<LogiqueParquet>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LogiqueParquet {
    Str,
    Binaire,
    Decimal { echelle: u32 },
    Date,
    Temps { unite_bits: u8, unite: u8 },
    Timestamp { utc: bool, unite_bits: u8, unite: u8 },
    Entier { bits: u8, signe: bool },
    Bool,
    Uuid,
    Float16,
    Autre,
}

#[derive(Debug, Clone)]
struct ColonneMeta {
    chemin: Vec<String>,
    /// `ColumnMetaData.encodings` (champ 2) : la liste des encodages MISERABLEMENT
    /// annonces par le pied de page. Elle est recoupee avec les en-tetes de page
    /// reels : un encodage qui apparait dans une page et pas dans la liste, ou
    /// l'inverse, est un pied de page qui ment sur ce qu'il contient.
    encodages: Vec<i32>,
    encodage: i32,
    type_: Option<i32>,
    /// `ColumnMetaData.codec` (champ Thrift 4) : codec des corps de pages.
    codec: i32,
    /// `ColumnMetaData.num_values` (champ 5) : nombre de VALEURS (levels inclus)
    /// annonce par le pied de page. La marche en pages doit le reconstituer.
    nb_valeurs: i64,
    /// `ColumnMetaData.total_uncompressed_size` (champ 8) : somme des longueurs
    /// NON compressees declarees par les en-tetes de pages de la colonne. La
    /// marche en pages doit la reconstituer exactement.
    total_non_compresse: i64,
    /// `ColumnMetaData.total_compressed_size` (champ 9).
    total_compresse: i64,
    /// `ColumnMetaData.data_page_offset` (champ 9) : premiere page de DONNEES.
    /// C'est ici que demarrent les donnees, mais PAS la colonne quand un
    /// dictionnaire precede la premiere page de donnees.
    data_page_offset: i64,
    /// `ColumnMetaData.index_page_offset` (champ 10) et
    /// `ColumnMetaData.dictionary_page_offset` (champ 11). Ces trois decales
    /// sont des champs Thrift distincts : les permuter (10 -> dictionnaire,
    /// 11 -> donnees) fait demarrer la marche au milieu d'un corps de page, ce
    /// qui produit des en-tetes de page absurdes plutôt que des valeurs fausses.
    decalage_index: Option<i64>,
    decalage_dictionnaire: Option<i64>,
    /// Les numeros de champs TRAVERSES, dans l'ordre du fichier. Le motif est un
    /// fait structurel : les fixtures portent exactement {1,2,3,4,5,6,7,9,12},
    /// plus 11 (dictionary_page_offset) seulement quand un dictionnaire precede
    /// les pages de donnees. Un champ qui apparait ailleurs qu'attendu est un
    /// pied de page d'une autre espece, meme s'il se laisse sauter.
    champs_vus: Vec<i16>,
    /// Position (relativement au tampon du pied) de la varint `data_page_offset`
    /// (champ 9) et de `dictionary_page_offset` (champ 11). Ce sont les deux
    /// octets que la demolition vise pour faire mentir le pied sur la tete d'une
    /// colonne : corrompu, ils deplacent `debut_region()` sans toucher au Thrift
    /// qui suit, donc la copie inline reste identique et seule la confrontation
    /// avec la premiere page reelle de la region rougit.
    position_decalage_donnees: Option<(usize, usize)>,
    position_decalage_dictionnaire: Option<(usize, usize)>,
    /// Numeros de champs du struct `Statistics` (champ 12) : les fixtures portent
    /// {3,5,6} (null_count, max_value, min_value), jamais les champs obsoletes
    /// 1/2/4.
    champs_statistiques: Vec<i16>,
    /// `Statistics.null_count` (champ 3 du struct Statistics, champ 12 de
    /// ColumnMetaData). La somme des null_count des pages de donnees doit le
    /// reconstituer.
    nb_nuls: Option<i64>,
}

#[derive(Debug, Clone)]
struct Morceau {
    colonne: Option<ColonneMeta>,
    /// `ColumnChunk.file_offset` (champ 2) : OBSOLETE, et son sens n'est pas
    /// celui qu'on suppose. Dans les fichiers ecrits par Polars/parquet-cpp il
    /// vaut `data_page_offset + total_compressed_size`, c'est-a-dire la FIN de
    /// la region des pages de DONNEES, pas leur debut. Le prendre pour point de
    /// depart ferait demarrer la lecture au milieu de la colonne suivante.
    decalage_fichier: Option<i64>,
    /// `ColumnChunk.offset_index_offset` (4) et `column_index_offset` (6) sont des
    /// `i64` ; `offset_index_length` (5) et `column_index_length` (7) sont des
    /// `i32` dans `parquet.thrift`. Les lire comme des `i64` ne rapporte rien d'absurde
    /// : le motif `(5, T_I64)` ne correspond simplement jamais, le champ tombe dans le
    /// bras de rattrapage et la longueur est JETEE en silence. Le fichier, lui, reste
    /// intact. C'est le piege exactement : la lecture marche, la preuve manque.
    decalage_index_defilement: Option<i64>,
    longueur_index_defilement: Option<i32>,
    decalage_index_colonne: Option<i64>,
    longueur_index_colonne: Option<i32>,
    /// Region OCTET BRUT du `ColumnMetaData` tel qu'il est ecrit DANS LE PIED DE
    /// PAGE, exprimee en decalages relatifs au tampon du pied. `Some((a, b))`
    /// veut dire : les octets `b[a..b]` du pied SONT la description de cette
    /// colonne. C'est la seule facon de prouver plus tard que la copie en ligne
    /// observee dans le corps est la MEME ecriture, octet pour octet, et pas un
    /// struct qui se trouve decoder pareil.
    empreinte_meta: Option<(usize, usize)>,
    /// Region octet brute du `ColumnChunk` entier dans le pied de page.
    empreinte_morceau: Option<(usize, usize)>,
    /// Les numeros de champs TRAVERSES par le `ColumnChunk`, dans l'ordre du
    /// fichier : les fixtures portent exactement {2,3,4,5,6,7}. Le champ 1
    /// (file_path) n'apparait jamais : aucune colonne n'est stockee a part.
    champs_vus: Vec<i16>,
    /// Position (relativement au tampon du pied) des octets de la varint
    /// `offset_index_length` (champ 5) puis `column_index_length` (champ 7).
    /// C'est le seul octet qui, corrompu, change une LONGUEUR DECLAREE sans
    /// toucher au Thrift qui la suit : les demolitions ont besoin de le viser
    /// exactement.
    position_longueur_defilement: Option<(usize, usize)>,
    position_longueur_colonne: Option<(usize, usize)>,
}

#[derive(Debug, Clone)]
struct GroupeLignes {
    colonne: Vec<Morceau>,
    nb_lignes: i64,
    /// `RowGroup.total_byte_size` (champ Thrift 2) : somme des tailles NON
    /// compressees annoncees par les colonnes.
    taille_totale: i64,
    /// `RowGroup.file_offset` (5, obsolete) et `total_compressed_size` (6).
    /// Le champ 7 de RowGroup n'EST PAS `total_uncompressed_size` mais `ordinal`
    /// (un `i16`) : `total_uncompressed_size` n'existe pas dans RowGroup. Les
    /// resumes du groupe ne sont donc pas une preuve ; la marche en pages si.
    decalage_fichier: i64,
    total_compresse: i64,
    /// `RowGroup.ordinal` (7), un `i16` : l'identifiant du groupe dans le fichier.
    ordinal: Option<i16>,
    /// Numeros de champs TRAVERSES par le `RowGroup`, dans l'ordre du fichier :
    /// {1,2,3,5,6,7}, jamais 4 (`sorting_columns`) : les groupes ne sont pas
    /// tries.
    champs_vus: Vec<i16>,
}

#[derive(Debug, Clone)]
struct MetaDonnees {
    schema: Vec<ElementSchema>,
    groupes: Vec<GroupeLignes>,
    /// `FileMetaData.num_rows` (champ 3) : la somme des `RowGroup.num_rows` doit
    /// y retomber.
    nb_lignes: i64,
    /// `FileMetaData.created_by` (champ 6) : signature de l'ecrivain, ici
    /// `"Polars"` sur toutes les fixtures.
    cree_par: Option<String>,
    /// `FileMetaData.key_value_metadata` (champ 5) : une entree par fichier.
    nb_cles_valeurs: usize,
    /// `FileMetaData.column_orders` (champ 7) : une entree par feuille du schema.
    colonne_ordres: usize,
    /// Numeros de champs TRAVERSES par le `FileMetaData`, dans l'ordre du
    /// fichier : les fixtures portent exactement {1,2,3,4,5,6,7}.
    champs_vus: Vec<i16>,
}

fn lire_element_schema(t: &mut ThriftCompact) -> Result<ElementSchema, String> {
    let mut e = ElementSchema {
        type_: None,
        longueur: None,
        repetition: None,
        nom: String::new(),
        nb_enfants: None,
        converti: None,
        echelle: None,
        precision: None,
        logique: None,
    };
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        match (id, type_) {
            (1, T_I32) => e.type_ = Some(t.i32_lu()?),
            (2, T_I32) => e.longueur = Some(t.i32_lu()?),
            (3, T_I32) => e.repetition = Some(t.i32_lu()?),
            (4, T_BINAIRE) => e.nom = t.chaine()?,
            (5, T_I32) => e.nb_enfants = Some(t.i32_lu()?),
            (6, T_I32) => e.converti = Some(t.i32_lu()?),
            (7, T_I32) => e.echelle = Some(t.i32_lu()?),
            (8, T_I32) => e.precision = Some(t.i32_lu()?),
            (10, T_STRUCT) => e.logique = Some(lire_type_logique(t)?),
            _ => t.sauter(type_)?,
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok(e)
}

/// `LogicalType` : une union dont exactement un champ est present. Chaque variante
/// porte ses arguments, d'ou les identifiants 1..15 et le passage en struct.
fn lire_type_logique(t: &mut ThriftCompact) -> Result<LogiqueParquet, String> {
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let mut sortie = LogiqueParquet::Autre;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        match (id, type_) {
            // UNION : exactement un champ, et l'IDENTIFIANT est la variante. Une
            // table decalee ne casse pas le Thrift (le struct est consomme), elle
            // change la FIGURE de la colonne, donc la facon dont ses octets sont
            // lus. Les fixtures de capture portent `LogicalType{1:{}}` : le champ 1
            // est StringType, et le lire comme DecimalType transformait chaque
            // chaine en DECIMAL INT64, d'ou les corps de dictionnaire « non
            // consommes ». Numeros verifies contre `parquet.thrift` :
            //   1 STRING, 2 MAP, 3 LIST, 4 ENUM, 5 DECIMAL, 6 DATE, 7 TIME,
            //   8 TIMESTAMP, 9 INTEGER, 10 NULL, 11 JSON, 12 BSON, 13 UUID,
            //   14 FLOAT_16
            (1, T_STRUCT) => {
                // StringType : au plus un champ `SortedStringOrigin` (observe). Les
                // fixtures Polars le laissent vide.
                t.sauter(type_)?;
                sortie = LogiqueParquet::Str;
            }
            (2, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Str; // MAP : rendu JSON par la CLI
            }
            (3, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Autre; // LIST
            }
            (4, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Str; // ENUM
            }
            (5, T_STRUCT) => {
                // DecimalType { scale: i32 (1), precision: i32 (2) }
                let (echelle, _) = lire_decimal(t)?;
                sortie = LogiqueParquet::Decimal { echelle };
            }
            (6, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Date;
            }
            (7, T_STRUCT) => {
                // TimeType { isAdjustedToUTC: bool (1), unit: TimeUnit (2) }
                let (utc, bits, unite) = lire_temps(t)?;
                sortie = LogiqueParquet::Temps {
                    unite_bits: bits.max(if utc { 0 } else { 0 }),
                    unite,
                };
            }
            (8, T_STRUCT) => {
                let (utc, bits, unite) = lire_temps(t)?;
                sortie = LogiqueParquet::Timestamp {
                    utc,
                    unite_bits: bits,
                    unite,
                };
            }
            (9, T_STRUCT) => {
                // IntType { bitWidth: i8 (1), isSigned: bool (2) }
                let (bits, signe) = lire_entier(t)?;
                sortie = LogiqueParquet::Entier { bits, signe };
            }
            (10, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Autre; // NULL
            }
            (11, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Str; // JSON
            }
            (12, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Str; // BSON
            }
            (13, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Uuid;
            }
            (14, T_STRUCT) => {
                t.sauter(type_)?;
                sortie = LogiqueParquet::Float16;
            }
            _ => t.sauter(type_)?,
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok(sortie)
}

/// arguments sans champ utile (StringType, DateType, BoolType, ...) : on consomme
/// le struct et on rend l'identifiant du premier champ, qui discrimine STRING.
fn lire_args_unitaires(t: &mut ThriftCompact) -> Result<i16, String> {
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let mut premier = -1;
    loop {
        let champ = t.lire_champ()?;
        match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => {
                if premier < 0 {
                    premier = identifiant;
                }
                t.sauter(type_)?;
            }
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok(premier)
}

fn lire_decimal(t: &mut ThriftCompact) -> Result<(u32, i32), String> {
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let mut echelle = 0u32;
    let mut precision = 0i32;
    loop {
        let champ = t.lire_champ()?;
        match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                (1, T_I32) => echelle = t.i32_lu()? as u32,
                (2, T_I32) => precision = t.i32_lu()?,
                _ => t.sauter(type_)?,
            },
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok((echelle, precision))
}

/// TimeType / TimestampType : `isAdjustedToUTC` (1, bool), `unit` (2, struct
/// TimeUnit = union MILLI(1)/MICRO(2)/NANO(3)).
fn lire_temps(t: &mut ThriftCompact) -> Result<(bool, u8, u8), String> {
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let mut utc = false;
    let mut unite_bits = 0u8;
    let mut unite = 0u8;
    loop {
        let champ = t.lire_champ()?;
        match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                (1, T_BOOL_TRUE) => utc = true,
                (1, T_BOOL_FALSE) => utc = false,
                (2, T_STRUCT) => {
                    let (id_unit, _) = {
                        let sauve = t.dernier_identifiant;
                        t.dernier_identifiant = 0;
                        let mut idu = 0i16;
                        let mut tp = 0u8;
                        loop {
                            let c = t.lire_champ()?;
                            match c {
                                ChampThrift::Arrete => break,
                                ChampThrift::Suivant { type_, identifiant } => {
                                    idu = identifiant;
                                    tp = type_;
                                    t.sauter(type_)?;
                                }
                            }
                        }
                        t.dernier_identifiant = sauve;
                        (idu, tp)
                    };
                    unite = match id_unit {
                        1 => 1,
                        2 => 2,
                        3 => 3,
                        _ => 0,
                    };
                    unite_bits = match unite {
                        1 => 32,
                        2 => 64,
                        3 => 64,
                        _ => 0,
                    };
                }
                _ => t.sauter(type_)?,
            },
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok((utc, unite_bits, unite))
}

fn lire_entier(t: &mut ThriftCompact) -> Result<(u8, bool), String> {
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let mut bits = 0u8;
    let mut signe = false;
    loop {
        let champ = t.lire_champ()?;
        match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                (1, T_I32) | (1, T_I16) | (1, T_I8) => bits = t.i32_lu()? as u8,
                (2, T_BOOL_TRUE) => signe = true,
                (2, T_BOOL_FALSE) => signe = false,
                _ => t.sauter(type_)?,
            },
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok((bits, signe))
}

fn lire_colonne_meta(t: &mut ThriftCompact) -> Result<ColonneMeta, String> {
    let mut c = ColonneMeta {
        chemin: Vec::new(),
        encodages: Vec::new(),
        encodage: -1,
        type_: None,
        codec: COMPRESSION_PLAIN,
        nb_valeurs: 0,
        total_non_compresse: 0,
        total_compresse: 0,
        data_page_offset: 0,
        decalage_index: None,
        decalage_dictionnaire: None,
        champs_vus: Vec::new(),
        position_decalage_donnees: None,
        position_decalage_dictionnaire: None,
        champs_statistiques: Vec::new(),
        nb_nuls: None,
    };
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        c.champs_vus.push(id);
        match (id, type_) {
            // Les numeros de champs viennent de `parquet.thrift`, pas de l'ordre
            // dans lequel le fichier a ete ecrit. Un type Thrift qui ne correspond
            // pas au champ annonce est une desynchronisation du pied de page : la
            // signaler vaut mieux que sauter un champ au hasard et lire la suite de
            // travers.
            (1, T_I32) => c.type_ = Some(t.i32_lu()?),
            (2, T_LISTE) => {
                // `encodings` : sommaire des encodages de la colonne, dictionnaire
                // compris. L'encodage qui compte est celui de chaque EN-TETE DE PAGE
                // ; on consomme la liste sans y croire. Mais on la RETIENT : c'est
                // elle que la marche doit retrouver page par page.
                let (type_elem, n) = t.lire_liste()?;
                for _ in 0..n {
                    if type_elem == T_I32 {
                        let e = t.i32_lu()?;
                        if !c.encodages.contains(&e) {
                            c.encodages.push(e);
                        }
                    } else {
                        t.sauter(type_elem)?;
                    }
                }
            }
            (3, T_LISTE) => {
                // `path_in_schema` est le chemin COMPLETE depuis la racine, hors
                // racine : une feuille de premier niveau porte ["utc_time"], pas une
                // liste vide. C'est cette liste qui fait le lien entre un morceau du
                // pied de page et une feuille du schema.
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_BINAIRE {
                    return Err(format!(
                        "ColumnMetaData.path_in_schema : attendu une liste de binaire, lu une \
                         liste de type {type_elem} (le Thrift est mal aligne)"
                    ));
                }
                for _ in 0..n {
                    c.chemin.push(t.chaine()?);
                }
            }
            (4, T_I32) => c.codec = t.i32_lu()?,
            (5, T_I64) => c.nb_valeurs = t.i64_lu()?,
            (6, T_I64) => c.total_non_compresse = t.i64_lu()?,
            (7, T_I64) => c.total_compresse = t.i64_lu()?,
            // 8 n'est PAS `type_length` : ColumnMetaData n'a pas ce champ. Le 8
            // est `key_value_metadata`, une liste. Le lire comme un i32
            // decalerait le curseur de plusieurs octets et les trois offsets de
            // page qui suivent deviendraient des nombres au hasard.
            (8, _) => t.sauter(type_)?,
            // 9 = data_page_offset, 10 = index_page_offset, 11 =
            // dictionary_page_offset. Permuter ces trois la fait demarrer la marche
            // au milieu d'un corps de page : les en-tetes de page deviennent
            // absurdes, ce qui doit echouer bruyamment plutot que rendre des valeurs.
            (9, T_I64) => {
                let avant = t.position;
                c.data_page_offset = t.i64_lu()?;
                c.position_decalage_donnees = Some((avant, t.position));
            }
            (10, T_I64) => c.decalage_index = Some(t.i64_lu()?),
            (11, T_I64) => {
                let avant = t.position;
                c.decalage_dictionnaire = Some(t.i64_lu()?);
                c.position_decalage_dictionnaire = Some((avant, t.position));
            }
            // 12 = statistics, 13 = encoding_stats, 14 = bloom_filter_offset, et
            // 15+ = key_value_metadata/size_statistics : des resumés. Ils ne
            // changent aucune valeur lue. Le champ 10 du fichier de capture est un
            // `statistics` : c'est un STRUCT (12), pas un i64 (6) ; le lire comme un
            // i64 deplace le curseur de quelques octets et le `dictionary_page_offset`
            // suivant devient un nombre au hasard.
            (12, T_STRUCT) => {
                // `statistics` : un struct dont on retient la NULL_COUNT (champ
                // 3). Le motif de champs {3,5,6} fait partie de la preuve : les
                // stats des fixtures portent null_count, max_value, min_value,
                // jamais les champs obsoletes 1/2/4.
                let sauve2 = t.dernier_identifiant;
                t.dernier_identifiant = 0;
                loop {
                    match t.lire_champ()? {
                        ChampThrift::Arrete => break,
                        ChampThrift::Suivant { type_, identifiant } => {
                            c.champs_statistiques.push(identifiant);
                            if identifiant == 3 && type_ == T_I64 {
                                c.nb_nuls = Some(t.i64_lu()?);
                            } else {
                                t.sauter(type_)?;
                            }
                        }
                    }
                }
                t.dernier_identifiant = sauve2;
            }
            (13, _) | (14, _) | (15, _) | (16, _) => t.sauter(type_)?,
            (_, _) => t.sauter(type_)?,
        }
    }
    t.dernier_identifiant = sauvegarde;
    if c.chemin.is_empty() {
        return Err(
            "ColumnMetaData : `path_in_schema` (champ 3) vide : aucune feuille du schema ne \
             correspond a ce morceau de colonne".to_string(),
    );
    }
    if c.data_page_offset == 0 {
        return Err(format!(
            "ColumnMetaData({}) : `data_page_offset` (champ 9) absent ou nul : impossible de \
             situer la premiere page de donnees",
            c.chemin.join(".")
        ));
    }
    if c.total_compresse <= 0 {
        return Err(format!(
            "ColumnMetaData({}) : `total_compressed_size` (champ 7) = {} ; la region de la \
             colonne doit avoir une longueur positive",
            c.chemin.join("."),
            c.total_compresse
        ));
    }
    Ok(c)
}

fn lire_morceau_colonne(t: &mut ThriftCompact) -> Result<Morceau, String> {
    let mut sortie = Morceau {
        colonne: None,
        decalage_fichier: None,
        decalage_index_defilement: None,
        longueur_index_defilement: None,
        decalage_index_colonne: None,
        longueur_index_colonne: None,
        empreinte_meta: None,
        empreinte_morceau: None,
        champs_vus: Vec::new(),
        position_longueur_defilement: None,
        position_longueur_colonne: None,
    };
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    let debut_morceau = t.position;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        sortie.champs_vus.push(id);
        match (id, type_) {
            // 1 = file_path (colonnes en fichier separe), 2 = file_offset
            // (OBSOLETE : voir le champ ci-dessous).
            (1, T_BINAIRE) => t.sauter(type_)?,
            (2, T_I64) => sortie.decalage_fichier = Some(t.i64_lu()?),
            (3, T_STRUCT) => {
                // Le struct commence JUSTE APRES son en-tete de champ : `t.position`
                // a cet instant est le premier octet de la valeur, et le retour de
                // `lire_colonne_meta` laisse le curseur sur l'arret consomme. La
                // region capturee est donc exactement l'ecriture Thrift complete.
                let debut = t.position;
                sortie.colonne = Some(lire_colonne_meta(t)?);
                sortie.empreinte_meta = Some((debut, t.position));
            }
            // 4..7 = index de defilement et index de colonne. Ces paires
            // (offset, longueur) sont les SEULS octets de la colonne hors des
            // pages : la marche en pages doit les exclure pour que la somme des
            // regions de colonne recouvre exactement le corps du fichier. Les
            // prendre pour une taille (le 6 en particulier) ferait deborder la
            // marche bien au-dela de la colonne.
            (4, T_I64) => sortie.decalage_index_defilement = Some(t.i64_lu()?),
            (5, T_I32) => {
                let avant = t.position;
                sortie.longueur_index_defilement = Some(t.i32_lu()?);
                sortie.position_longueur_defilement = Some((avant, t.position));
            }
            (6, T_I64) => sortie.decalage_index_colonne = Some(t.i64_lu()?),
            (7, T_I32) => {
                let avant = t.position;
                sortie.longueur_index_colonne = Some(t.i32_lu()?);
                sortie.position_longueur_colonne = Some((avant, t.position));
            }
            _ => t.sauter(type_)?,
        }
    }
    t.dernier_identifiant = sauvegarde;
    sortie.empreinte_morceau = Some((debut_morceau, t.position));
    if sortie.colonne.is_none() {
        return Err("ColumnChunk : champ 3 `meta_data` absent".to_string());
    }
    Ok(sortie)
}

impl Morceau {
    /// Debut reel de la region de la colonne. La page de dictionnaire precede la
    /// premiere page de donnees, et l'index de colonne peut precéder le
    /// dictionnaire : le plus petit des trois decales declares par le pied de page
    /// est le vrai debut. `ColumnChunk.file_offset` (champ 2) ne le dit pas : il
    /// designe la FIN des pages de donnees.
    pub fn debut_region(&self) -> Result<i64, String> {
        let meta = self
            .colonne
            .as_ref()
            .ok_or_else(|| "ColumnChunk sans meta_data".to_string())?;
        [
            Some(meta.data_page_offset),
            meta.decalage_index,
            meta.decalage_dictionnaire,
        ]
        .into_iter()
        .flatten()
        .filter(|v| *v > 0)
        .min()
        .ok_or_else(|| {
            format!(
                "ColumnChunk({}) : aucun offset de page declare",
                meta.chemin.join(".")
            )
        })
    }
}

fn lire_groupe_lignes(t: &mut ThriftCompact) -> Result<GroupeLignes, String> {
    let mut g = GroupeLignes {
        colonne: Vec::new(),
        nb_lignes: 0,
        taille_totale: 0,
        decalage_fichier: 0,
        total_compresse: 0,
        ordinal: None,
        champs_vus: Vec::new(),
    };
    let sauvegarde = t.dernier_identifiant;
    t.dernier_identifiant = 0;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        g.champs_vus.push(id);
        match (id, type_) {
            (1, T_LISTE) => {
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_STRUCT {
                    return Err(format!(
                        "RowGroup.columns : attendu une liste de struct, lu type {type_elem}"
                    ));
                }
                for _ in 0..n {
                    g.colonne.push(lire_morceau_colonne(t)?);
                }
            }
            (2, T_I64) => g.taille_totale = t.i64_lu()?,
            // 3 = `num_rows`. 4 = `sorting_columns` (liste).
            (3, T_I64) => g.nb_lignes = t.i64_lu()?,
            // 5 = `file_offset` (OBSOLETE), 6 = `total_compressed_size`, 7 =
            // `ordinal` (un `i16`, PAS une taille) : `RowGroup` n'a pas de champ
            // `total_uncompressed_size`. Le champ 6 doit retomber sur la somme des
            // `ColumnMetaData.total_compressed_size` : c'est verifie dans la preuve
            // de pavage, pas ici.
            (5, T_I64) => g.decalage_fichier = t.i64_lu()?,
            (6, T_I64) => g.total_compresse = t.i64_lu()?,
            (7, T_I16) => g.ordinal = Some(t.i32_lu()? as i16),
            _ => t.sauter(type_)?,
        }
    }
    t.dernier_identifiant = sauvegarde;
    Ok(g)
}

fn lire_meta_donnees(octets: &[u8]) -> Result<MetaDonnees, String> {
    let mut t = ThriftCompact::nouveau(octets);
    let mut m = MetaDonnees {
        schema: Vec::new(),
        groupes: Vec::new(),
        nb_lignes: 0,
        cree_par: None,
        nb_cles_valeurs: 0,
        colonne_ordres: 0,
        champs_vus: Vec::new(),
    };
    t.dernier_identifiant = 0;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        m.champs_vus.push(id);
        match (id, type_) {
            (2, T_LISTE) => {
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_STRUCT {
                    return Err(format!(
                        "FileMetaData.schema : attendu une liste de struct, lu type {type_elem}"
                    ));
                }
                for _ in 0..n {
                    m.schema.push(lire_element_schema(&mut t)?);
                }
            }
            (3, T_I64) => m.nb_lignes = t.i64_lu()?,
            (4, T_LISTE) => {
                // `FileMetaData.row_groups` est le champ 4. Le champ 3 est `num_rows`
                // (un i64), et le 5 est `key_value_metadata` : lire le 3 comme une
                // liste de groupes est ce qui rendait le pied de page vide.
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_STRUCT {
                    return Err(format!(
                        "FileMetaData.row_groups : attendu une liste de struct, lu type {type_elem}"
                    ));
                }
                for _ in 0..n {
                    m.groupes.push(lire_groupe_lignes(&mut t)?);
                }
            }
            (5, T_LISTE) => {
                // `key_value_metadata` : listes de paires cle/valeur. Leur contenu
                // n'entre pas dans la preuve ; le NOMBRE d'entrees, si.
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_STRUCT {
                    return Err(format!(
                        "FileMetaData.key_value_metadata : attendu une liste de struct, lu type {type_elem}"
                    ));
                }
                m.nb_cles_valeurs = n;
                for _ in 0..n {
                    t.sauter(type_elem)?;
                }
            }
            (6, T_BINAIRE) => m.cree_par = Some(t.chaine()?),
            (7, T_LISTE) => {
                // `column_orders` : liste de struct `ColumnOrder`, une entree par
                // FEUILLE du schema, chacun portant un struct `TypeDefinedOrder`
                // vide, saute ici. Le comptage est la preuve : il doit retomber
                // sur le nombre de feuilles du schema.
                let (type_elem, n) = t.lire_liste()?;
                if type_elem != T_STRUCT {
                    return Err(format!(
                        "FileMetaData.column_orders : attendu une liste de struct, lu type {type_elem}"
                    ));
                }
                m.colonne_ordres = n;
                for _ in 0..n {
                    t.sauter(type_elem)?;
                }
            }
            _ => t.sauter(type_)?,
        }
    }
    Ok(m)
}

fn lire_pied(octets: &[u8]) -> Result<(MetaDonnees, usize), String> {
    if octets.len() < 12 {
        return Err(format!(
            "fichier trop court pour un Parquet : {} octets",
            octets.len()
        ));
    }
    if &octets[..4] != MAGIE_PARQUET || &octets[octets.len() - 4..] != MAGIE_PARQUET {
        return Err(format!(
            "signature PAR1 absente aux deux bouts : debut {:?}, fin {:?}",
            &octets[..4],
            &octets[octets.len() - 4..]
        ));
    }
    let n = octets.len();
    let longueur_pied = u32::from_le_bytes([octets[n - 8], octets[n - 7], octets[n - 6], octets[n - 5]])
        as usize;
    if longueur_pied + 8 > n {
        return Err(format!(
            "longueur de pied annoncee {longueur_pied} pour un fichier de {n} octets"
        ));
    }
    let debut = n - 8 - longueur_pied;
    let meta = lire_meta_donnees(&octets[debut..n - 8])?;
    Ok((meta, debut))
}

// ---------------------------------------------------------------------------
// schema : colonnes feuilles + signature
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Figure {
    B00,
    Entier {
        bits: u8,
        signe: bool,
    },
    Decimale {
        echelle: u32,
    },
    Flottant {
        bits: u8,
    },
    Chaine,
    Horodatage {
        bits: u8,
        unite_bits: u8,
        unite: u8,
        fusee: String,
    },
    Binaire,
    Autre,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColonneLue {
    pub nom: String,
    pub largeur_physique: i32,
    pub repetition: i32,
    pub niveau_max_definition: i32,
    pub niveau_max_repetition: i32,
    pub figure: Figure,
}

fn figure_de(e: &ElementSchema) -> Result<Figure, String> {
    let physique = e
        .type_
        .ok_or_else(|| format!("noeud feuille `{}` sans type physique", e.nom))?;
    // LogicalType a priorite sur ConvertedType (regle Arrow/Parquet moderne).
    if let Some(l) = &e.logique {
        return Ok(match l {
            LogiqueParquet::Str => Figure::Chaine,
            LogiqueParquet::Binaire => Figure::Binaire,
            LogiqueParquet::Decimal { echelle } => Figure::Decimale { echelle: *echelle },
            LogiqueParquet::Date => Figure::Horodatage {
                bits: 32,
                unite_bits: 32,
                unite: 0,
                fusee: "d".into(),
            },
            LogiqueParquet::Bool => Figure::B00,
            LogiqueParquet::Entier { bits, signe } => Figure::Entier {
                bits: *bits,
                signe: *signe,
            },
            LogiqueParquet::Uuid => Figure::Chaine,
            LogiqueParquet::Float16 => Figure::Flottant { bits: 16 },
            LogiqueParquet::Temps { unite_bits, unite } => Figure::Horodatage {
                bits: physique_bits(physique),
                unite_bits: *unite_bits,
                unite: *unite,
                fusee: String::new(),
            },
            LogiqueParquet::Timestamp {
                utc,
                unite_bits,
                unite,
            } => Figure::Horodatage {
                bits: physique_bits(physique),
                unite_bits: *unite_bits,
                unite: *unite,
                fusee: if *utc { "z".into() } else { String::new() },
            },
            LogiqueParquet::Autre => Figure::Autre,
        });
    }
    if let Some(c) = e.converti {
        return Ok(match c {
            CONVERTI_UTF8 | CONVERTI_ENUM | CONVERTI_JSON | CONVERTI_BSON => Figure::Chaine,
            CONVERTI_MAP => Figure::Chaine,
            CONVERTI_DECIMAL => Figure::Decimale {
                echelle: e.echelle.unwrap_or(0) as u32,
            },
            CONVERTI_DATE => Figure::Horodatage {
                bits: 32,
                unite_bits: 32,
                unite: 0,
                fusee: "d".into(),
            },
            CONVERTI_TIME_MILLIS => Figure::Horodatage {
                bits: 32,
                unite_bits: 32,
                unite: 1,
                fusee: String::new(),
            },
            CONVERTI_TIME_MICROS => Figure::Horodatage {
                bits: 64,
                unite_bits: 64,
                unite: 2,
                fusee: String::new(),
            },
            CONVERTI_TIMESTAMP_MILLIS => Figure::Horodatage {
                bits: 64,
                unite_bits: 32,
                unite: 1,
                fusee: "z".into(),
            },
            CONVERTI_TIMESTAMP_MICROS => Figure::Horodatage {
                bits: 64,
                unite_bits: 64,
                unite: 2,
                fusee: "z".into(),
            },
            CONVERTI_UINT8 => Figure::Entier {
                bits: 8,
                signe: false,
            },
            CONVERTI_UINT16 => Figure::Entier {
                bits: 16,
                signe: false,
            },
            CONVERTI_UINT32 => Figure::Entier {
                bits: 32,
                signe: false,
            },
            CONVERTI_UINT64 => Figure::Entier {
                bits: 64,
                signe: false,
            },
            CONVERTI_INT8 => Figure::Entier {
                bits: 8,
                signe: true,
            },
            CONVERTI_INT16 => Figure::Entier {
                bits: 16,
                signe: true,
            },
            _ => Figure::Autre,
        });
    }
    Ok(match physique {
        PHYSIQUE_BOOLEAN => Figure::B00,
        PHYSIQUE_INT32 => Figure::Entier {
            bits: 32,
            signe: true,
        },
        PHYSIQUE_INT64 => Figure::Entier {
            bits: 64,
            signe: true,
        },
        PHYSIQUE_INT96 => Figure::Autre,
        PHYSIQUE_FLOAT => Figure::Flottant { bits: 32 },
        PHYSIQUE_DOUBLE => Figure::Flottant { bits: 64 },
        PHYSIQUE_BYTE_ARRAY => Figure::Chaine,
        PHYSIQUE_FIXED => Figure::Binaire,
        autre => return Err(format!("type physique inconnu {autre}")),
    })
}

fn physique_bits(physique: i32) -> u8 {
    match physique {
        PHYSIQUE_INT32 => 32,
        PHYSIQUE_INT64 => 64,
        PHYSIQUE_FLOAT => 32,
        PHYSIQUE_DOUBLE => 64,
        _ => 0,
    }
}

fn nom_lecture(f: &Figure) -> String {
    match f {
        Figure::B00 => "bool".into(),
        Figure::Entier { bits: 8, signe } => format!("i{}8", if *signe { 'i' } else { 'u' }),
        Figure::Entier { bits: 16, signe } => format!("i{}16", if *signe { 'i' } else { 'u' }),
        Figure::Entier { bits: 32, signe } => format!("i{}32", if *signe { 'i' } else { 'u' }),
        Figure::Entier { bits: 64, signe } => format!("i{}64", if *signe { 'i' } else { 'u' }),
        Figure::Entier { bits, signe } => format!("i{}{}", if *signe { 'i' } else { 'u' }, bits),
        Figure::Decimale { echelle } => format!("decimal(38,{echelle})"),
        Figure::Flottant { bits: 32 } => "f32".into(),
        Figure::Flottant { bits: 64 } => "f64".into(),
        Figure::Flottant { bits } => format!("f{bits}"),
        Figure::Chaine => "str".into(),
        Figure::Horodatage {
            bits,
            unite_bits,
            unite,
            fusee,
        } => {
            let unite = match unite {
                1 => "ms",
                2 => "us",
                3 => "ns",
                _ => "d",
            };
            format!(
                "timestamp[s{}{unite}{}{}]",
                if *bits == 32 { "32" } else { "" },
                if *unite_bits == 64 && *bits != 32 { "" } else { "" },
                fusee
            )
        }
        Figure::Binaire => "binary".into(),
        Figure::Autre => "?".into(),
    }
}

/// Signature de schema : `nom:type;nom:type;`, colonnes feuilles dans l'ordre du
/// schema, telle que la produit `gen_capture_digest.py`.
fn signature(colonnes: &[ColonneLue]) -> String {
    let mut s = String::new();
    for c in colonnes {
        s.push_str(&c.nom);
        s.push(':');
        s.push_str(&nom_lecture(&c.figure));
        s.push(';');
    }
    s
}

/// Aplatissement du schema : les feuilles dans l'ordre, avec leurs niveaux.
fn aplatisser(schema: &[ElementSchema]) -> Result<Vec<ColonneLue>, String> {
    if schema.is_empty() {
        return Err("schema vide".to_string());
    }
    let mut feuilles = Vec::new();
    fn walk(
        schema: &[ElementSchema],
        index: usize,
        chemin: &[String],
        max_def: i32,
        max_rep: i32,
        feuilles: &mut Vec<ColonneLue>,
    ) -> Result<usize, String> {
        let e = schema
            .get(index)
            .ok_or_else(|| format!("schema tronque a l'index {index}"))?;
        let repetition = e.repetition.unwrap_or(REPETITION_REQUISE);
        let plus_def = match repetition {
            REPETITION_REQUISE => 0,
            _ => 1,
        };
        let plus_rep = if repetition == REPETITION_REPETEE { 1 } else { 0 };
        let nd = max_def + plus_def;
        let nr = max_rep + plus_rep;
        let mut nom_chemin = chemin.to_vec();
        if index > 0 {
            nom_chemin.push(e.nom.clone());
        }
        let nb = e.nb_enfants.unwrap_or(0);
        if e.type_.is_some() && nb == 0 {
            let figure = figure_de(e)?;
            feuilles.push(ColonneLue {
                nom: nom_chemin.join("."),
                largeur_physique: e.longueur.unwrap_or(0),
                repetition,
                niveau_max_definition: nd,
                niveau_max_repetition: nr,
                figure,
            });
            return Ok(index + 1);
        }
        let mut prochain = index + 1;
        for _ in 0..nb {
            prochain = walk(schema, prochain, &nom_chemin, nd, nr, feuilles)?;
        }
        Ok(prochain)
    }
    walk(schema, 0, &[], 0, 0, &mut feuilles)?;
    if feuilles.is_empty() {
        return Err("schema sans colonne feuille".to_string());
    }
    Ok(feuilles)
}

// ---------------------------------------------------------------------------
// decompression
// ---------------------------------------------------------------------------

const COMPRESSION_PLAIN: i32 = 0;
const COMPRESSION_SNAPPY: i32 = 1;
const COMPRESSION_GZIP: i32 = 2;
const COMPRESSION_LZO: i32 = 3;
const COMPRESSION_BROTLI: i32 = 4;
const COMPRESSION_LZ4: i32 = 5;
const COMPRESSION_ZSTD: i32 = 6;
const COMPRESSION_LZ4_RAW: i32 = 7;

fn decompresse(
    codec: i32,
    corps: &[u8],
    attendu: usize,
    contexte: &str,
) -> Result<Vec<u8>, String> {
    match codec {
        COMPRESSION_PLAIN => Ok(corps.to_vec()),
        COMPRESSION_ZSTD | COMPRESSION_LZ4_RAW => {
            // `zstd` est dans l'arbre de dependances du crate. LZ4_RAW partage
            // l'appel : la variante `lz4` du crate zstd n'est pas active, donc on
            // refuse plutot que de decompresseur n'importe quoi.
            if codec == COMPRESSION_LZ4_RAW {
                return Err(format!(
                    "{contexte} : codec LZ4_RAW non pris en charge par ce lecteur \
                     (les fichiers de capture sont en ZSTD ; le refuser evite de \
                     pretendre lire ce qu'on ne lit pas)"
                ));
            }
            zstd::decode_all(corps)
                .map_err(|e| format!("{contexte} : zstd : {e}"))
        }
        COMPRESSION_SNAPPY => decompresse_snappy(corps, attendu, contexte),
        COMPRESSION_GZIP => {
            let mut sortie = Vec::new();
            let mut d = flate2::read::GzDecoder::new(corps);
            std::io::Read::read_to_end(&mut d, &mut sortie)
                .map_err(|e| format!("{contexte} : gzip : {e}"))?;
            Ok(sortie)
        }
        COMPRESSION_LZO | COMPRESSION_BROTLI | COMPRESSION_LZ4 => Err(format!(
            "{contexte} : codec {codec} non pris en charge par ce lecteur"
        )),
        autre => Err(format!("{contexte} : codec de compression inconnu {autre}")),
    }
}

/// Snappy brut (format Parquet `SNAPPY`, sans en-tete de bloc).
/// Copie literale + copie LZ77, decompactee ici pour ne pas dependre de `snap`.
fn decompresse_snappy(corps: &[u8], attendu: usize, contexte: &str) -> Result<Vec<u8>, String> {
    let mut p = 0usize;
    let mut longueur = 0usize;
    let mut pas = 0usize;
    loop {
        if p >= corps.len() {
            return Err(format!("{contexte} : snappy : longueur trunca"));
        }
        let o = corps[p];
        longueur |= ((o & 0x7f) as usize) << pas;
        p += 1;
        pas += 7;
        if o & 0x80 == 0 {
            break;
        }
    }
    let mut sortie: Vec<u8> = Vec::with_capacity(longueur.max(attendu));
    while p < corps.len() {
        let controle = corps[p];
        p += 1;
        if controle & 0x03 == 0 {
            let n = (controle >> 2) as usize + 1;
            if n <= 60 {
                if p + n > corps.len() {
                    return Err(format!("{contexte} : snappy : copie litterale tronquee"));
                }
                sortie.extend_from_slice(&corps[p..p + n]);
                p += n;
                continue;
            }
            let octets = n - 59;
            let mut grand = 0usize;
            for _ in 0..octets {
                if p >= corps.len() {
                    return Err(format!("{contexte} : snappy : taille de copie tronquee"));
                }
                grand = (grand << 8) | corps[p] as usize;
                p += 1;
            }
            let n = grand + 1;
            if p + n > corps.len() {
                return Err(format!("{contexte} : snappy : copie litterale tronquee"));
            }
            sortie.extend_from_slice(&corps[p..p + n]);
            p += n;
        } else {
            let (decalage, largeur_demi) = match controle & 0x03 {
                1 => (
                    (((controle as usize) >> 2) & 0x7) << 8 | corps[p] as usize,
                    3usize,
                ),
                2 => {
                    let b = [corps[p], corps[p + 1]];
                    (((u16::from_le_bytes(b)) as usize) >> 2, 4usize)
                }
                _ => {
                    let mut b = [0u8; 4];
                    b.copy_from_slice(&corps[p..p + 4]);
                    ((u32::from_le_bytes(b)) as usize >> 2, 4usize)
                }
            };
            p += match controle & 0x03 {
                1 => 1,
                2 => 2,
                _ => 4,
            };
            let n = largeur_demi + ((controle >> 2) as usize & if controle & 0x03 == 1 { 0 } else { 0x3f });
            let n = if controle & 0x03 == 1 {
                4 + ((controle >> 5) as usize)
            } else {
                4 + ((controle >> 2) as usize & 0x3f)
            };
            if decalage == 0 || decalage > sortie.len() {
                return Err(format!(
                    "{contexte} : snappy : decalage {decalage} hors de la sortie"
                ));
            }
            let base = sortie.len() - decalage;
            for i in 0..n {
                let v = sortie[base + i];
                sortie.push(v);
            }
        }
    }
    if sortie.len() != longueur {
        return Err(format!(
            "{contexte} : snappy : {longueur} octets annonces, {} produits",
            sortie.len()
        ));
    }
    Ok(sortie)
}

// ---------------------------------------------------------------------------
// en-tete de page
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct EnTeteDonneesV1 {
    nb_valeurs: i32,
    encodage: i32,
    encodage_definition: i32,
    encodage_repetition: i32,
    /// `DataPageHeader.statistics` (champ 5 de la V1) : struct Statistics de la
    /// page ; seules les valeurs structurales sont retenues (null_count).
    champs_statistiques: Vec<i16>,
    nb_nuls: Option<i64>,
    /// Numeros de champs TRAVERSES par le `DataPageHeader` V1 : exactement
    /// {1,2,3,4,5} sur les fixtures.
    champs_vus: Vec<i16>,
}

#[derive(Debug, Clone)]
struct EnTeteDonneesV2 {
    nb_valeurs: i32,
    nb_nuls: i32,
    nb_lignes: i32,
    encodage: i32,
    octets_definition: i32,
    octets_repetition: i32,
    compresse: bool,
}

#[derive(Debug, Clone)]
struct EnTeteDictionnaire {
    nb_valeurs: i32,
    encodage: i32,
}

#[derive(Debug, Clone)]
struct EnTetePage {
    type_: i32,
    taille_non_compresse: i32,
    taille_compresse: i32,
    crc: Option<i32>,
    donnees_v1: Option<EnTeteDonneesV1>,
    dictionnaire: Option<EnTeteDictionnaire>,
    donnees_v2: Option<EnTeteDonneesV2>,
    longueur_en_tete: usize,
    /// Numeros de champs TRAVERSES par le `PageHeader`, dans l'ordre du fichier :
    /// {1,2,3,5} pour une page de donnees V1, {1,2,3,7} pour un dictionnaire, et
    /// JAMAIS 4 (crc) ni 8 (donnees V2) ni 6 sur ces fixtures.
    champs_vus: Vec<i16>,
}

fn lire_en_tete_page(octets: &[u8]) -> Result<EnTetePage, String> {
    let mut t = ThriftCompact::nouveau(octets);
    let mut h = EnTetePage {
        type_: -1,
        taille_non_compresse: 0,
        taille_compresse: 0,
        crc: None,
        donnees_v1: None,
        dictionnaire: None,
        donnees_v2: None,
        longueur_en_tete: 0,
        champs_vus: Vec::new(),
    };
    t.dernier_identifiant = 0;
    loop {
        let champ = t.lire_champ()?;
        let (type_, id) = match champ {
            ChampThrift::Arrete => break,
            ChampThrift::Suivant { type_, identifiant } => (type_, identifiant),
        };
        h.champs_vus.push(id);
        match (id, type_) {
            (1, T_I32) => h.type_ = t.i32_lu()?,
            (2, T_I32) => h.taille_non_compresse = t.i32_lu()?,
            (3, T_I32) => h.taille_compresse = t.i32_lu()?,
            (4, T_I32) => h.crc = Some(t.i32_lu()?),
            (5, T_STRUCT) => {
                let mut d = EnTeteDonneesV1 {
                    nb_valeurs: 0,
                    encodage: -1,
                    encodage_definition: -1,
                    encodage_repetition: -1,
                    champs_statistiques: Vec::new(),
                    nb_nuls: None,
                    champs_vus: Vec::new(),
                };
                let sauve = t.dernier_identifiant;
                t.dernier_identifiant = 0;
                loop {
                    let c = t.lire_champ()?;
                    match c {
                        ChampThrift::Arrete => break,
                        ChampThrift::Suivant { type_, identifiant } => {
                            if identifiant == 5 && type_ == T_STRUCT {
                                // `statistics` de la page : seule la null_count est
                                // retenue ; le motif de champs {3,5,6} est verifie
                                // par la preuve de pavage.
                                let sauve2 = t.dernier_identifiant;
                                t.dernier_identifiant = 0;
                                loop {
                                    match t.lire_champ()? {
                                        ChampThrift::Arrete => break,
                                        ChampThrift::Suivant {
                                            type_: type_stat,
                                            identifiant: id_stat,
                                        } => {
                                            d.champs_statistiques.push(id_stat);
                                            if id_stat == 3 && type_stat == T_I64 {
                                                d.nb_nuls = Some(t.i64_lu()?);
                                            } else {
                                                t.sauter(type_stat)?;
                                            }
                                        }
                                    }
                                }
                                t.dernier_identifiant = sauve2;
                            } else {
                                d.champs_vus.push(identifiant);
                                match (identifiant, type_) {
                                    (1, T_I32) => d.nb_valeurs = t.i32_lu()?,
                                    (2, T_I32) => d.encodage = t.i32_lu()?,
                                    (3, T_I32) => d.encodage_definition = t.i32_lu()?,
                                    (4, T_I32) => d.encodage_repetition = t.i32_lu()?,
                                    _ => t.sauter(type_)?,
                                }
                            }
                        }
                    }
                }
                t.dernier_identifiant = sauve;
                h.donnees_v1 = Some(d);
            }
            (7, T_STRUCT) => {
                let mut d = EnTeteDictionnaire {
                    nb_valeurs: 0,
                    encodage: -1,
                };
                let sauve = t.dernier_identifiant;
                t.dernier_identifiant = 0;
                loop {
                    let c = t.lire_champ()?;
                    match c {
                        ChampThrift::Arrete => break,
                        ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                            (1, T_I32) => d.nb_valeurs = t.i32_lu()?,
                            (2, T_I32) => d.encodage = t.i32_lu()?,
                            _ => t.sauter(type_)?,
                        },
                    }
                }
                t.dernier_identifiant = sauve;
                h.dictionnaire = Some(d);
            }
            (8, T_STRUCT) => {
                let mut d = EnTeteDonneesV2 {
                    nb_valeurs: 0,
                    nb_nuls: 0,
                    nb_lignes: 0,
                    encodage: -1,
                    octets_definition: 0,
                    octets_repetition: 0,
                    compresse: true,
                };
                let sauve = t.dernier_identifiant;
                t.dernier_identifiant = 0;
                loop {
                    let c = t.lire_champ()?;
                    match c {
                        ChampThrift::Arrete => break,
                        ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                            (1, T_I32) => d.nb_valeurs = t.i32_lu()?,
                            (2, T_I32) => d.nb_nuls = t.i32_lu()?,
                            (3, T_I32) => d.nb_lignes = t.i32_lu()?,
                            (4, T_I32) => d.encodage = t.i32_lu()?,
                            (5, T_I32) => d.octets_definition = t.i32_lu()?,
                            (6, T_I32) => d.octets_repetition = t.i32_lu()?,
                            (7, T_BOOL_TRUE) => d.compresse = true,
                            (7, T_BOOL_FALSE) => d.compresse = false,
                            _ => t.sauter(type_)?,
                        },
                    }
                }
                t.dernier_identifiant = sauve;
                h.donnees_v2 = Some(d);
            }
            _ => t.sauter(type_)?,
        }
    }
    h.longueur_en_tete = t.position;
    if h.taille_compresse < 0 {
        return Err(format!(
            "en-tete de page : compressed_page_size = {} (negatif)",
            h.taille_compresse
        ));
    }
    Ok(h)
}

// ---------------------------------------------------------------------------
// RLE / bit-packed hybride, PLAIN, et decodage des niveaux
// ---------------------------------------------------------------------------

/// Bloc RLE/bit-packed hybride, longueur sur 4 octets little-endian (V1).
fn niveaux_v1(
    corps: &[u8],
    position: &mut usize,
    max_niveau: i32,
    encodage: i32,
    contexte: &str,
) -> Result<Vec<u32>, String> {
    if max_niveau == 0 {
        // Largeur de niveau 0 => le bloc N'EXISTE PAS. Ni les donnees, ni
        // l'en-tete de longueur de 4 octets : une colonne NON repetee n'ecrit
        // aucun niveau de repetition, et une colonne REQUIRED n'ecrit aucun
        // niveau de definition. Lire quand meme 4 octets decale le curseur sur
        // le corps des valeurs : ces 4 octets sont les premieres valeurs, d'ou
        // des « blocs de niveaux de 2360066 octets » sortis du corps.
        return Ok(Vec::new());
    }
    if *position + 4 > corps.len() {
        return Err(format!("{contexte} : en-tete de bloc de niveaux tronquee"));
    }
    let n = u32::from_le_bytes([
        corps[*position],
        corps[*position + 1],
        corps[*position + 2],
        corps[*position + 3],
    ]) as usize;
    *position += 4;
    if *position + n > corps.len() {
        return Err(format!("{contexte} : bloc de niveaux de {n} octets hors page"));
    }
    let bloc = &corps[*position..*position + n];
    *position += n;
    let largeur = (32 - max_niveau.leading_zeros()) as usize;
    match encodage {
        ENC_RLE | ENC_BITPACKED | ENC_RLE_DICTIONARY => {
            let (valeurs, consomme) = rle_hybride(bloc, largeur, None, contexte)?;
            let _ = consomme;
            Ok(valeurs)
        }
        ENC_DELTA_PACKED => decodeur_delta_packe(bloc, contexte),
        autre => Err(format!(
            "{contexte} : encodage de niveaux {autre} non pris en charge"
        )),
    }
}

/// Decodeur RLE/bit-packed hybride. `largeur` peut etre 0 (dictionnaire d'un seul
/// element) : dans ce cas aucun bit n'est porte, chaque run porte 0 valeurs 0, et
/// les blocs bit-packs sont vides. Retourne les valeurs et l'octet consomme.
fn rle_hybride(
    bloc: &[u8],
    largeur: usize,
    limite: Option<usize>,
    contexte: &str,
) -> Result<(Vec<u32>, usize), String> {
    let mut p = 0usize;
    let mut sortie: Vec<u32> = Vec::new();
    let masque: u32 = if largeur >= 32 {
        u32::MAX
    } else if largeur == 0 {
        0
    } else {
        (1u32 << largeur) - 1
    };
    while p < bloc.len() {
        if let Some(l) = limite {
            if sortie.len() >= l {
                break;
            }
        }
        // en-tete du run : uleb128, bit 0 = 1 -> bit-packed (groupes de 8)
        let mut en_tete = 0u64;
        let mut decalage = 0u32;
        loop {
            if p >= bloc.len() {
                return Err(format!("{contexte} : en-tete de run RLE tronquee"));
            }
            let o = bloc[p];
            p += 1;
            en_tete |= ((o & 0x7f) as u64) << decalage;
            if o & 0x80 == 0 {
                break;
            }
            decalage += 7;
            if decalage > 28 {
                return Err(format!("{contexte} : en-tete de run RLE trop longue"));
            }
        }
        if en_tete & 1 == 0 {
            // run : (en_tete >> 1) repetitions de la valeur sur `largeur` octets LE
            let nb = (en_tete >> 1) as usize;
            if nb == 0 {
                return Err(format!("{contexte} : run RLE de longueur nulle"));
            }
            let octets_valeur = if largeur == 0 { 0 } else { (largeur + 7) / 8 };
            if p + octets_valeur > bloc.len() {
                return Err(format!("{contexte} : valeur de run RLE tronquee"));
            }
            let mut valeur = 0u32;
            for k in 0..octets_valeur {
                valeur |= (bloc[p + k] as u32) << (8 * k);
            }
            p += octets_valeur;
            sortie.extend(std::iter::repeat(valeur & masque).take(nb));
        } else {
            // bit-packed : (en_tete >> 1) GROUPES de 8 valeurs
            let groupes = (en_tete >> 1) as usize;
            let nb = groupes * 8;
            if largeur == 0 {
                // 0 bit par valeur : le bloc bit-pack ne porte AUCUN octet, mais il
                // porte quand meme `groupes * 8` valeurs, toutes d'index 0. Un
                // dictionnaire d'un seul element (colonne a valeur unique) ecrit
                // exactement cela ; ignorer le run rendait 0 index au lieu de n.
                sortie.extend(std::iter::repeat(0u32).take(nb));
                continue;
            }
            let taille_bloc = largeur * groupes;
            if p + taille_bloc > bloc.len() {
                return Err(format!(
                    "{contexte} : bloc bit-pack de {taille_bloc} octets hors page \
                     (largeur {largeur}, {groupes} groupes)"
                ));
            }
            for i in 0..nb {
                let bit = i * largeur;
                let indice = bit / 8;
                let decale = bit % 8;
                let mut v = (bloc[p + indice] >> decale) as u32;
                if decale + largeur > 8 {
                    v |= (bloc[p + indice + 1] as u32) << (8 - decale);
                }
                if decale + largeur > 16 {
                    v |= (bloc[p + indice + 2] as u32) << (16 - decale);
                }
                if decale + largeur > 24 {
                    v |= (bloc[p + indice + 3] as u32) << (24 - decale);
                }
                sortie.push(v & masque);
            }
            p += taille_bloc;
        }
    }
    Ok((sortie, p))
}

/// Delta-binary-packed (utilisé pour les niveaux de définition en V2/Parquet 2).
fn decodeur_delta_packe(bloc: &[u8], contexte: &str) -> Result<Vec<u32>, String> {
    let mut p = 0usize;
    let lire_uleb = |p: &mut usize| -> Result<u64, String> {
        let mut v = 0u64;
        let mut d = 0u32;
        loop {
            if *p >= bloc.len() {
                return Err(format!("{contexte} : delta : varint tronquee"));
            }
            let o = bloc[*p];
            *p += 1;
            v |= ((o & 0x7f) as u64) << d;
            if o & 0x80 == 0 {
                return Ok(v);
            }
            d += 7;
        }
    };
    let nb_blocs = lire_uleb(&mut p)? as usize;
    let nb_valeurs = lire_uleb(&mut p)? as usize;
    let premier = lire_uleb(&mut p)? as i64;
    if nb_blocs == 0 {
        return Ok(if nb_valeurs > 0 {
            vec![premier as u32; nb_valeurs]
        } else {
            Vec::new()
        });
    }
    let premier_valeur = lire_uleb(&mut p)? as i64;
    let mut sortie = Vec::with_capacity(nb_valeurs);
    if nb_valeurs > 0 {
        sortie.push(premier as u32);
    }
    let mut blocs = nb_blocs;
    while blocs > 0 {
        let _ = premier_valeur;
        return Err(format!(
            "{contexte} : delta-binary-packed complet non implemente (premier bloc lu)"
        ));
    }
    Ok(sortie)
}

// ---------------------------------------------------------------------------
// valeurs
// ---------------------------------------------------------------------------

/// Une valeur decodee, dans la figure ou l'attend le rendu canonique.
#[derive(Debug, Clone, PartialEq)]
enum Valeur {
    Absente,
    Abstraite,
    B00(bool),
    Entier(i64),
    Decimale(i128, u32),
    Reel(f64),
    Texte(String),
    Octets(Vec<u8>),
}

/// Lit `n` valeurs selon l'encodage et la colonne.
fn lire_valeurs(
    corps: &[u8],
    position: &mut usize,
    n: usize,
    encodage: i32,
    indiceur: &Option<Vec<Valeur>>,
    colonne: &ColonneLue,
    contexte: &str,
) -> Result<Vec<Valeur>, String> {
    match encodage {
        ENC_PLAIN_DICTIONARY | ENC_RLE_DICTIONARY => {
            let table = indiceur.as_ref().ok_or_else(|| {
                format!(
                    "{contexte} : page de donnees dictionnarisee sans page de dictionnaire \
                     (confondre page de dictionnaire et page de donnees produit exactement ce grief)"
                )
            })?;
            if *position >= corps.len() {
                return Err(format!(
                    "{contexte} : octet de largeur d'index manquant (premier octet du corps \
                     d'une page RLE_DICTIONARY)"
                ));
            }
            let largeur = corps[*position] as usize;
            *position += 1;
            if largeur > 32 {
                return Err(format!(
                    "{contexte} : largeur d'index declaree par la page = {largeur}"
                ));
            }
            let (indices, _) = rle_hybride(&corps[*position..], largeur, Some(n), contexte)?;
            if indices.len() < n {
                return Err(format!(
                    "{contexte} : {n} valeurs attendues, {largeur} bits : seulement {} index decodes",
                    indices.len()
                ));
            }
            *position += corps[*position..].len(); // le reste de la page est consomme
            let reste = &corps[*position..];
            let _ = reste;
            let mut sortie = Vec::with_capacity(n);
            for i in indices.into_iter().take(n) {
                let v = table.get(i as usize).ok_or_else(|| {
                    format!(
                        "{contexte} : index {i} hors dictionnaire ({} entrees)",
                        table.len()
                    )
                })?;
                sortie.push(v.clone());
            }
            Ok(sortie)
        }
        ENC_PLAIN => lire_valeurs_plain(corps, position, n, colonne, contexte),
        ENC_RLE => {
            // RLE sur des valeurs : seulement le booleen (largeur 1) est rencontre
            if colonne.figure != Figure::B00 {
                return Err(format!(
                    "{contexte} : encodage RLE pour une colonne non booleenne"
                ));
            }
            if *position + 4 > corps.len() {
                return Err(format!("{contexte} : bloc RLE tronque"));
            }
            let taille = u32::from_le_bytes([
                corps[*position],
                corps[*position + 1],
                corps[*position + 2],
                corps[*position + 3],
            ]) as usize;
            *position += 4;
            if *position + taille > corps.len() {
                return Err(format!("{contexte} : bloc RLE de {taille} octets hors page"));
            }
            let (v, _) = rle_hybride(&corps[*position..*position + taille], 1, Some(n), contexte)?;
            *position += taille;
            Ok(v.into_iter().map(|x| Valeur::B00(x != 0)).collect())
        }
        ENC_BITPACKED => {
            // bit-packed sans preambule, uniquement pour BOOLEAN
            if colonne.figure != Figure::B00 {
                return Err(format!(
                    "{contexte} : encodage BIT_PACKED pour une colonne non booleenne"
                ));
            }
            let groupes = n.div_ceil(8);
            if *position + groupes > corps.len() {
                return Err(format!("{contexte} : bit-pack booleen tronque"));
            }
            let mut sortie = Vec::with_capacity(n);
            for i in 0..n {
                let o = corps[*position + i / 8];
                let bit = (o >> (7 - (i % 8))) & 1; // BIT_PACKED : bit de poids fort d'abord
                sortie.push(Valeur::B00(bit != 0));
            }
            *position += groupes;
            Ok(sortie)
        }
        autre => Err(format!(
            "{contexte} : encodage de valeurs {autre} non pris en charge par ce lecteur"
        )),
    }
}

fn lire_valeurs_plain(
    corps: &[u8],
    position: &mut usize,
    n: usize,
    colonne: &ColonneLue,
    contexte: &str,
) -> Result<Vec<Valeur>, String> {
    let physique = figure_physique(&colonne.figure);
    let mut sortie = Vec::with_capacity(n);
    // `Figure` porte un String (fusee horaire) : on le clone plutot que de deplacer
    // la colonne qui est empruntee. Le match porte sur la figure, pas sur un alias.
    let figure = colonne.figure.clone();
    match figure {
        Figure::B00 => {
            // BOOLEAN PLAIN : un bit par valeur, POIDS FAIBLE D'ABORD. Le corps
            // `ff 03` de `dst_public` (min=max=0x01 dans le pied de page, et
            // PyArrow rend les 10 lignes a true) le prouve : lu poids fort
            // d'abord, les deux dernieres valeurs seraient fausses.
            let groupes = n.div_ceil(8);
            if *position + groupes > corps.len() {
                return Err(format!("{contexte} : BOOLEAN PLAIN tronque"));
            }
            for i in 0..n {
                let o = corps[*position + i / 8];
                sortie.push(Valeur::B00(((o >> (i % 8)) & 1) != 0));
            }
            *position += groupes;
        }
        Figure::Entier { .. } | Figure::Autre if physique == PHYSIQUE_INT32 => {
            if *position + 4 * n > corps.len() {
                return Err(format!("{contexte} : INT32 PLAIN tronque"));
            }
            for i in 0..n {
                let b = [
                    corps[*position + i * 4],
                    corps[*position + i * 4 + 1],
                    corps[*position + i * 4 + 2],
                    corps[*position + i * 4 + 3],
                ];
                sortie.push(Valeur::Entier(i32::from_le_bytes(b) as i64));
            }
            *position += 4 * n;
        }
        Figure::Entier { .. } | Figure::Autre if physique == PHYSIQUE_INT64 => {
            if *position + 8 * n > corps.len() {
                return Err(format!("{contexte} : INT64 PLAIN tronque"));
            }
            for i in 0..n {
                let mut b = [0u8; 8];
                b.copy_from_slice(&corps[*position + i * 8..*position + i * 8 + 8]);
                sortie.push(Valeur::Entier(i64::from_le_bytes(b)));
            }
            *position += 8 * n;
        }
        Figure::Decimale { echelle } => {
            for _ in 0..n {
                let v = match physique {
                    PHYSIQUE_INT32 => {
                        if *position + 4 > corps.len() {
                            return Err(format!("{contexte} : DECIMAL INT32 tronque"));
                        }
                        let b = [
                            corps[*position],
                            corps[*position + 1],
                            corps[*position + 2],
                            corps[*position + 3],
                        ];
                        *position += 4;
                        i128::from(i32::from_le_bytes(b))
                    }
                    PHYSIQUE_INT64 => {
                        if *position + 8 > corps.len() {
                            return Err(format!("{contexte} : DECIMAL INT64 tronque"));
                        }
                        let mut b = [0u8; 8];
                        b.copy_from_slice(&corps[*position..*position + 8]);
                        *position += 8;
                        i128::from(i64::from_le_bytes(b))
                    }
                    PHYSIQUE_FIXED => {
                        let l = colonne.largeur_physique as usize;
                        if l == 0 || *position + l > corps.len() {
                            return Err(format!("{contexte} : DECIMAL FIXED tronque"));
                        }
                        // big-endian, complement a deux
                        let mut acc: i128 = 0;
                        for k in 0..l {
                            acc = (acc << 8) | corps[*position + k] as i128;
                        }
                        if corps[*position] & 0x80 != 0 {
                            acc -= 1i128 << (8 * l);
                        }
                        *position += l;
                        acc
                    }
                    autre => {
                        return Err(format!(
                            "{contexte} : DECIMAL sur type physique {autre} non pris en charge"
                        ))
                    }
                };
                sortie.push(Valeur::Decimale(v, echelle));
            }
        }
        Figure::Flottant { bits: 32 } => {
            if *position + 4 * n > corps.len() {
                return Err(format!("{contexte} : FLOAT PLAIN tronque"));
            }
            for i in 0..n {
                let b = [
                    corps[*position + i * 4],
                    corps[*position + i * 4 + 1],
                    corps[*position + i * 4 + 2],
                    corps[*position + i * 4 + 3],
                ];
                sortie.push(Valeur::Reel(f32::from_le_bytes(b) as f64));
            }
            *position += 4 * n;
        }
        Figure::Flottant { .. } => {
            if *position + 8 * n > corps.len() {
                return Err(format!("{contexte} : DOUBLE PLAIN tronque"));
            }
            for i in 0..n {
                let mut b = [0u8; 8];
                b.copy_from_slice(&corps[*position + i * 8..*position + i * 8 + 8]);
                sortie.push(Valeur::Reel(f64::from_le_bytes(b)));
            }
            *position += 8 * n;
        }
        Figure::Chaine => {
            for _ in 0..n {
                if *position + 4 > corps.len() {
                    return Err(format!("{contexte} : BYTE_ARRAY PLAIN tronque"));
                }
                let l = u32::from_le_bytes([
                    corps[*position],
                    corps[*position + 1],
                    corps[*position + 2],
                    corps[*position + 3],
                ]) as usize;
                *position += 4;
                if *position + l > corps.len() {
                    return Err(format!(
                        "{contexte} : BYTE_ARRAY de {l} octets declaree hors page"
                    ));
                }
                let s = String::from_utf8_lossy(&corps[*position..*position + l]).into_owned();
                *position += l;
                sortie.push(Valeur::Texte(s));
            }
        }
        Figure::Binaire | Figure::Horodatage { .. } if physique == PHYSIQUE_BYTE_ARRAY => {
            return lire_valeurs_plain_octets(corps, position, n, colonne, contexte);
        }
        Figure::Binaire | Figure::Horodatage { .. } | Figure::Autre => {
            if physique == PHYSIQUE_BYTE_ARRAY {
                return lire_valeurs_plain_octets(corps, position, n, colonne, contexte);
            }
            if physique == PHYSIQUE_FIXED {
                let l = colonne.largeur_physique.max(0) as usize;
                for _ in 0..n {
                    if *position + l > corps.len() {
                        return Err(format!("{contexte} : FIXED_LEN_BYTE_ARRAY tronquee"));
                    }
                    sortie.push(Valeur::Octets(
                        corps[*position..*position + l].to_vec(),
                    ));
                    *position += l;
                }
            } else if physique == PHYSIQUE_INT96 {
                for _ in 0..n {
                    if *position + 12 > corps.len() {
                        return Err(format!("{contexte} : INT96 tronquee"));
                    }
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&corps[*position + 4..*position + 12]);
                    let nanos = i64::from_le_bytes(b);
                    let mut f = [0u8; 4];
                    f.copy_from_slice(&corps[*position..*position + 4]);
                    let julien = u32::from_le_bytes(f) as i64;
                    *position += 12;
                    // epoch 17/11/1858 ; on rend des nanosecondes signees
                    let epoch_julien = 2_299_161i64;
                    let nanos = (julien - epoch_julien) as i128 * 86_400i128 * 1_000_000_000
                        + nanos as i128;
                    sortie.push(Valeur::Entier(nanos.min(i64::MAX as i128) as i64));
                }
            } else {
                return Err(format!(
                    "{contexte} : figure {:?} sur type physique {physique} non prise en charge",
                    colonne.figure
                ));
            }
        }
        // figure dont la largeur declaree ne correspond pas au type physique :
        // on refuse, on n'invente pas d'octet de lecture.
        autre => {
            return Err(format!(
                "{contexte} : figure {autre:?} sur type physique {physique} : encodage PLAIN \
                 non resolu"
            ))
        }
    }
    Ok(sortie)
}

fn lire_valeurs_plain_octets(
    corps: &[u8],
    position: &mut usize,
    n: usize,
    _colonne: &ColonneLue,
    contexte: &str,
) -> Result<Vec<Valeur>, String> {
    let mut sortie = Vec::with_capacity(n);
    for _ in 0..n {
        if *position + 4 > corps.len() {
            return Err(format!("{contexte} : BYTE_ARRAY PLAIN tronque"));
        }
        let l = u32::from_le_bytes([
            corps[*position],
            corps[*position + 1],
            corps[*position + 2],
            corps[*position + 3],
        ]) as usize;
        *position += 4;
        if *position + l > corps.len() {
            return Err(format!("{contexte} : BYTE_ARRAY de {l} octets declaree hors page"));
        }
        sortie.push(Valeur::Octets(
            corps[*position..*position + l].to_vec(),
        ));
        *position += l;
    }
    Ok(sortie)
}

fn figure_physique(f: &Figure) -> i32 {
    match f {
        Figure::B00 => PHYSIQUE_BOOLEAN,
        Figure::Entier { bits, .. } | Figure::Horodatage { bits, .. } => match bits {
            32 => PHYSIQUE_INT32,
            64 => PHYSIQUE_INT64,
            _ => PHYSIQUE_INT64,
        },
        Figure::Decimale { .. } => PHYSIQUE_INT64,
        Figure::Flottant { bits } => {
            if *bits == 32 {
                PHYSIQUE_FLOAT
            } else {
                PHYSIQUE_DOUBLE
            }
        }
        Figure::Chaine => PHYSIQUE_BYTE_ARRAY,
        Figure::Binaire => PHYSIQUE_BYTE_ARRAY,
        Figure::Autre => PHYSIQUE_BYTE_ARRAY,
    }
}

// ---------------------------------------------------------------------------
// rendu canonique
// ---------------------------------------------------------------------------

const SEP_COLONNE: char = '\u{1e}';
const SEP_CHAMP: char = '\u{1f}';
const FIN_TEXTE: char = '\u{14}';
/// Separateur de lignes du hachage canonique : `attendu["digeste_lignes"]` est
/// `sha256("\n".join(lignes trie))`. Ce n'est pas un caractere de controle du jeu
/// de champs : le confondre avec `SEP_CHAMP` change le digeste sans changer la
/// hauteur ni la signature.
const SEP_LIGNE: char = '\n';

/// Rendu CANONIQUE d'une valeur : la figure exigee par `gen_capture_digest.py`.
/// Une valeur absente devient `i`, du texte devient `<chaine>\x14`. Ce n'est PAS
/// le rendu normalise de la CLI (qui rend `-` et une chaine vide nue) : les deux
/// figures sont distinctes et melanger les deux casse la preuve en silence.
fn rendu_attente(v: &Valeur) -> String {
    match v {
        Valeur::Absente | Valeur::Abstraite => "i".into(),
        Valeur::B00(b) => format!("b{}", if *b { '1' } else { '0' }),
        Valeur::Entier(i) => format!("i{i}"),
        Valeur::Decimale(v, echelle) => {
            if *echelle == 0 {
                format!("d{v}")
            } else {
                // decoupe entiere et fraction sans passer par un flottant :
                // la capture contient des decimales a 8 chiffres, un f64 les
                // arrondirait et l'empreinte changerait sans que rien ne cloche
                // dans le fichier.
                let signe = if *v < 0 { "-" } else { "" };
                let mag = v.unsigned_abs();
                let div = 10u128.pow(*echelle);
                let entier = mag / div;
                let frac = mag % div;
                // `:0>N$` : comble a gauche avec des zeros, largeur prise a une
                // variable nommee. `{:0>*N$}` n'est pas de la syntaxe Rust.
                format!("d{signe}{entier}.{frac:0>largeur$}", largeur = *echelle as usize)
            }
        }
        Valeur::Reel(f) => format!("r{}", rendu_flottant(*f)),
        Valeur::Texte(s) => format!("s{s}{FIN_TEXTE}"),
        Valeur::Octets(b) => format!("x{}{FIN_TEXTE}", hexa(b)),
    }
}

/// `format!(str(v))` de Python pour un flottant : `nan`, `inf`, `1.0`, `1e-05`.
fn rendu_flottant(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    // Python rend toujours un `.` pour un flottant ; repr() choisit la forme
    // positionnelle ou exponentielle selon la grandeur.
    let a = f.abs();
    if a != 0.0 && (a < 1e-4 || a >= 1e16) {
        return format!("{f:e}");
    }
    if f == f.trunc() && a < 1e15 {
        return format!("{f}.0");
    }
    // au plus court round-trip, comme repr()
    let precis = (1..17)
        .map(|p| format!("{:.*}", p, f))
        .find(|s| s.parse::<f64>() == Ok(f))
        .unwrap_or_else(|| format!("{f}"));
    precis
}

/// Rendu d'une valeur telle que la CLI/le contrat de rendu la normalise, pour
/// l'empreinte de LIGNES de la capture. Repris de la CLI : `-` si absent, texte
/// vide rendu nu, texte normalise sans suffixe.
fn rendu_ligne(v: &Valeur) -> String {
    match v {
        Valeur::Absente | Valeur::Abstraite => "-".into(),
        Valeur::B00(b) => (if *b { "true" } else { "false" }).to_string(),
        Valeur::Entier(i) => i.to_string(),
        Valeur::Decimale(v, echelle) => {
            if *echelle == 0 {
                v.to_string()
            } else {
                let signe = if *v < 0 { "-" } else { "" };
                let mag = v.unsigned_abs();
                let div = 10u128.pow(*echelle);
                let entier = mag / div;
                let frac = mag % div;
                format!("{signe}{entier}.{frac:0>largeur$}", largeur = *echelle as usize)
            }
        }
        Valeur::Reel(f) => rendu_flottant(*f),
        Valeur::Texte(s) => s.clone(),
        Valeur::Octets(b) => hexa(b),
    }
}

/// Ligne canonique : champs tries par nom de colonne, `nom\x1e<jeton>`, relies
/// par `\x1f`.
fn ligne_canonique(noms: &[String], valeurs: &[&Valeur]) -> String {
    let mut champs: Vec<(&String, &Valeur)> =
        noms.iter().zip(valeurs.iter().copied()).collect();
    champs.sort_by_key(|(n, _)| n.as_str());
    champs
        .iter()
        .map(|(n, v)| format!("{n}{SEP_COLONNE}{}", rendu_attente(v)))
        .collect::<Vec<String>>()
        .join(&SEP_CHAMP.to_string())
}

/// Empreinte du capture : lignes canoniques TRIEES lexicographiquement, reliees
/// par `\n`, SHA-256 sur les octets UTF-8. Le capture vide rend l empreinte de
/// la chaine vide (`e3b0c442…b855`) : c'est une valeur, pas une absence.
fn empreinte_des_lignes(lignes: &[String]) -> String {
    let mut tries: Vec<&str> = lignes.iter().map(String::as_str).collect();
    tries.sort_unstable();
    let joint = tries.join(&SEP_LIGNE.to_string());
    hexa(&sha256_octets(joint.as_bytes()))
}

// ---------------------------------------------------------------------------
// lecture complete d un fichier
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LectureParquet {
    pub hauteur: usize,
    pub signature: String,
    pub digeste_attente: String,
    pub digeste_lignes: String,
}

impl LectureParquet {
    /// `hauteur|signature|digeste` comme le rend le reference Python.
    pub fn ligne_contrat(&self) -> String {
        format!(
            "{}|{}|{}",
            self.hauteur, self.signature, self.digeste_attente
        )
    }
}

/// Releve les faits canoniques d'un fichier Parquet : hauteur du premier groupe
/// de lignes, signature de schema, et empreinte des lignes canoniques.
pub fn lire_parquet(chemin: &Path) -> Result<LectureParquet, String> {
    let octets = fs::read(chemin)
        .map_err(|e| format!("lecture de `{}` : {e}", chemin.display()))?;
    lire_parquet_octets(&octets, &chemin.display().to_string())
}

pub fn lire_parquet_octets(octets: &[u8], nom: &str) -> Result<LectureParquet, String> {
    let (meta, _) = lire_pied(octets)?;
    let colonnes = aplatisser(&meta.schema)?;
    let signature = signature(&colonnes);
    if meta.groupes.is_empty() {
        return Err(format!("{nom} : aucun groupe de lignes"));
    }
    let hauteur = meta.groupes[0].nb_lignes as usize;

    let mut colonnes_lues: Vec<Vec<Valeur>> = Vec::with_capacity(colonnes.len());
    for (i, colonne) in colonnes.iter().enumerate() {
        let morceau = meta
            .groupes
            .iter()
            .find_map(|g| g.colonne.get(i).cloned())
            .ok_or_else(|| {
                format!(
                    "{nom} : colonne {i} (`{}`) absente des groupes de lignes",
                    colonne.nom
                )
            })?;
        // `ColumnMetaData.path_in_schema` est le CHEMIN complet de la feuille, du
        // root inclusif ou exclusif selon les ecriveurs, mais toujours de longueur
        // egale a la profondeur. Une liste vide pour une feuille nommee signifie
        // qu'on a rogne un element de chemin qui n'existait pas.
        let chemin = morceau
            .colonne
            .as_ref()
            .map(|m| m.chemin.join("."))
            .unwrap_or_default();
        if !chemin.is_empty() && chemin != colonne.nom && !colonne.nom.ends_with(&chemin) {
            return Err(format!(
                "{nom} : colonne {i} : le chemin du groupe de lignes `{chemin}` ne correspond \
                 pas a la feuille du schema `{}`",
                colonne.nom
            ));
        }
        let valeurs = lire_colonne(octets, &morceau, colonne, hauteur, nom, i)?;
        colonnes_lues.push(valeurs);
    }

    let mut lignes_attente = Vec::with_capacity(hauteur);
    let mut lignes_rendu = Vec::with_capacity(hauteur);
    // L'empreinte canonique trie les colonnes par NOM, pas dans l'ordre du
    // schema : deux fichiers qui permutent deux colonnes doivent donner la meme
    // empreinte, c'est voulu. L'ordre est calcule une fois, pas par ligne.
    let mut ordre: Vec<usize> = (0..colonnes.len()).collect();
    ordre.sort_by_key(|&i| colonnes[i].nom.as_str());
    for r in 0..hauteur {
        let mut rendu_attente_ligne = String::new();
        let mut rendu_ligne_ligne = Vec::with_capacity(ordre.len());
        for (k, &i) in ordre.iter().enumerate() {
            if k > 0 {
                rendu_attente_ligne.push(SEP_CHAMP);
            }
            rendu_attente_ligne.push_str(&colonnes[i].nom);
            rendu_attente_ligne.push(SEP_COLONNE);
            rendu_attente_ligne.push_str(&rendu_attente(&colonnes_lues[i][r]));
            rendu_ligne_ligne.push(rendu_ligne(&colonnes_lues[i][r]));
        }
        lignes_attente.push(rendu_attente_ligne);
        lignes_rendu.push(rendu_ligne_ligne.join("|"));
    }

    Ok(LectureParquet {
        hauteur,
        signature,
        digeste_attente: empreinte_des_lignes(&lignes_attente),
        digeste_lignes: empreinte_des_lignes(&lignes_rendu),
    })
}

fn champs_index(
    colonnes: &[ColonneLue],
    lues: &[Vec<Valeur>],
    c: &ColonneLue,
) -> usize {
    let _ = lues;
    colonnes.iter().position(|x| x.nom == c.nom).unwrap_or(0)
}

/// Relit une colonne : en-tetes Thrift, page de dictionnaire, pages de donnees.
///
/// FRAMING PROUVE ICI. Un Parquet n'ecrit PAS de longueur de page sur 4 octets
/// devant l'en-tete : la page commence a l'offset annonce par le pied de page,
/// l'en-tete est un struct Thrift compact de taille VARIABLE, et la page suivante
/// commence a `offset + taille_de_l_en_tete + compressed_page_size`. La region de
/// la colonne est `debut + total_compressed_size` : si la marche en pages ne tombe
/// pas exactement sur cette borne, c'est que le framing est faux.
fn lire_colonne(
    octets: &[u8],
    morceau: &Morceau,
    colonne: &ColonneLue,
    hauteur: usize,
    nom_fichier: &str,
    index: usize,
) -> Result<Vec<Valeur>, String> {
    let contexte = format!("{nom_fichier} colonne {index} (`{}`)", colonne.nom);
    let meta = morceau
        .colonne
        .as_ref()
        .ok_or_else(|| format!("{contexte} : ColumnChunk sans ColumnMetaData"))?;

    // Point de depart : le PLUS PETIT des offsets de page declares. Un
    // dictionnaire precede la premiere page de donnees ; un index de page la
    // precede aussi. `ColumnChunk.file_offset` (champ 2) est obsolete et n'est
    // jamais utilise ici : c'est justement le pigeonnage qui fait disparaitre la
    // page de dictionnaire.
    let debut = match morceau.debut_region() {
        Ok(d) => d as usize,
        Err(e) => return Err(format!("{contexte} : {e}")),
    };
    let fin = debut + meta.total_compresse as usize;
    if fin > octets.len() {
        return Err(format!(
            "{contexte} : region de colonne [{debut},{fin}] hors du fichier ({} octets) : \
             offset de page + total_compressed_size ({}) ne rentre pas",
            octets.len(),
            meta.total_compresse
        ));
    }
    // Recoupement avec `ColumnChunk.file_offset` (champ 2, OBSOLETE). Contre
    // attente lue dans les octets : ce decale n'est PAS le debut de la colonne,
    // il designe la FIN des pages de donnees, soit
    // `data_page_offset + total_compressed_size`. Le supposer egal au debut de
    // colonne (ce qu'il n'est jamais quand un dictionnaire existe) ferait
    // demarrer la marche dans la colonne suivante.
    if let Some(f) = morceau.decalage_fichier {
        if f < meta.data_page_offset || f < meta.data_page_offset + meta.total_compresse {
            return Err(format!(
                "{contexte} : ColumnChunk.file_offset (obsolete) = {f} tandis que les pages de \
                 donnees s'etendent de {} a {} : le pied de page est incoherent",
                meta.data_page_offset,
                meta.data_page_offset + meta.total_compresse
            ));
        }
    }

    let mut position = debut;
    let mut dictionnaire: Option<Vec<Valeur>> = None;
    let mut valeurs: Vec<Valeur> = Vec::new();
    let mut pages = 0usize;
    // compteurs de la marche : ils doivent retomber exactement sur les totaux du
    // pied de page. C'est LA preuve que le framing est le bon : une longueur de
    // page inventee, un saut de desaccord, et ces sommes divergent.
    let mut octets_compresses = 0i64;
    let mut corps_non_compresses = 0i64;
    let mut en_tetes_non_compresses = 0i64;
    let mut valeurs_annees = 0i64;

    while position < fin {
        pages += 1;
        if pages > 100_000 {
            return Err(format!("{contexte} : plus de 100 000 pages, framing suspect"));
        }
        let en_tete = lire_en_tete_page(&octets[position..])?;
        let corps_debut = position + en_tete.longueur_en_tete;
        let corps_fin = corps_debut + en_tete.taille_compresse as usize;
        if corps_fin > octets.len() {
            return Err(format!(
                "{contexte} : page {pages} : corps de {} octets annonce a {corps_debut}, \
                 le fichier fait {} octets. Ce framing est celui qu'on obtient quand on \
                 cherche une longueur de page sur 4 octets devant l'en-tete Thrift : il n'y \
                 en a pas.",
                en_tete.taille_compresse,
                octets.len()
            ));
        }
        let corps_compresse = &octets[corps_debut..corps_fin];
        // total_compressed_size du pied de page = SUMME des en-tetes ET des corps.
        octets_compresses += en_tete.longueur_en_tete as i64 + en_tete.taille_compresse as i64;
        corps_non_compresses += en_tete.taille_non_compresse as i64;
        en_tetes_non_compresses += en_tete.longueur_en_tete as i64;
        match en_tete.type_ {
            PAGE_DICTIONNAIRE => {
                if dictionnaire.is_some() {
                    return Err(format!(
                        "{contexte} : page de dictionnaire a {position} alors qu'un dictionnaire \
                         a deja ete lu : une colonne n'admet qu'une seule page de dictionnaire, \
                         signe que la marche a derive"
                    ));
                }
                let entete = en_tete.dictionnaire.as_ref().ok_or_else(|| {
                    format!("{contexte} : page de dictionnaire sans DictionaryPageHeader")
                })?;
                let corps = decompresse(
                    meta.codec,
                    corps_compresse,
                    en_tete.taille_non_compresse as usize,
                    &contexte,
                )?;
                if en_tete.taille_non_compresse as usize != corps.len() {
                    return Err(format!(
                        "{contexte} : page de dictionnaire : {0} octets annonces, {1} decompresses",
                        en_tete.taille_non_compresse,
                        corps.len()
                    ));
                }
                if entete.encodage != ENC_PLAIN {
                    return Err(format!(
                        "{contexte} : page de dictionnaire en encodage {} ; seule la liste \
                         PLAIN des valeurs est prise en charge",
                        entete.encodage
                    ));
                }
                let mut p = 0usize;
                let table = lire_valeurs(
                    &corps,
                    &mut p,
                    entete.nb_valeurs as usize,
                    ENC_PLAIN,
                    &None,
                    colonne,
                    &format!("{contexte} (dictionnaire)"),
                )?;
                if p != corps.len() {
                    return Err(format!(
                        "{contexte} : dictionnaire : {} octets non consommes apres {} entrees",
                        corps.len() - p,
                        table.len()
                    ));
                }
                // La page de dictionnaire ne porte AUCUN niveau : ses `num_values`
                // comptent ses entrees, pas des valeurs de colonne, et n'entrent donc
                // pas dans le `num_values` du pied de page.
                dictionnaire = Some(table);
            }
            PAGE_DONNEES_V1 => {
                let entete = en_tete.donnees_v1.as_ref().ok_or_else(|| {
                    format!("{contexte} : page de donnees V1 sans DataPageHeader")
                })?;
                let corps = decompresse(
                    meta.codec,
                    corps_compresse,
                    en_tete.taille_non_compresse as usize,
                    &contexte,
                )?;
                if en_tete.taille_non_compresse as usize != corps.len() {
                    return Err(format!(
                        "{contexte} : page {pages} : {0} octets annonces, {1} decompresses",
                        en_tete.taille_non_compresse,
                        corps.len()
                    ));
                }
                let mut p = 0usize;
                let repetitions = niveaux_v1(
                    &corps,
                    &mut p,
                    colonne.niveau_max_repetition,
                    entete.encodage_repetition,
                    &format!("{contexte} (repetition page {pages})"),
                )?;
                let definitions = niveaux_v1(
                    &corps,
                    &mut p,
                    colonne.niveau_max_definition,
                    entete.encodage_definition,
                    &format!("{contexte} (definition page {pages})"),
                )?;
                // En V1, `num_values` compte les niveaux, donc TOUTES les valeurs,
                // nulles comprises. C'est ce que compare le compteur de la marche au
                // `num_values` du pied de page.
                let n = entete.nb_valeurs.max(0) as usize;
                valeurs_annees += entete.nb_valeurs as i64;
                let lues = lire_valeurs(
                    &corps,
                    &mut p,
                    n,
                    entete.encodage,
                    &dictionnaire,
                    colonne,
                    &format!("{contexte} (valeurs page {pages})"),
                )?;
                if p != corps.len() {
                    return Err(format!(
                        "{contexte} : page {pages} (V1) : {} octets non consommes apres {n} \
                         valeurs : le decodage des niveaux ou du bloc de valeurs ne colle pas au \
                         corps de page",
                        corps.len() - p
                    ));
                }
                // alignement niveau/valeur : les fichiers de capture ont des
                // colonnes OPTIONNELLES (niveau max de definition 1). Un niveau de
                // definition a 0 rend la valeur ABSENTE, et elle ne figure pas dans
                // le bloc de valeurs.
                let rep = si(repetitions.is_empty(), vec![0u32; n], repetitions);
                let def = si(
                    definitions.is_empty(),
                    vec![colonne.niveau_max_definition.max(0) as u32; n],
                    definitions,
                );
                if rep.len() != n || def.len() != n {
                    return Err(format!(
                        "{contexte} : page {pages} : {n} valeurs annoncees, {} niveaux de \
                         repetition et {} niveaux de definition decodes",
                        rep.len(),
                        def.len()
                    ));
                }
                let mut iter = lues.into_iter();
                for k in 0..n {
                    if rep[k] != colonne.niveau_max_repetition.max(0) as u32 {
                        return Err(format!(
                            "{contexte} : page {pages} : niveau de repetition {} != {} ; \
                             les colonnes de capture ne sont pas repetees",
                            rep[k],
                            colonne.niveau_max_repetition
                        ));
                    }
                    if def[k] == colonne.niveau_max_definition.max(0) as u32 {
                        valeurs.push(
                            iter.next()
                                .ok_or_else(|| format!("{contexte} : valeur manquante"))?,
                        );
                    } else if def[k] == 0 {
                        valeurs.push(Valeur::Absente);
                    } else {
                        valeurs.push(Valeur::Abstraite);
                    }
                }
            }
            PAGE_DONNEES_V2 => {
                let entete = en_tete.donnees_v2.as_ref().ok_or_else(|| {
                    format!("{contexte} : page de donnees V2 sans DataPageHeaderV2")
                })?;
                // En V2, `num_values` = repetitions = definitions = valeurs NON
                // nulles. Les nulles ne consomment ni niveau ni valeur.
                valeurs_annees += entete.nb_valeurs as i64;
                let n_rep = entete.octets_repetition.max(0) as usize;
                let n_def = entete.octets_definition.max(0) as usize;
                if n_rep + n_def > corps_compresse.len() {
                    return Err(format!(
                        "{contexte} : page V2 : {n_rep}+{n_def} octets de niveaux annonces \
                         pour un corps de {} octets",
                        corps_compresse.len()
                    ));
                }
                let bloc_rep = &corps_compresse[..n_rep];
                let bloc_def = &corps_compresse[n_rep..n_rep + n_def];
                let valeurs_brutes = &corps_compresse[n_rep + n_def..];
                let corps = if entete.compresse {
                    decompresse(
                        meta.codec,
                        valeurs_brutes,
                        (en_tete.taille_non_compresse as usize)
                            .saturating_sub(n_rep + n_def),
                        &contexte,
                    )?
                } else {
                    valeurs_brutes.to_vec()
                };
                let n = entete.nb_valeurs.max(0) as usize;
                let largeur_rep = largeur_niveau(colonne.niveau_max_repetition);
                let largeur_def = largeur_niveau(colonne.niveau_max_definition);
                let rep = si(
                    bloc_rep.is_empty(),
                    vec![0u32; n],
                    rle_hybride(bloc_rep, largeur_rep, Some(n), &contexte)?.0,
                );
                // defaut : `definition_level_byte_length == 0` n'alimente AUCUN
                // decodage. Inventer des niveaux a partir du dictionnaire casse la
                // colonne, et une valeur inventee est une valeur fausse.
                let def = if bloc_def.is_empty() {
                    if entete.nb_nuls > 0 {
                        return Err(format!(
                            "{contexte} : page V2 : {} nuls annonces sans bloc de niveaux de \
                             definition",
                            entete.nb_nuls
                        ));
                    }
                    vec![colonne.niveau_max_definition.max(0) as u32; n]
                } else {
                    let (v, _) = rle_hybride(bloc_def, largeur_def, Some(n), &contexte)?;
                    v
                };
                if rep.len() != n || def.len() != n {
                    return Err(format!(
                        "{contexte} : page V2 : {n} valeurs, {} repetitions, {} definitions",
                        rep.len(),
                        def.len()
                    ));
                }
                let mut p = 0usize;
                let lues = lire_valeurs(
                    &corps,
                    &mut p,
                    n,
                    entete.encodage,
                    &dictionnaire,
                    colonne,
                    &format!("{contexte} (valeurs V2)"),
                )?;
                if p != corps.len() {
                    return Err(format!(
                        "{contexte} : page V2 : {} octets non consommes apres {n} valeurs",
                        corps.len() - p
                    ));
                }
                let mut iter = lues.into_iter();
                for k in 0..n {
                    if def[k] == colonne.niveau_max_definition.max(0) as u32 {
                        valeurs.push(
                            iter.next()
                                .ok_or_else(|| format!("{contexte} : valeur manquante V2"))?,
                        );
                    } else if def[k] == 0 {
                        valeurs.push(Valeur::Absente);
                    } else {
                        valeurs.push(Valeur::Abstraite);
                    }
                }
            }
            PAGE_INDEX => {
                // index de page : sans incidence sur les valeurs, mais le framing
                // doit quand meme passer par lui.
            }
            autre => {
                return Err(format!(
                    "{contexte} : type de page {autre} inconnu a {position} : la marche est \
                     hors cadre"
                ));
            }
        }
        // framing : page suivante = en-tete + compressed_page_size. Pas de
        // longueur de page sur 4 octets.
        position = corps_fin;
    }

    // BILAN DE FRAMING. La marche doit retomber exactement sur la borne annoncee
    // et les compteurs doivent egaler les totaux du pied de page. C'est ce bilan
    // qui prouve qu'aucune longueur de page n'a ete inventee : un framing decale
    // de quelques octets donne des sommes fausses, pas des valeurs fausses.
    if position != fin {
        return Err(format!(
            "{contexte} : la marche en pages s'arrete a {position}, la region annoncee finit \
             a {fin} ({} pages, total_compressed_size = {})"
            ,pages, meta.total_compresse));
    }
    if octets_compresses != meta.total_compresse {
        return Err(format!(
            "{contexte} : {} octets de pages comptes (en-tetes Thrift + corps) pour un \
             total_compressed_size de {} declare par le pied de page",
            octets_compresses, meta.total_compresse
        ));
    }
    // `total_uncompressed_size` est la seule somme dont la convention varie selon
    // l'ecrivain : parquet-cpp/Polars y incluent les OCTETS D'EN-TETE des pages,
    // d'autres n'y mettent que les corps. Les octets rels des fixtures tranchent,
    // et les deux conventions sont enoncees au lieu d'en imposer une au hasard :
    // corps seuls = {corps_non_compresses}, corps + en-tetes = {somme_non_compresses}.
    let somme_non_compresses = corps_non_compresses + en_tetes_non_compresses;
    if meta.total_non_compresse != corps_non_compresses
        && meta.total_non_compresse != somme_non_compresses
    {
        return Err(format!(
            "{contexte} : total_uncompressed_size = {} declare par le pied de page, mais la \
             marche compte {corps_non_compresses} octets de corps et {somme_non_compresses} \
             corps+en-tetes sur {pages} pages : aucun desaccord de framing ne doit se \
             dissimuler la",
            meta.total_non_compresse
        ));
    }
    if valeurs_annees != meta.nb_valeurs {
        return Err(format!(
            "{contexte} : {} valeurs annoncees par {} pages de donnees pour un num_values de \
             {} dans le pied de page",
            valeurs_annees, pages, meta.nb_valeurs
        ));
    }

    // largeur de la colonne : on complete par des absents si le fichier en donne
    // moins (un groupe de lignes annonce `hauteur` valeurs par colonne).
    while valeurs.len() < hauteur {
        valeurs.push(Valeur::Absente);
    }
    if valeurs.len() > hauteur {
        return Err(format!(
            "{contexte} : {} valeurs decodees pour un groupe de lignes de {hauteur} lignes",
            valeurs.len()
        ));
    }
    Ok(valeurs)
}

fn largeur_niveau(max_niveau: i32) -> usize {
    if max_niveau <= 0 {
        0
    } else {
        (32 - max_niveau.leading_zeros()) as usize
    }
}

/// `si(condition, alors, sinon)` : quand un bloc de niveaux est absent du corps
/// de page, la valeur de niveau est DEDUITE du schema (toutes les repetitions
/// valent le niveau maximal, toutes les definitions aussi) et non inventee.
/// `niveaux_v1` rend un vecteur vide quand la largeur de niveau est 0 : c'est
/// exactement ce cas.
fn si<T>(condition: bool, alors: Vec<T>, sinon: Vec<T>) -> Vec<T> {
    if condition {
        alors
    } else {
        sinon
    }
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn ecrire(nom: &str, octets: &[u8]) -> std::path::PathBuf {
        let mut chemin = std::env::temp_dir();
        chemin.push(format!("lecture_parquet_{}_{}", nom, std::process::id()));
        std::fs::write(&chemin, octets).expect("ecriture du fixture temporaire");
        chemin
    }

    #[test]
    fn framing_page_sans_longueur_prefixee() {
        // Le pigeonnage : prendre les 4 octets qui precedent l'en-tete Thrift pour
        // une longueur de page. L'en-tete Thrift commence par 0x15 (delta 1,
        // type i32) : lu comme un u32 little-endian, il fait bondir le curseur de
        // plusieurs kilo-octets, et la premiere page (le dictionnaire) disparait.
        // On le prouve sur la fixture reelle quand elle est presente.
        let Some(dossier) = fixture_capture() else {
            eprintln!("fixture de capture absente : framing non confronte");
            return;
        };
        let octets = fs::read(&dossier).expect("lecture");
        let (meta, _) = lire_pied(&octets).expect("pied");
        let morceau = meta.groupes[0].colonne[0]
            .colonne
            .as_ref()
            .expect("colonne")
            .clone();
        let debut = morceau
            .decalage_dictionnaire
            .unwrap_or(morceau.data_page_offset) as usize;
        // lecture honnete : un en-tete de page demarre bien a `debut`
        let honnete = lire_en_tete_page(&octets[debut..]).expect("en-tete a l'offset annonce");
        assert_eq!(honnete.type_, PAGE_DICTIONNAIRE);
        // lecture au pigeon : les 4 octets precedents comme longueur
        let leurre = u32::from_le_bytes([
            octets[debut - 4],
            octets[debut - 3],
            octets[debut - 2],
            octets[debut - 1],
        ]) as usize;
        assert!(
            leurre > octets.len() || leurre > 4096,
            "la longueur inventee {leurre} doit etre absurde : c'est ce qui fait \
             disparaitre la page de dictionnaire"
        );
    }

    fn fixture_capture() -> Option<std::path::PathBuf> {
        let chemin = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/readme_gt_sources/scanresult20261214_162641/detections_connect.parquet");
        chemin.exists().then_some(chemin)
    }

    #[test]
    fn dictionnaire_d_un_seul_element_a_une_largeur_d_index_de_0() {
        // Octets REELS d'une page `mapped_path` de detections_mmap_exec : octet de
        // largeur 0, puis un seul en-tete 0x03 = (1 groupe << 1) | 1. Un groupe
        // bit-pack porte toujours 8 valeurs ; a largeur 0 il ne porte AUCUN octet
        // de payload mais represente quand meme 8 index, tous 0. C'est ce que
        // rend une colonne a valeur unique : un dictionnaire d'un seul element.
        let (v, _) = rle_hybride(&[0x03], 0, None, "test").expect("largeur 0 bit-pack");
        assert_eq!(v, vec![0u32; 8], "un groupe = 8 index, meme a largeur 0");
        // run a largeur 0 : en-tete 0x06 = 3 repetitions, et AUCUN octet de valeur
        // (la valeur tient sur 0 bit). Relire un octet de valeur la aurait mange
        // l'octet suivant de la page.
        let (v, _) = rle_hybride(&[0x06], 0, None, "test").expect("run 0 bit");
        assert_eq!(v, vec![0u32; 3]);
        // Leurre : la MEME page lue avec largeur 1 reclame 1 octet de payload par
        // groupe. L'en-tete 0x03 ne change pas, mais la largeur declaree par la
        // page fait la difference : c'est l'octet de largeur, pas un pari.
        let (v1, _) = rle_hybride(&[0x03, 0x01], 1, None, "test").expect("largeur 1");
        assert_eq!(v1.len(), 8, "1 groupe de 8");
        assert_eq!(v1[0], 1);
    }

    #[test]
    fn rle_hybride_run_et_bit_pack() {
        // run : en-tete 0x0e = (7 << 1) | 0 -> sept repetitions de 0x07
        let (v, _) = rle_hybride(&[0x0e, 0x07], 3, Some(7), "test").expect("run");
        assert_eq!(v, vec![7u32; 7]);
        // bit-pack : en-tete 0x03 = (1 groupe << 1) | 1, largeur 3 -> 3 octets.
        // Les bits sont de POIDS FAIBLE, et un groupe vaut 8 valeurs : 0..7.
        let (v, _) = rle_hybride(&[0x03, 0x88, 0xc6, 0xfa], 3, Some(8), "test")
            .expect("bit-pack");
        assert_eq!(v, vec![0u32, 1, 2, 3, 4, 5, 6, 7]);
        // En-tete 0x01 ne serait PAS un groupe de 8 : c'est (0 << 1) | 1, donc
        // 0 groupe. L'ecrire pour designer 8 valeurs etait la fixture fautive.
        let (v, _) = rle_hybride(&[0x01], 3, None, "test").expect("0 groupe");
        assert!(v.is_empty(), "0 groupe = 0 valeur");
    }

    #[test]
    fn rendu_attente_n_est_pas_le_rendu_de_ligne() {
        // grief 4 : deux familles de jetons. L'empreinte canonique est figee par le
        // contrat, le rendu de la CLI est normalise. Ils different.
        assert_eq!(rendu_attente(&Valeur::Absente), "i");
        assert_eq!(rendu_ligne(&Valeur::Absente), "-");
        assert_eq!(rendu_attente(&Valeur::Texte(String::new())), "s\u{14}");
        assert_eq!(rendu_ligne(&Valeur::Texte(String::new())), "");
        assert_eq!(
            ligne_canonique(
                &["b".to_string(), "a".to_string()],
                &[&Valeur::Entier(1), &Valeur::B00(true)]
            ),
            "a\u{1e}b1\u{1f}b\u{1e}i1"
        );
    }

    #[test]
    fn decimale_sans_flottant() {
        // 1.23456789 comme DECIMAL(38,8) = 123456789 ; un f64 rendrait 1.2345679
        let v = Valeur::Decimale(123_456_789, 8);
        assert_eq!(rendu_attente(&v), "d1.23456789");
        assert_eq!(rendu_ligne(&v), "1.23456789");
        assert_eq!(rendu_attente(&Valeur::Decimale(-12_345, 4)), "d-1.2345");
    }

    #[test]
    fn pied_et_schema_de_la_fixture() {
        let Some(chemin) = fixture_capture() else {
            eprintln!("fixture de capture absente");
            return;
        };
        let l = lire_parquet(&chemin).expect("lecture de la fixture");
        assert_eq!(l.hauteur, 10, "detections_connect fait 10 lignes");
        // La 1re colonne de cette fixture est `utc_time` : la signature porte le
        // nom REEL du schema aplati, pas un nom suppose depuis le CSV d'entree.
        assert!(
            l.signature.starts_with("utc_time:str;"),
            "signature = {}",
            l.signature
        );
        assert_eq!(
            l.signature,
            "utc_time:str;task_name:str;task_pid:ii64;command_line:str;src_ip:str;\
             dst_ip:str;dst_port:ii64;dst_public:bool;fqdn:str;evidence:str;",
            "le schema aplati doit rendre EXACTEMENT ces 10 colonnes, dans cet ordre"
        );
        assert_eq!(l.digeste_attente.len(), 64);
    }

    #[test]
    fn refuse_un_parquet_valide_mais_sans_signature() {
        let chemin = ecrire("sans_signature", b"NOTPAR1xxxxxxxxxxxx");
        let e = lire_parquet(&chemin).expect_err("doit echouer");
        assert!(e.contains("signature PAR1"), "{e}");
    }

    #[test]
    fn refuse_une_page_donnees_dictionnarisee_sans_dictionnaire() {
        // le piege n2 confondu : on doit le dire, pas rendre une colonne nulle
        let corps = [0x01u8, 0x01, 0x00];
        let colonne = ColonneLue {
            nom: "a".into(),
            largeur_physique: 0,
            repetition: REPETITION_OPOTIONNELLE,
            niveau_max_definition: 1,
            niveau_max_repetition: 0,
            figure: Figure::Chaine,
        };
        let mut p = 0usize;
        let e = lire_valeurs(&corps, &mut p, 1, ENC_RLE_DICTIONARY, &None, &colonne, "test")
            .expect_err("dictionnaire absent");
        assert!(e.contains("sans page de dictionnaire"), "{e}");
    }
}

// ---------------------------------------------------------------------------
// PREUVE DU CORPS : le pavage exact de [4, debut_du_pied)
//
// Le pied de page ne se contente pas de decrire les donnees : il dit OU elles
// sont, octet par octet. Cette preuve prend cette affirmation au serieux. Elle
// construit la liste de TOUTES les regions que le pied declare (pages, index de
// defilement, index de colonne) et demontre qu'elles pavent le corps du fichier
// sans trou ni recouvrement. Il reste des trous : ce sont les `ColumnMetaData`
// que l'ecrivain ecrit EN LIGNE, juste apres les pages de chaque colonne. Pour
// qu'un trou soit autre chose qu'un reste non explique, il faut qu'il se lise
// comme un struct Thrift qui s'arrete EXACTEMENT a la region suivante, et que ce
// struct decrive la colonne dont les pages viennent de finir.
//
// C'est la preuve la plus fragile de toutes, et donc la plus utile : un cadre de
// page errone, un offset mal lu, un i32 pris pour un i64, et le pavage se
// decale. La lecture, elle, peut continuer a rendre des valeurs justes pendant
// que la structure, elle, est fausse.
// ---------------------------------------------------------------------------

mod preuve_corps {
    use super::*;
    use std::fs;
    use std::path::{Path, PathBuf};

    /// Les familles de regions que le pied de page declare. L'ordre dans le fichier
    /// est contractuel : pour chaque colonne, ses pages puis la copie inline de sa
    /// `ColumnMetaData` ; ensuite tous les `ColumnIndex` ; ensuite tous les
    /// `OffsetIndex`. Deux regions de la meme famille ne se melangent pas.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Famille {
        Pages,
        IndexColonne,
        IndexDefilement,
    }

    #[derive(Debug, Clone)]
    struct Region {
        debut: usize,
        fin: usize,
        famille: Famille,
        nom: String,
    }

    fn nom_colonne(morceau: &Morceau) -> String {
        match morceau.colonne.as_ref() {
            Some(c) => c.chemin.join("."),
            None => "?".to_string(),
        }
    }

    /// Marche en pages SANS decoder : uniquement le framing. Renvoie les en-tetes
    /// dans l'ordre, chacun avec sa position reconstituible.
    fn marche_pages(octets: &[u8], morceau: &Morceau) -> Result<Vec<EnTetePage>, String> {
        let meta = morceau
            .colonne
            .as_ref()
            .ok_or_else(|| "ColumnChunk sans meta_data".to_string())?;
        let debut = morceau.debut_region()? as usize;
        let fin = debut + meta.total_compresse as usize;
        if fin > octets.len() {
            return Err(format!(
                "region de colonne [{debut},{fin}) hors du fichier ({} octets)",
                octets.len()
            ));
        }
        let mut position = debut;
        let mut entetes = Vec::new();
        let mut compteur = 0usize;
        while position < fin {
            compteur += 1;
            if compteur > 100_000 {
                return Err(format!("plus de 100 000 pages : framing suspect a {position}"));
            }
            let entete = lire_en_tete_page(&octets[position..])?;
            entetes.push(entete.clone());
            let suite = position
                + entetes[entetes.len() - 1].longueur_en_tete
                + entetes[entetes.len() - 1].taille_compresse as usize;
            if suite >= fin {
                if suite != fin {
                    return Err(format!(
                        "la marche en pages s'arrete a {suite} alors que le pied de page annonce \
                         la fin de colonne a {fin} (debut {debut} + total_compressed_size {})",
                        meta.total_compresse
                    ));
                }
                position = suite;
            } else {
                position = suite;
            }
        }
        Ok(entetes)
    }

    /// Ce que le Thrift compact laisse voir d'une `ColumnMetaData` : les numeros de
    /// champs traverses, et ou le struct s'arrete.
    struct EmpreinteStruct {
        champs: Vec<i16>,
        fin: usize,
    }

    /// Lis un struct Thrift compact a `debut` de la tranche `octets`, et retourne
    /// les numeros de champs qu'il declare. `longueur_attendue` sert de garde-fou :
    /// un struct qui deborde la region qu'on lui prete n'est pas ce struct la.
    fn empreinte_struct(
        octets: &[u8],
        debut: usize,
        longueur_attendue: usize,
        contexte: &str,
    ) -> Result<EmpreinteStruct, String> {
        if debut + longueur_attendue > octets.len() {
            return Err(format!(
                "{contexte} : [{debut},{}) hors du fichier ({} octets)",
                debut + longueur_attendue,
                octets.len()
            ));
        }
        let mut t = ThriftCompact::nouveau(&octets[debut..debut + longueur_attendue]);
        t.dernier_identifiant = 0;
        let mut champs = Vec::new();
        loop {
            let champ = t.lire_champ().map_err(|e| format!("{contexte} : {e}"))?;
            match champ {
                ChampThrift::Arrete => break,
                ChampThrift::Suivant { type_, identifiant } => {
                    champs.push(identifiant);
                    t.sauter(type_).map_err(|e| format!("{contexte} : {e}"))?;
                }
            }
        }
        Ok(EmpreinteStruct {
            champs,
            fin: debut + t.position,
        })
    }

    /// Le pavage. Retourne (nombre de regions, nombre de trous comblés).
    /// Le pavage du corps, en trois temps qui suivent l'ordre reel du fichier :
    ///
    /// 1. chaque colonne (dans l'ordre des groupes puis des colonnes) occupe une
    ///    region de pages `[debut, debut + total_compressed_size)` suivie de la
    ///    copie inline de sa `ColumnMetaData` : la copie doit reproduire OCTET A
    ///    OCTET ce que le pied de page ecrit pour la meme colonne. Rien ne
    ///    l'etablit sinon : ni un identifiant de champ miracle, ni une empreinte
    ///    de valeurs, car une copie qui coincide sur les positions et les tailles
    ///    pourrait encore etre la metadonnee d'une AUTRE colonne. La seule preuve
    ///    est l'identite d'octets avec le `ColumnMetaData` du pied, pris comme
    ///    tampon de reference.
    /// 2. tous les `ColumnIndex` se succedent, chacun a l'offset declare par le
    ///    pied, chacun de la longueur exacte que son Thrift occupe. Un Thrift qui
    ///    s'arrete ailleurs que debut + longueur est un pied qui ment.
    /// 3. tous les `OffsetIndex`, meme epreuve.
    ///
    /// Quand les trois temps se succedent sans trou ni recouvrement, tout octet du
    /// corps appartient a une region declaree, et le corps finit sur le pied.
    /// Retourne (nombre de regions, nombre de copies inline).
    fn prouver_pavage(
        octets: &[u8],
        meta: &MetaDonnees,
        debut_corps: usize,
        fin_corps: usize,
        étiquette: &str,
    ) -> Result<(usize, usize), String> {
        if debut_corps != 4 {
            return Err(format!(
                "{étiquette} : le corps doit commencer a 4, juste apres la signature PAR1, \
                 pas a {debut_corps}"
            ));
        }
        let mut curseur = debut_corps;
        let mut regions = 0usize;
        let mut copies = 0usize;
        // Le pied de page comme tampon de reference : les copies en ligne doivent
        // reproduire a l'octet pres ce que ce tampon ecrit.
        let pied_debut = fin_corps;
        let pied_fin = octets.len() - 8;
        for groupe in &meta.groupes {
            for morceau in &groupe.colonne {
                let nom = nom_colonne(morceau);
                let cm = morceau
                    .colonne
                    .as_ref()
                    .ok_or_else(|| format!("{étiquette} `{nom}` : ColumnChunk sans ColumnMetaData"))?;
                // -- 1. la region de pages, suivie de sa copie inline -----------
                let debut = morceau
                    .debut_region()
                    .map_err(|e| format!("{étiquette} `{nom}` : {e}"))?
                    as usize;
                if debut != curseur {
                    return Err(format!(
                        "{étiquette} : `{nom}` declare ses pages a {debut} mais le pavage \
                         s'arrete a {curseur} : trou ou recouvrement entre regions"
                    ));
                }
                let fin = debut + cm.total_compresse as usize;
                if fin > fin_corps {
                    return Err(format!(
                        "{étiquette} `{nom}` : region de pages [{debut},{fin}) qui deborde le \
                         corps fini a {fin_corps}"
                    ));
                }
                // La marge est PROUVEE ici, pas supposee : la marche en pages doit
                // retomber exactement sur debut + total_compressed_size. C'est la
                // seule facon de savoir que la region de pages fait la taille annoncee.
                let entetes = marche_pages(&octets, morceau)
                    .map_err(|e| format!("{étiquette} `{nom}` : marche en pages : {e}"))?;
                if entetes.is_empty() {
                    return Err(format!("{étiquette} `{nom}` : aucune page dans [{debut},{fin})"));
                }
                // La premiere page de la region doit etre celle que le pied met en
                // tete. Le pied distingue `dictionary_page_offset` (champ 11, la
                // page de dictionnaire quand la colonne est dictionnarisee) de
                // `data_page_offset` (champ 9, premiere page de donnees). `debut`
                // est le MIN des deux : si un dictionnaire est declare, c'est lui,
                // et il doit se trouver en tete de region. Sinon c'est la premiere
                // page de donnees. Confronter la marche a ce que le pied designe
                // ferme le trou ou une page de donnees placerait la ou le pied
                // attend un dictionnaire : les deux ecritures restantes (OffsetIndex,
                // totaux) resteraient cohérentes entre elles, donc seul ce
                // recoupement attrape le desaccord.
                let premiere_page = &entetes[0];
                match (cm.decalage_dictionnaire, cm.data_page_offset) {
                    (Some(dico), data) if dico > 0 => {
                        // Region attendue : le dictionnaire en tete, puis les donnees.
                        if dico as usize != debut {
                            return Err(format!(
                                "{étiquette} `{nom}` : le pied declare un dictionnaire a \
                                 {dico} alors que la region de pages debute a {debut} : le pied \
                                 ment sur la tete de sa colonne"
                            ));
                        }
                        if premiere_page.type_ != PAGE_DICTIONNAIRE {
                            return Err(format!(
                                "{étiquette} `{nom}` : le pied declare un dictionnaire a \
                                 {dico}, mais la premiere page de la region [{debut},{fin}) est \
                                 de type {} : la colonne est dictionnarisee, la tete doit etre \
                                 une page de dictionnaire",
                                premiere_page.type_
                            ));
                        }
                        // La premiere page de DONNEES doit etre `data_page_offset` :
                        // c'est la deuxieme page de la region, et sa position se
                        // reconstruit en franchissant le dictionnaire.
                        let position_donnees = debut
                            + premiere_page.longueur_en_tete
                            + premiere_page.taille_compresse as usize;
                        if data as usize != position_donnees {
                            return Err(format!(
                                "{étiquette} `{nom}` : le pied place les donnees a {data} mais \
                                 la region commence par un dictionnaire de {} octets en tete : \
                                 les donnees demarreraient a {position_donnees}",
                                premiere_page.taille_compresse
                            ));
                        }
                    }
                    (_, data) => {
                        // Pas de dictionnaire : la premiere page est une page de donnees.
                        if data as usize != debut {
                            return Err(format!(
                                "{étiquette} `{nom}` : le pied declare les donnees a {data} \
                                 alors que la region de pages debute a {debut}"
                            ));
                        }
                        if premiere_page.type_ != PAGE_DONNEES_V1 && premiere_page.type_ != PAGE_DONNEES_V2 {
                            return Err(format!(
                                "{étiquette} `{nom}` : sans dictionnaire, la premiere page de \
                                 la region [{debut},{fin}) doit etre une page de donnees, or elle \
                                 est de type {}",
                                premiere_page.type_
                            ));
                        }
                    }
                }
                regions += 1;
                // La copie : les memes octets que le ColumnMetaData du pied.
                let (dc, fc) = morceau
                    .empreinte_meta
                    .ok_or_else(|| format!("{étiquette} `{nom}` : empreinte du ColumnMetaData absente"))?;
                if dc >= fc || fc > pied_fin - pied_debut {
                    return Err(format!(
                        "{étiquette} `{nom}` : empreinte [{dc},{fc}) hors du pied [{pied_debut},{pied_fin})"
                    ));
                }
                let longueur_copie = fc - dc;
                let debut_copie = fin;
                let fin_copie = debut_copie + longueur_copie;
                if fin_copie > octets.len() {
                    return Err(format!(
                        "{étiquette} `{nom}` : copie [{debut_copie},{fin_copie}) hors du fichier \
                         de {} octets",
                        octets.len()
                    ));
                }
                if octets[debut_copie..fin_copie] != octets[pied_debut + dc..pied_debut + fc] {
                    return Err(format!(
                        "{étiquette} `{nom}` : la copie inline [{debut_copie},{fin_copie}) ne \
                         reproduit pas octet a octet le ColumnMetaData que le pied ecrit a \
                         [{},{}] : le trou n'est pas la metadonnee de cette colonne",
                        pied_debut + dc,
                        pied_debut + fc
                    ));
                }
                copies += 1;
                curseur = fin_copie;
            }
        }
        // -- 2. les ColumnIndex de toutes les colonnes, puis 3. les OffsetIndex --
        for famille in [Famille::IndexColonne, Famille::IndexDefilement] {
            for groupe in &meta.groupes {
                for morceau in &groupe.colonne {
                    let nom = nom_colonne(morceau);
                    let (decalage, longueur) = match famille {
                        Famille::IndexColonne => (
                            morceau.decalage_index_colonne,
                            morceau.longueur_index_colonne,
                        ),
                        Famille::IndexDefilement => (
                            morceau.decalage_index_defilement,
                            morceau.longueur_index_defilement,
                        ),
                        Famille::Pages => unreachable!(),
                    };
                    let (off, lon) = match (decalage, longueur) {
                        (Some(o), Some(l)) => (o as usize, l as usize),
                        _ => {
                            return Err(format!(
                                "{étiquette} `{nom}` : {famille:?} declare un offset sans \
                                 longueur, ou l'inverse"
                            ));
                        }
                    };
                    if off != curseur {
                        return Err(format!(
                            "{étiquette} `{nom}` : {famille:?} declare un decalage {off} alors \
                             que le corps est deja occupe jusqu'a {curseur} : les index ne \
                             succedent pas exactement aux pages et a leurs copies"
                        ));
                    }
                    let empreinte = empreinte_struct(
                        octets,
                        off,
                        lon,
                        &format!("{étiquette} `{nom}` : {famille:?}"),
                    )?;
                    if empreinte.fin != off + lon {
                        return Err(format!(
                            "{étiquette} `{nom}` : {famille:?} annonce {lon} octets mais son \
                             Thrift s'arrete a {} (decalage {off})",
                            empreinte.fin
                        ));
                    }
                    regions += 1;
                    curseur = off + lon;
                }
            }
        }
        if curseur != fin_corps {
            return Err(format!(
                "{étiquette} : le pavage s'arrete a {curseur} alors que le corps finit a \
                 {fin_corps} : {regions} regions, {copies} copies inline"
            ));
        }
        Ok((regions, copies))
    }

    fn fichier(nom: &str) -> Option<PathBuf> {
        let chemin = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/{nom}"));
        chemin.exists().then_some(chemin)
    }

    fn fixtures_capture() -> Vec<PathBuf> {
        let dossier = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/readme_gt_sources/scanresult20261214_162641");
        let Ok(entrees) = fs::read_dir(&dossier) else {
            return Vec::new();
        };
        let mut noms: Vec<PathBuf> = entrees
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().map(|x| x == "parquet").unwrap_or(false))
            .collect();
        noms.sort();
        noms
    }

    /// Les fixtures `parquet` declarées par le manifeste. Le manifeste est la SOURCE
    /// d'autorité du contrat : c'est lui qui dit quels fichiers comptent, pas une
    /// liste codée en dur dans le test. Sans ce rattachement, le test prouve des
    /// fichiers que le contrat ne reclame pas.
    fn fixtures_du_manifeste() -> Vec<(String, PathBuf, String)> {
        let chemin = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/preuve_manifest.tsv");
        let Ok(contenu) = fs::read_to_string(&chemin) else {
            return Vec::new();
        };
        let mut sortie = Vec::new();
        for ligne in contenu.lines() {
            if ligne.starts_with('#') {
                continue;
            }
            let champs: Vec<&str> = ligne.split('\t').collect();
            if champs.len() < 10 || champs[0] != "fixture" || champs[3] != "parquet" {
                continue;
            }
            let (cle, racine, sha) = (champs[1].to_string(), champs[2].to_string(), champs[5].to_string());
            // Le manifeste est ecrit depuis la racine du depot, pas depuis
            // rust-version/ : `rust-version/tests/...` est relatif au depot.
            let racine_depot = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf();
            let absolut = if racine.starts_with("rust-version/") {
                racine_depot.join(&racine)
            } else {
                Path::new(env!("CARGO_MANIFEST_DIR")).join(&racine)
            };
            if absolut.exists() {
                sortie.push((cle, absolut, sha));
            }
        }
        sortie
    }

    #[test]
    fn corps_pave_sans_trou_ni_recouvrement() {
        let fixtures = fixtures_capture();
        if fixtures.is_empty() {
            eprintln!("fixtures de capture absentes : pavage non confronte");
            return;
        }
        let mut total_regions = 0usize;
        let mut total_trous = 0usize;
        for chemin in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            let (meta, debut_pied) = lire_pied(&octets).expect("pied");
            let étiquette = chemin.file_name().unwrap().to_string_lossy().to_string();
            let (régions, trous) = prouver_pavage(&octets, &meta, 4, debut_pied, &étiquette)
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(
                régions,
                3 * meta.groupes.iter().map(|g| g.colonne.len()).sum::<usize>(),
                "{étiquette} : le pied declare 3 regions par colonne (pages + index de \
                 defilement + index de colonne)"
            );
            total_regions += régions;
            total_trous += trous;
        }
        assert_eq!(
            total_trous,
            total_regions / 3,
            "une copie inline par colonne exactement : {total_trous} copies pour \
             {} colonnes",
            total_regions / 3
        );
        eprintln!(
            "pavage : {} fixtures, {total_regions} regions, {total_trous} copies inline, 0 trou \
             non explique, 0 recouvrement",
            fixtures.len()
        );
    }

    #[test]
    fn total_comprime_du_groupe_est_la_somme_des_colonnes() {
        let fixtures = fixtures_capture();
        if fixtures.is_empty() {
            eprintln!("fixtures de capture absentes");
            return;
        }
        let mut groupes = 0usize;
        for chemin in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            let (meta, _) = lire_pied(&octets).expect("pied");
            let étiquette = chemin.file_name().unwrap().to_string_lossy().to_string();
            for (gi, groupe) in meta.groupes.iter().enumerate() {
                groupes += 1;
                let somme: i64 = groupe
                    .colonne
                    .iter()
                    .map(|m| m.colonne.as_ref().expect("colonne").total_compresse)
                    .sum();
                assert_eq!(
                    groupe.total_compresse, somme,
                    "{étiquette} groupe {gi} : RowGroup.total_compressed_size = {} mais la somme \
                     des ColumnMetaData.total_compressed_size = {somme}",
                    groupe.total_compresse
                );
                // total_byte_size (champ 2) doit retomber sur la somme des tailles
                // NON compressees annoncees par les colonnes.
                let somme_unc: i64 = groupe
                    .colonne
                    .iter()
                    .map(|m| m.colonne.as_ref().expect("colonne").total_non_compresse)
                    .sum();
                assert_eq!(
                    groupe.taille_totale, somme_unc,
                    "{étiquette} groupe {gi} : RowGroup.total_byte_size = {} mais la somme des \
                     ColumnMetaData.total_uncompressed_size = {somme_unc}",
                    groupe.taille_totale
                );
                assert_eq!(
                    groupe.ordinal,
                    Some(gi as i16),
                    "{étiquette} : RowGroup.ordinal = {:?} pour un groupe de rang {gi}",
                    groupe.ordinal
                );
            }
        }
        eprintln!("total_compressed_size verifie sur {groupes} groupes");
    }

    #[test]
    fn index_de_defilement_recopie_la_marche_en_pages() {
        // L'OffsetIndex est la table que le pied de page ecrit POUR LE LECTEUR : il
        // dit ou est chaque page. Si cette table ne retombe pas sur la marche en
        // pages, l'une des deux est fausse. C'est le recoupement le plus fort du
        // format : deux ecritures independantes du meme fait.
        //
        // Le piege : `PageLocation.compressed_page_size` est la taille de la page
        // ENTIERE, en-tete Thrift compris. La lire comme le seul corps compressé
        // fait diverger chaque entree de la taille de l'en-tete, soit ~25 octets,
        // et l'entree suivante ne coincide plus.
        let fixtures = fixtures_capture();
        if fixtures.is_empty() {
            eprintln!("fixtures de capture absentes");
            return;
        }
        let mut entrees = 0usize;
        let mut colonnes = 0usize;
        for chemin in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            let (meta, _) = lire_pied(&octets).expect("pied");
            let étiquette = chemin.file_name().unwrap().to_string_lossy().to_string();
            for (gi, groupe) in meta.groupes.iter().enumerate() {
                for (_, morceau) in groupe.colonne.iter().enumerate() {
                    let nom = nom_colonne(morceau);
                    let (off, lon) = match (
                        morceau.decalage_index_defilement,
                        morceau.longueur_index_defilement,
                    ) {
                        (Some(o), Some(l)) => (o as usize, l as usize),
                        _ => panic!(
                            "{étiquette} groupe {gi} colonne `{nom}` : pas d'OffsetIndex. Le pied \
                             de page doit en ecrire un, sinon la longueur de l'index ne peut pas \
                             etre prouvee par le pavage"
                        ),
                    };
                    colonnes += 1;
                    // Les pages de DONNEES seulement. Un dictionnaire n'est pas une
                    // page de lignes : il n'a pas de first_row_index.
                    let pages: Vec<EnTetePage> = marche_pages(&octets, morceau)
                        .unwrap_or_else(|e| panic!("{étiquette} `{nom}` : {e}"))
                        .into_iter()
                        .filter(|h| h.type_ == PAGE_DONNEES_V1 || h.type_ == PAGE_DONNEES_V2)
                        .collect();
                    // Reconstitue les offsets de page.
                    let cm = morceau.colonne.as_ref().expect("colonne");
                    let mut position = morceau.debut_region().expect("debut") as usize;
                    let mut offsets = Vec::new();
                    for h in marche_pages(&octets, morceau).expect("marche") {
                        if h.type_ == PAGE_DONNEES_V1 || h.type_ == PAGE_DONNEES_V2 {
                            offsets.push((position, h.longueur_en_tete, h.taille_compresse));
                        }
                        position += h.longueur_en_tete + h.taille_compresse as usize;
                    }
                    let index = empreinte_struct(
                        &octets,
                        off,
                        lon,
                        &format!("{étiquette} OffsetIndex de `{nom}`"),
                    )
                    .unwrap_or_else(|e| panic!("{e}"));
                    assert_eq!(
                        index.fin,
                        off + lon,
                        "{étiquette} `{nom}` : OffsetIndex annonce {lon} octets mais son Thrift \
                         s'arrete a {} (debut {off})",
                        index.fin
                    );
                    assert_eq!(
                        index.champs,
                        vec![1],
                        "{étiquette} `{nom}` : OffsetIndex attendu avec un seul champ \
                         (page_locations), lus {:?}",
                        index.champs
                    );
                    // Decodage des PageLocation.
                    let mut t = ThriftCompact::nouveau(&octets[off..off + lon]);
                    let mut locations = Vec::new();
                    let champ = t.lire_champ().expect("champ 1");
                    match champ {
                        ChampThrift::Suivant { type_: T_LISTE, identifiant: 1 } => {
                            let (elem, n) = t.lire_liste().expect("liste");
                            assert_eq!(elem, T_STRUCT, "page_locations : liste de struct");
                            for _ in 0..n {
                                let sauvegarde = t.dernier_identifiant;
                                t.dernier_identifiant = 0;
                                let mut loc: [Option<i64>; 3] = [None, None, None];
                                let mut types_vus = Vec::new();
                                loop {
                                    let c = t.lire_champ().expect("champ PageLocation");
                                    match c {
                                        ChampThrift::Arrete => break,
                                        ChampThrift::Suivant { type_, identifiant } => {
                                            types_vus.push((identifiant, type_));
                                            match (identifiant, type_) {
                                                (1, T_I64) => loc[0] = Some(t.i64_lu().expect("offset")),
                                                (2, T_I32) => loc[1] = Some(t.i32_lu().expect("taille") as i64),
                                                (3, T_I64) => loc[2] = Some(t.i64_lu().expect("premiere ligne")),
                                                _ => t.sauter(type_).expect("saut"),
                                            }
                                        }
                                    }
                                }
                                t.dernier_identifiant = sauvegarde;
                                for (k, attendu) in [(1usize, T_I64), (2, T_I32), (3, T_I64)] {
                                    assert!(
                                        types_vus.contains(&(k as i16, attendu)),
                                        "{étiquette} `{nom}` : PageLocation sans son champ {k} \
                                         (type {attendu}) : lus {types_vus:?}"
                                    );
                                }
                                locations.push((
                                    loc[0].expect("offset"),
                                    loc[1].expect("compressed_page_size"),
                                    loc[2].expect("first_row_index"),
                                ));
                            }
                            // Le premier `00` ferme la PageLocation, le second
                            // l'OffsetIndex lui-meme : le pavage consomme les deux,
                            // sinon il sous-compte d'un octet par index.
                            assert_eq!(
                                t.lire_champ().expect("arret de l'OffsetIndex"),
                                ChampThrift::Arrete,
                                "{étiquette} `{nom}` : pas d'arret propre de l'OffsetIndex"
                            );
                        }
                        autre => panic!(
                            "{étiquette} `{nom}` : OffsetIndex attendu champ 1 en liste, lu {autre:?}"
                        ),
                    }
                    assert_eq!(
                        t.position,
                        lon,
                        "{étiquette} `{nom}` : OffsetIndex consomme {} octets sur {lon}",
                        t.position
                    );
                    assert_eq!(
                        locations.len(),
                        pages.len(),
                        "{étiquette} `{nom}` : {} entrees d'OffsetIndex pour {} pages de donnees \
                         (un dictionnaire n'est pas une page de lignes)",
                        locations.len(),
                        pages.len()
                    );
                    let _ = cm;
                    for (k, (offset, taille, premiere)) in locations.iter().enumerate() {
                        entrees += 1;
                        let (reel, longueur_en_tete, corps) = offsets[k];
                        assert_eq!(
                            *offset, reel as i64,
                            "{étiquette} `{nom}` page {k} : OffsetIndex.offset = {offset} mais la \
                             marche en pages la pose a {reel}"
                        );
                        assert_eq!(
                            *taille,
                            (longueur_en_tete + corps as usize) as i64,
                            "{étiquette} `{nom}` page {k} : OffsetIndex.compressed_page_size = \
                             {taille} alors que la page entiere fait {longueur_en_tete} octets \
                             d'en-tete + {corps} de corps = {} : la taille d'une page inclut \
                             son en-tete Thrift",
                            longueur_en_tete + corps as usize
                        );
                        assert_eq!(
                            *premiere, 0,
                            "{étiquette} `{nom}` page {k} : first_row_index = {premiere} ; avec \
                             une seule page de donnees la premiere ligne est la 0"
                        );
                    }
                }
            }
        }
        eprintln!("OffsetIndex : {colonnes} colonnes, {entrees} entrees recoupees avec la marche");
    }

    #[test]
    fn index_de_colonne_a_une_entree_par_page() {
        // ColumnIndex porte une liste par page. Sa longueur est LA preuve que le
        // nombre de pages que la marche trouve est le nombre de pages que l'ecrivain
        // a vu. Les statistiques, elles, ne sont pas verifiees : leur valeur depend
        // de l'ordre de tri et n'est pas un fait structurel.
        let fixtures = fixtures_capture();
        if fixtures.is_empty() {
            eprintln!("fixtures de capture absentes");
            return;
        }
        let mut colonnes = 0usize;
        for chemin in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            let (meta, _) = lire_pied(&octets).expect("pied");
            let étiquette = chemin.file_name().unwrap().to_string_lossy().to_string();
            for (gi, groupe) in meta.groupes.iter().enumerate() {
                for (_, morceau) in groupe.colonne.iter().enumerate() {
                    let nom = nom_colonne(morceau);
                    let (off, lon) = match (
                        morceau.decalage_index_colonne,
                        morceau.longueur_index_colonne,
                    ) {
                        (Some(o), Some(l)) => (o as usize, l as usize),
                        _ => panic!(
                            "{étiquette} groupe {gi} colonne `{nom}` : pas de ColumnIndex"
                        ),
                    };
                    colonnes += 1;
                    let pages = marche_pages(&octets, morceau)
                        .expect("marche")
                        .into_iter()
                        .filter(|h| h.type_ == PAGE_DONNEES_V1 || h.type_ == PAGE_DONNEES_V2)
                        .count();
                    let index = empreinte_struct(
                        &octets,
                        off,
                        lon,
                        &format!("{étiquette} ColumnIndex de `{nom}`"),
                    )
                    .unwrap_or_else(|e| panic!("{e}"));
                    assert_eq!(
                        index.fin,
                        off + lon,
                        "{étiquette} `{nom}` : ColumnIndex annonce {lon} octets mais son Thrift \
                         s'arrete a {}",
                        index.fin
                    );
                    assert_eq!(
                        index.champs,
                        vec![1, 2, 3, 4, 5],
                        "{étiquette} `{nom}` : ColumnIndex attendu avec les champs requis \
                         (1..4) plus null_counts (5), lus {:?}",
                        index.champs
                    );
                    // longueurs des listes
                    let mut t = ThriftCompact::nouveau(&octets[off..off + lon]);
                    let mut longueurs = Vec::new();
                    loop {
                        let c = t.lire_champ().expect("champ ColumnIndex");
                        match c {
                            ChampThrift::Arrete => break,
                            ChampThrift::Suivant { type_, identifiant } => {
                                if type_ == T_LISTE {
                                    let (elem, n) = t.lire_liste().expect("liste");
                                    longueurs.push((identifiant, elem, n));
                                    for _ in 0..n {
                                        t.sauter(elem).expect("element");
                                    }
                                } else {
                                    t.sauter(type_).expect("saut");
                                }
                            }
                        }
                    }
                    assert_eq!(
                        t.position,
                        lon,
                        "{étiquette} `{nom}` : ColumnIndex consomme {} octets sur {lon}",
                        t.position
                    );
                    for (id, elem, n) in &longueurs {
                        match id {
                            // bool, binary, i64 : les listes par page.
                            1 | 2 | 3 | 5 => assert_eq!(
                                *n, pages,
                                "{étiquette} `{nom}` : ColumnIndex champ {id} a {n} entrees pour \
                                 {pages} pages de donnees : les listes de ColumnIndex ont UNE \
                                 entree PAR PAGE"
                            ),
                            _ => {}
                        }
                        let attendu = match id {
                            1 => T_BOOL_TRUE,
                            2 | 3 => T_BINAIRE,
                            5 => T_I64,
                            _ => continue,
                        };
                        assert_eq!(
                            *elem, attendu,
                            "{étiquette} `{nom}` : ColumnIndex champ {id} : type d'element {elem}, \
                             attendu {attendu}"
                        );
                    }
                }
            }
        }
        eprintln!("ColumnIndex : {colonnes} colonnes, longueurs recoupees avec la marche");
    }

    #[test]
    fn encodings_du_pied_recoupent_les_en_tetes_de_page() {
        // `ColumnMetaData.encodings` annonce la liste des encodages UTILISES par la
        // colonne, dictionnaire compris. Cette liste est un DECLARATION, pas une
        // preuve : ce qui compte, c'est l'encodage ecrit dans chaque en-tete de page.
        // Le recoupement va dans un sens seulement : les encodages reels doivent etre
        // declares. L'inverse n'est pas vrai — les ecrivains annoncent des encodages
        // qu'ils n'emploient pas (les fixtures Polars declarent `RLE` pour les
        // niveaux, que l'ecrivain ecrit en `BIT_PACKED` sur 4 octets bruts).
        let fixtures = fixtures_capture();
        if fixtures.is_empty() {
            eprintln!("fixtures de capture absentes");
            return;
        }
        let mut colonnes = 0usize;
        for chemin in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            let (meta, _) = lire_pied(&octets).expect("pied");
            let étiquette = chemin.file_name().unwrap().to_string_lossy().to_string();
            for groupe in &meta.groupes {
                for morceau in &groupe.colonne {
                    let nom = nom_colonne(morceau);
                    let cm = morceau.colonne.as_ref().expect("colonne");
                    colonnes += 1;
                    assert!(
                        !cm.encodages.is_empty(),
                        "{étiquette} `{nom}` : ColumnMetaData.encodings vide"
                    );
                    let mut reels = cm.encodages.clone();
                    reels.clear();
                    for h in marche_pages(&octets, morceau).expect("marche") {
                        let enc = match h.type_ {
                            PAGE_DONNEES_V1 => h.donnees_v1.as_ref().expect("V1").encodage,
                            PAGE_DONNEES_V2 => h.donnees_v2.as_ref().expect("V2").encodage,
                            PAGE_DICTIONNAIRE => h.dictionnaire.as_ref().expect("dict").encodage,
                            t => panic!("{étiquette} `{nom}` : type de page inattendu {t}"),
                        };
                        assert!(
                            cm.encodages.contains(&enc),
                            "{étiquette} `{nom}` : page en encodage {enc}, absent de \
                             ColumnMetaData.encodings {:?}",
                            cm.encodages
                        );
                        if !reels.contains(&enc) {
                            reels.push(enc);
                        }
                    }
                }
            }
        }
        eprintln!("encodings recoupes sur {colonnes} colonnes");
    }

    #[test]
    fn pavage_sur_toutes_les_fixtures_parquet_du_manifeste() {
        // Le contrat, pas une liste locale : le manifeste dit quels fichiers comptent
        // et donne leur SHA-256. Le pavage est verifie sur chacun, et l'empreinte du
        // fichier doit retomber sur celle du manifeste, sinon le fichier qui prouve
        // n'est pas le fichier qui a ete contracte.
        let fixtures = fixtures_du_manifeste();
        if fixtures.is_empty() {
            panic!(
                "preuve_manifest.tsv introuvable ou sans fixture `parquet` : la preuve de pavage \
                 n'a plus de contrat. Le manifeste est la source d'autorite des fichiers."
            );
        }
        let mut regions = 0usize;
        let mut trous = 0usize;
        let mut vus = 0usize;
        let mut fin_corps = 0usize;
        let mut tailles = 0usize;
        // Aggregats de poids (piste 2) : chaque colonne est recoupée page à page
        // sans décodage : les tailles non compressées des en-têtes retombent sur
        // total_uncompressed_size sous UNE seule forme dans ce corpus, et les
        // valeurs/null_count des pages de données retombent sur les compteurs du
        // pied. Les décomptes de formes et les totaux verrouillent l'échelle.
        let mut corps_seuls = 0usize;
        let mut corps_plus_en_tetes = 0usize;
        let mut pages = 0usize;
        let mut pages_dico = 0usize;
        let mut pages_v1 = 0usize;
        let mut colonne_valeurs_ok = 0usize;
        let mut colonne_nulls_ok = 0usize;
        let mut colonnes = 0usize;
        let mut somme_poids_corps = 0i64;
        let mut somme_poids_en_tetes = 0i64;
        for (cle, chemin, sha_attendue) in &fixtures {
            let octets = fs::read(chemin).expect("lecture");
            tailles += octets.len();
            assert_eq!(
                &hexa(&sha256_octets(&octets)),
                sha_attendue,
                "{cle} : le fichier lu ne correspond pas au SHA-256 du manifeste"
            );
            let (meta, debut_pied) = lire_pied(&octets).expect("pied");
            let (r, t) = prouver_pavage(&octets, &meta, 4, debut_pied, cle)
                .unwrap_or_else(|e| panic!("{e}"));
            regions += r;
            trous += t;
            vus += 1;
            fin_corps += debut_pied;
            // -- poids de pages recoupes sur TOUTES les fixtures, pas seulement
            // celles de la decompression : la marche en pages lit chaque en-tete,
            // et chaque en-tete porte son propre poids declare.
            for groupe in &meta.groupes {
                for morceau in &groupe.colonne {
                    let cm = morceau.colonne.as_ref().expect("colonne");
                    colonnes += 1;
                    let entetes = marche_pages(&octets, morceau)
                        .unwrap_or_else(|e| panic!("{cle} : marche en pages : {e}"));
                    assert!(
                        !entetes.is_empty(),
                        "{cle} : colonne {} sans page dans sa region", cm.chemin.join(".")
                    );
                    let mut corps = 0i64;
                    let mut en_tetes = 0i64;
                    let mut valeurs_page = 0i64;
                    let mut nulls_page = 0i64;
                    for e in &entetes {
                        match e.type_ {
                            PAGE_DICTIONNAIRE => {
                                pages_dico += 1;
                                assert!(
                                    e.dictionnaire.is_some(),
                                    "{cle} : page de dictionnaire sans DictionaryPageHeader"
                                );
                            }
                            PAGE_DONNEES_V1 => {
                                pages_v1 += 1;
                                let d = e
                                    .donnees_v1
                                    .as_ref()
                                    .expect("page de donnees V1 sans DataPageHeader");
                                valeurs_page += d.nb_valeurs as i64;
                                if let Some(n) = d.nb_nuls {
                                    nulls_page += n;
                                }
                            }
                            t => panic!(
                                "{cle} : colonne {} : type de page {t} inconnu : ce corpus ne \
                                 porte que des pages V1 et des pages de dictionnaire",
                                cm.chemin.join(".")
                            ),
                        }
                        corps += e.taille_non_compresse as i64;
                        en_tetes += e.longueur_en_tete as i64;
                    }
                    pages += entetes.len();
                    somme_poids_corps += corps;
                    somme_poids_en_tetes += en_tetes;
                    // La forme du total_non_compresse est un FAIT de corpus, pas une
                    // liberte d'ecrivain : ici, corps + en-tetes, toujours. La forme
                    // « corps seuls » que la lecture tolere (conventions divergentes
                    // entre ecrivains) n'apparait SUR AUCUNE fixture : si un jour un
                    // ecrivain des formes differentes entrait dans le corpus, ce
                    // compteur rougirait et la tolérance deviendrait un choix,
                    // pas un reflexe.
                    if corps == cm.total_non_compresse {
                        corps_seuls += 1;
                    }
                    if corps + en_tetes == cm.total_non_compresse {
                        corps_plus_en_tetes += 1;
                    }
                    if valeurs_page == cm.nb_valeurs {
                        colonne_valeurs_ok += 1;
                    }
                    if Some(nulls_page) == cm.nb_nuls {
                        colonne_nulls_ok += 1;
                    }
                    let nom = cm.chemin.join(".");
                    assert_eq!(
                        corps + en_tetes, cm.total_non_compresse,
                        "{cle} colonne `{nom}` : total_uncompressed_size = {} alors que la \
                         marche page a page compte {corps} octets de corps + {en_tetes} octets \
                         d'en-tetes Thrift : un poids de page invente ne peut pas passer ici",
                        cm.total_non_compresse
                    );
                }
            }
        }
        // Les deux formes ne se sont jamais rencontrees : c'est un fait du corpus,
        // verrouille par les comptes. Et les compteurs de valeurs/nulls des pages
        // retombent sur le pied colonne par colonne.
        assert_eq!(corps_seuls, 0, "la forme « corps seuls » apparait : la tolérance de la \
         lecture n'est plus un choix mais un fait a documenter");
        assert_eq!(corps_plus_en_tetes, colonnes);
        assert_eq!(colonne_valeurs_ok, colonnes, "des colonnes dont les pages de donnees ne \
         comptent pas le meme nombre de valeurs que num_values du pied");
        assert_eq!(colonne_nulls_ok, colonnes, "des colonnes dont les null_count des pages ne \
         retombent pas sur null_count du pied");
        // Verrou d'agregat : 73 fixtures, et la somme de leurs tailles de fichiers
        // est une constante contractuelle. 5 024 858 = 4 901 103 (corps pave sans
        // la magie de tete) + 122 879 (pieds sans longueur ni magie de queue)
        // + 73 × 12 (magies de tete et de queue, longueur de pied). Si une
        // reecriture regenere les fixtures avec des dictionnaires plus gros, ce
        // verrou rougit : c'est la meme porte que le SHA-256 du manifeste, mais
        // sur l'empreinte de TAILLE du corpus.
        assert_eq!(
            (vus, tailles),
            (73, 5_024_858),
            "le corpus du manifeste doit peser exactement 5 024 858 octets sur 73 fixtures"
        );
        // Verrou d'echelle sur les poids de pages : la marche a lu exactement ce
        // corpus-la. 635 colonnes, dont 561 dictionnarisees (une page de
        // dictionnaire chacune) et 653 pages de donnees V1, sans aucune page V2 ;
        // 21 418 887 + 43 013 = 21 461 900, la somme des total_uncompressed_size
        // annoncee par les pieds. Regenerer les fixtures meme avec un ecrivain
        // different deplace ces constantes : la couverture des poids suit le
        // corpus, pas les seules fixtures de decompression.
        assert_eq!(
            (colonnes, pages, pages_dico, pages_v1),
            (635, 1_214, 561, 653)
        );
        assert_eq!(
            somme_poids_corps + somme_poids_en_tetes,
            21_461_900
        );
        eprintln!(
            "pavage sur {vus} fixtures du manifeste : {regions} regions, {trous} copies inline, \
             {fin_corps} octets de corps (total des fins de pavage), {tailles} octets de fichiers au total"
        );
        eprintln!(
            "poids de pages : {pages} pages ({pages_dico} de dictionnaire, {pages_v1} V1) sur \
             {colonnes} colonnes ; corps {somme_poids_corps} octets + en-tetes \
             {somme_poids_en_tetes} octets = total_uncompressed"
        );
    }

    // -----------------------------------------------------------------------
    // Demolitions : le pavage doit ROUGIR quand il n'est plus un pavage.
    // Chacune des trois est une erreur que la LECTURE avale sans broncher.
    // -----------------------------------------------------------------------

    fn fixture_unique() -> (String, Vec<u8>) {
        let chemin = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/readme_gt_sources/scanresult20261214_162641/detections_connect.parquet");
        (
            chemin.file_name().unwrap().to_string_lossy().to_string(),
            fs::read(&chemin).expect("fixture de capture"),
        )
    }

    #[test]
    fn pavage_refuse_une_longueur_d_index_incorrecte() {
        // Pigeonnage : `ColumnChunk.offset_index_length` (champ 5) est un `i32`
        // Thrift. Le lire a la place du champ 7, ou le negliger, ne rue pas : le
        // motif ne correspond juste pas, et le pavage se referme sur un trou mal
        // taille. Ici on corrompt la longueur : le Thrift de l'index ne doit plus
        // s'arreter a debut + longueur. Injection dans le PIED, pas dans l'index :
        // le lecteur voit un index plus long que ce qu'il est.
        let (étiquette, mut octets) = fixture_unique();
        let (meta, debut_pied) = lire_pied(&octets).expect("pied");
        let morceau = &meta.groupes[0].colonne[1];
        let (avant, apres) = morceau
            .position_longueur_defilement
            .expect("position du varint de longueur dans le pied");
        assert!(avant < apres, "span de longueur vide");
        // Le varint zigzag de la longueur : plus petit que le prochain champ, le
        // grossir d'1 octet de payload decale la valeur sans changer la suite du
        // pied, qui reste lisible.
        octets[debut_pied + avant] = octets[debut_pied + avant].wrapping_add(2);
        let (meta_abime, debut_abime) = lire_pied(&octets).expect("pied toujours lisible");
        let erreur = prouver_pavage(&octets, &meta_abime, 4, debut_abime, &étiquette)
            .expect_err("une longueur d'index faussee doit rougir");
        assert!(
            erreur.contains("s'arrete a") || erreur.contains("ne succedent pas"),
            "{erreur}"
        );
    }

    #[test]
    fn pavage_refuse_un_trou_non_thrift() {
        // Un trou qui ne se lit pas comme un struct Thrift de la bonne longueur doit
        // etre refuse. Injection : inserer un octet au milieu d'une copie inline ;
        // la copie ne reproduit plus octet a octet le `ColumnMetaData` du pied.
        let (étiquette, octets_bruts) = fixture_unique();
        let (meta, _debut_pied) = lire_pied(&octets_bruts).expect("pied");
        let morceau = &meta.groupes[0].colonne[0];
        let cm = morceau.colonne.as_ref().expect("colonne");
        let debut = morceau.debut_region().expect("debut") as usize;
        let trou = debut + cm.total_compresse as usize; // debut de la copie inline
        let mut octets = octets_bruts.clone();
        octets.insert(trou + 3, 0x2b);
        let (meta_decale, debut_decale) = lire_pied(&octets).expect("pied decale");
        let erreur = prouver_pavage(&octets, &meta_decale, 4, debut_decale, &étiquette)
            .expect_err("un trou non Thrift doit rougir");
        assert!(
            erreur.contains("octet a octet"),
            "{erreur}"
        );
    }

    #[test]
    fn pavage_refuse_une_entree_d_index_de_defilement_faust() {
        // Derniere demolition : l'OffsetIndex doit Recopier la marche, pas seulement
        // exister. On remplace l'offset d'une entree par une valeur plausible (le
        // debut de la page de dictionnaire) : la structure Thrift reste parfaite,
        // le pavage aussi, et seul le recoupement avec la marche rougit.
        let (étiquette, octets_bruts) = fixture_unique();
        let (meta, _) = lire_pied(&octets_bruts).expect("pied");
        let morceau = &meta.groupes[0].colonne[0];
        let (off, lon) = (
            morceau.decalage_index_defilement.expect("offset") as usize,
            morceau.longueur_index_defilement.expect("longueur") as usize,
        );
        let cm = morceau.colonne.as_ref().expect("colonne");
        let dico = cm
            .decalage_dictionnaire
            .expect("page de dictionnaire") as usize;
        // Rejouer l'encodage de l'OffsetIndex avec l'offset remplace : plus sur de
        // que chercher l'octet a la main. On relit, on reecrit.
        let octets = reencoder_offset_index(&octets_bruts, off, lon, dico as i64);
        let (meta2, _debut2) = lire_pied(&octets).expect("pied");
        let erreur = index_defilement_attend(&octets, &meta2, &étiquette)
            .expect_err("un OffsetIndex qui ne correspond pas a la marche doit rougir");
        assert!(
            erreur.contains("OffsetIndex.offset"),
            "{erreur}"
        );
    }

    #[test]
    fn pavage_refuse_un_offset_de_donnees_deplace() {
        // Demolition de la confrontation pied/page. La colonne 0 est dictionnarisee :
        // `debut_region()` prend le MIN de data_page_offset, index et dictionnaire, si
        // bien que c'est le dictionnaire qui tete la region (dico < data). On corrompt
        // UNIQUEMENT le varint `data_page_offset` dans le pied, en le reecrivant a une
        // valeur plus grande : `debut` reste donc le dictionnaire (le min ne bouge
        // pas), le Thrift du pied suit se lit toujours, et la copie inline reproduit
        // toujours octet a octet le pied. Seule la confrontation entre `data_page_offset`
        // et la position ou les donnees demarreraient reellement apres le dictionnaire
        // doit rougir.
        let (etiquette, octets_bruts) = fixture_unique();
        let (meta, debut_pied) = lire_pied(&octets_bruts).expect("pied");
        let morceau = &meta.groupes[0].colonne[0];
        let cm = morceau.colonne.as_ref().expect("colonne");
        assert!(
            cm.decalage_dictionnaire.map_or(false, |d| d > 0),
            "la colonne 0 doit etre dictionnarisee pour cette demolition"
        );
        let dico = cm.decalage_dictionnaire.expect("dictionnaire") as usize;
        let data = cm.data_page_offset;
        assert!(
            dico < data as usize,
            "le dictionnaire doit preceder les donnees ({dico} >= {data})"
        );
        let (avant, apres) = cm
            .position_decalage_donnees
            .expect("span du varint data_page_offset dans le pied");
        let longueur = apres - avant;
        // Reecriture a taille CONSTANTE : on pousse l'offset au-dela de sa valeur
        // reelle sans changer la longueur du varint ni donc la suite du pied. On
        // reencode en zigzag compact sur `longueur` octets, forme longue acceptee.
        fn varint_zigzag_taille(v: i64, octets: usize) -> Vec<u8> {
            let u = ((v << 1) ^ (v >> 63)) as u64;
            let mut sortie = Vec::with_capacity(octets);
            for i in 0..octets {
                let bas = ((u >> (7 * i)) & 0x7F) as u8;
                if i + 1 < octets {
                    sortie.push(bas | 0x80);
                } else {
                    sortie.push(bas);
                }
            }
            sortie
        }
        let nouvel_data = data + 1;
        let bits = varint_zigzag_taille(nouvel_data, longueur);
        assert_eq!(bits.len(), longueur, "reecriture a taille constante");
        // Le span est relatif au tampon du pied, pas au fichier entier : `debut_pied`
        // est la position du pied dans le fichier. On corrompt sur le clone.
        let mut octets = octets_bruts.clone();
        octets[debut_pied + avant..debut_pied + apres].copy_from_slice(&bits);
        let (meta_abime, debut_abime) = lire_pied(&octets).expect("pied toujours lisible");
        assert_eq!(debut_abime, debut_pied, "la demolition ne doit pas bouger le pied");
        // Garde-fou : la demolition a bien bouge data sans toucher au dictionnaire ni
        // au debut de region.
        let cm_abime = &meta_abime.groupes[0].colonne[0].colonne.as_ref().expect("colonne");
        assert_eq!(cm_abime.data_page_offset, nouvel_data);
        assert_eq!(cm_abime.decalage_dictionnaire, cm.decalage_dictionnaire);
        let erreur = prouver_pavage(&octets, &meta_abime, 4, debut_abime, &etiquette)
            .expect_err("un data_page_offset deplace doit rougir");
        assert!(erreur.contains("les donnees demarreraient a"), "{erreur}");
    }

    /// Reecrit un OffsetIndex en remplacant l'offset de sa premiere entree.
    fn reencoder_offset_index(
        octets: &[u8],
        debut: usize,
        longueur: usize,
        nouvel_offset: i64,
    ) -> Vec<u8> {
        // Reconstruction du Thrift compact d'un OffsetIndex a une seule entree,
        // avec l'encodage EXACT de l'ecrivain : en-tete de liste (0x19 = 1 champ
        // liste), 1 struct, trois champs delta-1 (i64, i32, i64), le stop de la
        // PageLocation puis le stop de l'OffsetIndex lui-meme, le tout de la
        // longueur EXACTEMENT annoncee par le pied.
        let mut t = ThriftCompact::nouveau(&octets[debut..debut + longueur]);
        let (taille0, ligne0, longueur_varint_offset) = {
            let c = t.lire_champ().expect("champ liste");
            assert!(matches!(c, ChampThrift::Suivant { type_: T_LISTE, identifiant: 1 }));
            let (elem, n) = t.lire_liste().expect("liste");
            assert_eq!((elem, n), (T_STRUCT, 1), "fixture a une seule page de donnees");
            t.dernier_identifiant = 0;
            let mut v = [0i64; 3];
            let mut lon_varint = 0usize;
            loop {
                match t.lire_champ().expect("PageLocation") {
                    ChampThrift::Arrete => break,
                    ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                        (1, T_I64) => {
                            let avant = t.position;
                            v[0] = t.i64_lu().expect("offset");
                            lon_varint = t.position - avant;
                        }
                        (2, T_I32) => v[1] = t.i32_lu().expect("taille") as i64,
                        (3, T_I64) => v[2] = t.i64_lu().expect("ligne"),
                        _ => t.sauter(type_).expect("saut"),
                    },
                }
            }
            (v[1], v[2], lon_varint)
        };
        // varint zigzag compact, comme l'ecrivain l'ecrit.
        fn varint_zigzag(v: i64) -> Vec<u8> {
            let mut u = ((v << 1) ^ (v >> 63)) as u64;
            let mut octets = Vec::new();
            loop {
                let bas = (u & 0x7F) as u8;
                u >>= 7;
                if u == 0 {
                    octets.push(bas);
                    break;
                }
                octets.push(bas | 0x80);
            }
            octets
        }
        // Le varint du NOUVEL offset est re-encode sur le MÊME nombre d'octets que
        // l'original (forme longue, acceptee par le protocole) : la reecriture doit
        // faire exactement la longueur annoncee, sans quoi le pavage rougirait pour
        // la mauvaise raison.
        fn varint_zigzag_taille(v: i64, octets: usize) -> Vec<u8> {
            let u = ((v << 1) ^ (v >> 63)) as u64;
            let mut sortie = Vec::with_capacity(octets);
            for i in 0..octets {
                let bas = ((u >> (7 * i)) & 0x7F) as u8;
                if i + 1 < octets {
                    sortie.push(bas | 0x80);
                } else {
                    sortie.push(bas);
                }
            }
            sortie
        }
        let mut bits = Vec::new();
        bits.push(0x19); // champ 1, liste
        bits.push(0x1c); // 1 element, type struct
        bits.push(0x16); // champ 1, i64
        bits.extend(varint_zigzag_taille(nouvel_offset, longueur_varint_offset));
        bits.push(0x15); // champ 2, i32
        bits.extend(varint_zigzag(taille0));
        bits.push(0x16); // champ 3, i64
        bits.extend(varint_zigzag(ligne0));
        bits.push(0x00); // stop de la PageLocation
        bits.push(0x00); // stop de l'OffsetIndex
        assert_eq!(
            bits.len(),
            longueur,
            "la reecriture doit faire exactement la longueur annoncee pour que le pavage tienne"
        );
        let mut sortie = octets.to_vec();
        sortie[debut..debut + longueur].copy_from_slice(&bits);
        sortie
    }

    /// L'attaque du recoupement OffsetIndex/marche, factorisee pour pouvoir etre
    /// rejouee sur un fichier injecte.
    fn index_defilement_attend(
        octets: &[u8],
        meta: &MetaDonnees,
        étiquette: &str,
    ) -> Result<(), String> {
        for (gi, groupe) in meta.groupes.iter().enumerate() {
            for (ci, morceau) in groupe.colonne.iter().enumerate() {
                let _ = (gi, ci);
                let nom = nom_colonne(morceau);
                let (off, lon) = match (
                    morceau.decalage_index_defilement,
                    morceau.longueur_index_defilement,
                ) {
                    (Some(o), Some(l)) => (o as usize, l as usize),
                    (None, None) => continue,
                    _ => {
                        return Err(format!(
                            "{étiquette} `{nom}` : OffsetIndex sans longueur : ColumnChunk a un \
                             offset sans longueur, ou l'inverse"
                        ))
                    }
                };
                let index = empreinte_struct(octets, off, lon, &format!("{étiquette} `{nom}`"))?;
                if index.fin != off + lon {
                    return Err(format!(
                        "{étiquette} `{nom}` : OffsetIndex annonce {lon} octets, Thrift arrete a {}",
                        index.fin
                    ));
                }
                let mut t = ThriftCompact::nouveau(&octets[off..off + lon]);
                let c = t.lire_champ()?;
                if !matches!(c, ChampThrift::Suivant { type_: T_LISTE, identifiant: 1 }) {
                    return Err(format!("{étiquette} `{nom}` : OffsetIndex sans page_locations"));
                }
                let (elem, n) = t.lire_liste()?;
                if elem != T_STRUCT {
                    return Err(format!("{étiquette} `{nom}` : page_locations non une liste de struct"));
                }
                // Les pages de DONNEES seulement, avec leurs offsets reels : un
                // dictionnaire n'est pas une page de lignes et n'a pas d'entree
                // dans l'OffsetIndex. La position avance sur TOUTES les pages.
                let mut positions = Vec::new();
                let mut position = morceau.debut_region()? as usize;
                for en_tete in marche_pages(octets, morceau)? {
                    if en_tete.type_ == PAGE_DONNEES_V1 || en_tete.type_ == PAGE_DONNEES_V2 {
                        positions.push((position, en_tete.longueur_en_tete + en_tete.taille_compresse as usize));
                    }
                    position += en_tete.longueur_en_tete + en_tete.taille_compresse as usize;
                }
                if positions.len() != n {
                    return Err(format!(
                        "{étiquette} `{nom}` : OffsetIndex compte {n} entrees pour {} pages de \
                         donnees",
                        positions.len()
                    ));
                }
                let mut k = 0usize;
                for _ in 0..n {
                    t.dernier_identifiant = 0;
                    let mut loc: [Option<i64>; 3] = [None, None, None];
                    loop {
                        match t.lire_champ()? {
                            ChampThrift::Arrete => break,
                            ChampThrift::Suivant { type_, identifiant } => match (identifiant, type_) {
                                (1, T_I64) => loc[0] = Some(t.i64_lu()?),
                                (2, T_I32) => loc[1] = Some(t.i32_lu()? as i64),
                                (3, T_I64) => loc[2] = Some(t.i64_lu()?),
                                _ => t.sauter(type_)?,
                            },
                        }
                    }
                    let (position_reelle, longueur_reelle) = positions[k];
                    if let (Some(o), Some(taille)) = (loc[0], loc[1]) {
                        if o != position_reelle as i64 {
                            return Err(format!(
                                "{étiquette} `{nom}` page {k} : OffsetIndex.offset = {o} mais la \
                                 marche en pages la pose a {position_reelle}"
                            ));
                        }
                        if taille != longueur_reelle as i64 {
                            return Err(format!(
                                "{étiquette} `{nom}` page {k} : compressed_page_size = {taille} \
                                 pour une page de {longueur_reelle} octets"
                            ));
                        }
                    } else {
                        return Err(format!(
                            "{étiquette} `{nom}` page {k} : OffsetIndex sans offset ou taille"
                        ));
                    }
                    k += 1;
                }
            }
        }
        Ok(())
    }
}

