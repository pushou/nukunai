//! Décodeur Thrift Compact Protocol, extrait de `tests/lecture_parquet.rs`.
//!
//! Ce décodeur est le SECOND LECTEUR du format Parquet du dépôt : les tests
//! `lecture_parquet.rs` relisent les fixtures sans parquet-rs ni polars, et tout
//! commence par ce décodeur Thrift compact. L'extraire en crate le rend
//! réutilisable (le briefing Qwen Flash section 11 le propose explicitement) et
//! sépare la question du FRAMING Thrift de la question du PAVAGE Parquet.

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

pub const T_STOP: u8 = 0;
pub const T_BOOL_TRUE: u8 = 1;
pub const T_BOOL_FALSE: u8 = 2;
pub const T_I8: u8 = 3;
pub const T_I16: u8 = 4;
pub const T_I32: u8 = 5;
pub const T_I64: u8 = 6;
pub const T_DOUBLE: u8 = 7;
pub const T_BINAIRE: u8 = 8;
pub const T_LISTE: u8 = 9;
pub const T_SET: u8 = 10;
pub const T_MAP: u8 = 11;
pub const T_STRUCT: u8 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChampThrift {
    Arrete,
    Suivant { type_: u8, identifiant: i16 },
}

pub struct ThriftCompact<'d> {
    pub octets: &'d [u8],
    pub position: usize,
    pub dernier_identifiant: i16,
}

impl<'d> ThriftCompact<'d> {
    pub fn nouveau(octets: &'d [u8]) -> Self {
        ThriftCompact {
            octets,
            position: 0,
            dernier_identifiant: 0,
        }
    }

    /// Une lecture Thrift : l'element decode, et l'empreinte OCTET BRUT de ce
    /// qu'il a consomme. Les deux comptent, pas la seule structure.
    ///
    pub fn octet(&mut self) -> Result<u8, String> {
        let o = *self
            .octets
            .get(self.position)
            .ok_or_else(|| "Thrift compact : bute sur la fin du tampon".to_string())?;
        self.position += 1;
        Ok(o)
    }

    pub fn varint(&mut self) -> Result<u64, String> {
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

    pub fn zigzag(&mut self) -> Result<i64, String> {
        let v = self.varint()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    pub fn i32_lu(&mut self) -> Result<i32, String> {
        let v = self.zigzag()?;
        i32::try_from(v).map_err(|_| format!("Thrift : i32 attendue, lu {v}"))
    }

    pub fn i64_lu(&mut self) -> Result<i64, String> {
        self.zigzag()
    }

    pub fn chaine(&mut self) -> Result<String, String> {
        let b = self.binaire()?;
        String::from_utf8(b.to_vec())
            .map_err(|e| format!("Thrift : binaire non UTF-8 : {e}"))
    }

    pub fn binaire(&mut self) -> Result<&'d [u8], String> {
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

    pub fn lire_champ(&mut self) -> Result<ChampThrift, String> {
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

    pub fn lire_liste(&mut self) -> Result<(u8, usize), String> {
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
    pub fn sauter_element(&mut self, type_: u8) -> Result<(), String> {
        match type_ {
            T_BOOL_TRUE | T_BOOL_FALSE => {
                self.octet()?;
                Ok(())
            }
            _ => self.sauter(type_),
        }
    }

    pub fn sauter(&mut self, type_: u8) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_sur_octet_nul() {
        let mut t = ThriftCompact::nouveau(&[0x00]);
        assert_eq!(t.lire_champ().expect("lecture"), ChampThrift::Arrete);
        assert_eq!(t.position, 1);
    }

    #[test]
    fn varint_zigzag_moins_un() {
        // -1 zigzag = 1 ; encode en un octet 0x01.
        let mut t = ThriftCompact::nouveau(&[0x01]);
        assert_eq!(t.zigzag().expect("zigzag"), -1);
    }

    #[test]
    fn struct_imbrique_restitue_le_contexte_du_parent() {
        // Un struct a son propre contexte d'identifiants : a la sortie du sous
        // struct, le parent doit retrouver SON dernier identifiant, pas celui du
        // sous-struct. Octets : 0x1c = champ 1 type struct ; dans le sous struct,
        // 0x15 = champ 1 type i32, valeur -2 (zigzag 0x03), stop 0x00 ; puis
        // 0x15 = champ 2 type i32 DU PARENT (delta 1 depuis l'identifiant rendu
        // a 1), valeur -4 (zigzag 0x07).
        let mut t = ThriftCompact::nouveau(&[0x1c, 0x15, 0x03, 0x00, 0x15, 0x07]);
        let champ = t.lire_champ().expect("champ 1");
        assert_eq!(champ, ChampThrift::Suivant { type_: T_STRUCT, identifiant: 1 });
        t.sauter(T_STRUCT).expect("saut du struct");
        let champ = t.lire_champ().expect("champ du parent");
        assert_eq!(champ, ChampThrift::Suivant { type_: T_I32, identifiant: 2 });
        assert_eq!(t.i32_lu().expect("valeur"), -4);
    }
}
