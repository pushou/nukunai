#!/usr/bin/env python3
"""Lecteur de metadonnees Parquet sans dependance tierce.

Le manifeste `tests/preuve_manifest.tsv` enregistre pour chaque preuve Parquet
sa hauteur (nombre de lignes) et la signature de son schema.  Pour que ce fait
ne depende ni de PyArrow ni de Polars, ce module relit le pied de page Parquet
lui-meme : c'est une implementation minimale du protocole Thrift `compact`,
ecrite a partir du format public, et croisee avec PyArrow dans les tests.

Format d'un fichier Parquet :

    PAR1  <donnees>  <FileMetaData (Thrift compact)>  <int32>  PAR1

ou l'int32 little-endian donne la taille du bloc FileMetaData.

Encodage Thrift compact retenu :

    en-tete de champ = (difference_d_identifiant << 4) | type_compact
        difference 0  : l'identifiant suit, en zigzag varint
        sinon         : identifiant = identifiant_precendent + difference
    octet 0x00        : fin de structure
    types compacts    : 1 vrai, 2 faux, 3 i8, 4 i16, 5 i32, 6 i64, 7 double,
                        8 binaire, 9 liste, 10 ensemble, 11 carte, 12 structure
    liste             : (taille << 4) | type_element, taille 0x0F suivie d'un
                        varint quand la liste est longue
    carte             : taille en zigzag varint, puis un octet
                        (type_cle << 4) | type_valeur
"""

from __future__ import annotations

import struct

TYPES_COMPACT = {
    1: "vrai",
    2: "faux",
    3: "i8",
    4: "i16",
    5: "i32",
    6: "i64",
    7: "double",
    8: "binaire",
    9: "liste",
    10: "ensemble",
    11: "carte",
    12: "structure",
}

# Parquet, enum Type : representation physique stockee.
TYPE_PHYSIQUE = {
    0: "BOOLEAN",
    1: "INT32",
    2: "INT64",
    3: "INT96",
    4: "FLOAT",
    5: "DOUBLE",
    6: "BYTE_ARRAY",
    7: "FIXED_LEN_BYTE_ARRAY",
}

# Parquet, enum ConvertedType : balisage herite, sans LogicalType.
CONVERTI = {
    0: "UTF8",
    1: "MAP",
    2: "MAP_KEY_VALUE",
    3: "LIST",
    4: "ENUM",
    5: "DECIMAL",
    6: "DATE",
    7: "TIME_MILLIS",
    8: "TIME_MICROS",
    9: "TIMESTAMP_MILLIS",
    10: "TIMESTAMP_MICROS",
    11: "UINT_8",
    12: "UINT_16",
    13: "UINT_32",
    14: "UINT_64",
    15: "INT_8",
    16: "INT_16",
    17: "INT_32",
    18: "INT_64",
    19: "JSON",
    20: "BSON",
    21: "INTERVAL",
}

# Parquet, union LogicalType : ce n'est PAS un enum. Seul le champ PRESENT est
# ecrit, et son numero designe le membre de l'union (parquet.thrift). Les
# membres 5, 7, 8 et 10 portent des parametres. Recopier ici la table des
# ConvertedType serait un contresens : un `Int(bitWidth=8)` (champ 10) est un
# entier 8 bits signe, pas un TIMESTAMP_MICROS herite.
SPEC_LOGIQUE = {
    1: ("STRING", {}),
    2: ("MAP", {}),
    3: ("LIST", {}),
    4: ("ENUM", {}),
    5: ("DECIMAL", {1: ("echelle", "zigzag"), 2: ("precision", "zigzag")}),
    6: ("DATE", {}),
    7: ("TIME", {1: ("ajuste_utc", "bool"), 2: ("unites", "union")}),
    8: ("TIMESTAMP", {1: ("ajuste_utc", "bool"), 2: ("unites", "union")}),
    # 9 est reserve pour INTERVAL.
    10: ("INTEGER", {1: ("bits", "i8_brut"), 2: ("signe", "bool")}),
    11: ("NULL", {}),
    12: ("JSON", {}),
    13: ("BSON", {}),
    14: ("UUID", {}),
    15: ("FLOAT16", {}),
    16: ("VARIANT", {}),
    17: ("GEOMETRY", {}),
    18: ("GEOGRAPHY", {}),
    19: ("FILE", {}),
    20: ("FINITE_VECTOR", {}),
}

# Parquet, union TimeUnit : autre union, membre sans parametre.
UNITES_TEMPS = {1: "MILLIS", 2: "MICROS", 3: "NANOS"}

REPETITION = {0: "REQUIRED", 1: "OPTIONAL", 2: "REPEATED"}

# Balisage herite : le type logique et ses parametres se devinent du
# ConvertedType, les parametres DECIMAL venant alors de SchemaElement.
CONVERTI_VERS_LOGIQUE = {
    "UTF8": "STRING",
    "MAP": "MAP",
    "MAP_KEY_VALUE": "MAP_KEY_VALUE",
    "LIST": "LIST",
    "ENUM": "ENUM",
    "DECIMAL": "DECIMAL",
    "DATE": "DATE",
    "TIME_MILLIS": "TIME(LOCAL,unites=MILLIS)",
    "TIME_MICROS": "TIME(LOCAL,unites=MICROS)",
    "TIMESTAMP_MILLIS": "TIMESTAMP(LOCAL,unites=MILLIS)",
    "TIMESTAMP_MICROS": "TIMESTAMP(LOCAL,unites=MICROS)",
    "UINT_8": "INTEGER(bits=8,non_signe)",
    "UINT_16": "INTEGER(bits=16,non_signe)",
    "UINT_32": "INTEGER(bits=32,non_signe)",
    "UINT_64": "INTEGER(bits=64,non_signe)",
    "INT_8": "INTEGER(bits=8,signe)",
    "INT_16": "INTEGER(bits=16,signe)",
    "INT_32": "INTEGER(bits=32,signe)",
    "INT_64": "INTEGER(bits=64,signe)",
    "JSON": "JSON",
    "BSON": "BSON",
    "INTERVAL": "INTERVAL",
}


class ErreurParquet(Exception):
    """Fichier Parquet illisible ou incoherent ; message en francais."""


class LecteurThrift:
    """Lecteur Thrift compact : de quoi parcourir un pied de page Parquet."""

    def __init__(self, donnees: bytes):
        self.donnees = donnees
        self.position = 0
        self.dernier_champ = 0

    def octet(self) -> int:
        if self.position >= len(self.donnees):
            raise ErreurParquet("fin de donnees inattendue")
        valeur = self.donnees[self.position]
        self.position += 1
        return valeur

    def varint(self) -> int:
        resultat = 0
        decalage = 0
        while True:
            octetu = self.octet()
            resultat |= (octetu & 0x7F) << decalage
            if not octetu & 0x80:
                return resultat
            decalage += 7
            if decalage > 70:
                raise ErreurParquet("varint trop long")

    def zigzag(self) -> int:
        brut = self.varint()
        return (brut >> 1) ^ -(brut & 1)

    def binaire(self) -> bytes:
        taille = self.varint()
        if self.position + taille > len(self.donnees):
            raise ErreurParquet("champ binaire tronque")
        valeur = self.donnees[self.position:self.position + taille]
        self.position += taille
        return valeur

    def tete_liste(self) -> tuple[int, int]:
        entete = self.octet()
        taille = (entete >> 4) & 0x0F
        element = entete & 0x0F
        if taille == 0x0F:
            taille = self.varint()
        return taille, element

    def sauter(self, type_: str) -> None:
        if type_ in ("vrai", "faux"):
            # Le booleen Thrift compact est porte par l'en-tete de champ :
            # il n'y a aucun octet de valeur a consommer.
            return
        if type_ == "i8":
            # i8 : un octet brut. i16/i32/i64 : varint zigzag. Confondre les
            # deux decale tout le pied de page des qu'un i8 apparait.
            self.position += 1
        elif type_ in ("i16", "i32", "i64"):
            self.zigzag()
        elif type_ == "double":
            self.position += 8
        elif type_ == "binaire":
            self.binaire()
        elif type_ in ("liste", "ensemble"):
            taille, element = self.tete_liste()
            for _ in range(taille):
                self.sauter(TYPES_COMPACT[element])
        elif type_ == "carte":
            taille = self.zigzag()
            if taille:
                entete = self.octet()
                type_cle = TYPES_COMPACT[(entete >> 4) & 0x0F]
                type_valeur = TYPES_COMPACT[entete & 0x0F]
                for _ in range(taille):
                    self.sauter(type_cle)
                    self.sauter(type_valeur)
        elif type_ == "structure":
            self.sauter_structure()
        else:
            raise ErreurParquet(f"type compact inconnu : {type_}")

    def structure(self, visiteur) -> None:
        """Parcourt une structure ; visiteur(identifiant, type_compact).

        Attention : le visiteur DOIT consommer la valeur associee au champ, la
        position dans le flux n'avance pas toute seule.
        """
        sauvegarde = self.dernier_champ
        self.dernier_champ = 0
        try:
            while True:
                entete = self.octet()
                if entete == 0:
                    return
                type_ = TYPES_COMPACT.get(entete & 0x0F)
                if type_ is None:
                    raise ErreurParquet(
                        f"en-tete de champ Thrift invalide : 0x{entete:02x}"
                    )
                difference = (entete >> 4) & 0x0F
                if difference == 0:
                    identifiant = self.zigzag()
                else:
                    identifiant = self.dernier_champ + difference
                self.dernier_champ = identifiant
                visiteur(identifiant, type_)
        finally:
            self.dernier_champ = sauvegarde

    def sauter_structure(self) -> None:
        """Traverse une structure en lisant et en ignorant chaque valeur."""
        self.structure(lambda _identifiant, type_: self.sauter(type_))


def chaine_logique(nom: str, parametres: dict) -> str:
    """Forme canonique d'un type logique, parametres inclus.

    C'est LA forme ecrite dans le manifeste : deux lecteurs qui ne la
    produisent pas a l'identique se contredisent, ce qui est le but recherche.
    """
    if nom == "DECIMAL":
        return (f"DECIMAL(precision={parametres.get('precision')},"
                f"echelle={parametres.get('echelle')})")
    if nom in ("TIME", "TIMESTAMP"):
        fuseau = "UTC" if parametres.get("ajuste_utc") else "LOCAL"
        return f"{nom}({fuseau},unites={parametres.get('unites')})"
    if nom == "INTEGER":
        signe = "signe" if parametres.get("signe") else "non_signe"
        return f"INTEGER(bits={parametres.get('bits')},{signe})"
    return nom


def lire_union(lecteur: LecteurThrift, spec: dict) -> tuple[str, dict]:
    """Decodage d'une union Thrift : (nom du membre, parametres).

    Une union n'ecrit que le champ PRESENT : son numero nomme le membre, et la
    structure qui suit porte ses parametres. Une structure vide est vide.
    """
    nom_membre = "ABSENT"
    parametres: dict = {}

    def visiteur(identifiant, type_):
        nonlocal nom_membre
        nom, table = spec.get(identifiant, (f"inconnu({identifiant})", {}))
        nom_membre = nom
        if type_ != "structure":
            # Une union ne contient que des structures : un autre type est une
            # corruption du pied de page, pas une variante licite.
            raise ErreurParquet(
                f"membre d'union {nom} de type inattendu : {type_}"
            )
        if not table:
            lecteur.sauter_structure()
            return

        def sous(identifiant2, type_2):
            entree = table.get(identifiant2)
            if entree is None:
                lecteur.sauter(type_2)
                return
            nom_parametre, genre = entree
            if genre == "zigzag":
                parametres[nom_parametre] = lecteur.zigzag()
            elif genre == "i8_brut":
                # `IntType.bitWidth` est un i8 Thrift : le protocole compact ecrit
                # ce type en un octet brut, sans varint zigzag. Le dezigzaguera
                # diviserait la largeur par deux (int8 -> « 4 bits »).
                parametres[nom_parametre] = lecteur.octet()
            elif genre == "bool":
                # En Thrift compact, la valeur booleenne est portee par le
                # nibble de type de l'en-tete de champ : aucun octet de valeur
                # ne suit, et seul le membre `vrai` (0x01) est ecrit ; le
                # `faux` herite du defaut. Lire un varint ici desynchroniserait
                # tout le pied de page.
                parametres[nom_parametre] = type_2 == "vrai"
                lecteur.sauter(type_2)
            elif genre == "union":
                def unitaire(identifiant3, type_3):
                    parametres[nom_parametre] = UNITES_TEMPS.get(
                        identifiant3, f"unite({identifiant3})"
                    )
                    lecteur.sauter(type_3)
                lecteur.structure(unitaire)
            else:
                lecteur.sauter(type_2)

        lecteur.structure(sous)

    lecteur.structure(visiteur)
    return nom_membre, parametres


def lire_meta_parquet(chemin: str) -> dict:
    """Retourne signature, version, createur, hauteur, groupes et colonnes."""
    with open(chemin, "rb") as fichier:
        donnees = fichier.read()
    if len(donnees) < 12:
        raise ErreurParquet(f"{chemin} : fichier Parquet trop court")
    if donnees[:4] != b"PAR1" or donnees[-4:] != b"PAR1":
        raise ErreurParquet(f"{chemin} : signature PAR1 absente")
    taille_pied = struct.unpack("<i", donnees[-8:-4])[0]
    if taille_pied <= 0 or taille_pied > len(donnees) - 8:
        raise ErreurParquet(f"{chemin} : taille de pied de page incoherente")
    debut = len(donnees) - 8 - taille_pied
    lecteur = LecteurThrift(donnees[debut:len(donnees) - 8])

    etat = {
        "signature": "PAR1",
        "version_ecrite": None,
        "createur": None,
        "hauteur": None,
        "groupes": [],
        "colonnes": [],
    }
    schema_brut: list[dict] = []

    def lire_element_schema() -> dict:
        element = {"type": None, "repetition": None, "nom": None,
                   "nb_enfants": None, "converti": None, "logique": None,
                   "echelle": None, "precision": None, "taille_type": None}

        def visiteur(identifiant, type_):
            if type_ == "binaire" and identifiant == 4:
                element["nom"] = lecteur.binaire().decode("utf-8")
            elif type_ in ("i8", "i16", "i32", "i64"):
                valeur = lecteur.zigzag()
                if identifiant == 1:
                    element["type"] = valeur
                elif identifiant == 2:
                    element["taille_type"] = valeur
                elif identifiant == 3:
                    element["repetition"] = valeur
                elif identifiant == 5:
                    element["nb_enfants"] = valeur
                elif identifiant == 6:
                    element["converti"] = valeur
                elif identifiant == 7:
                    element["echelle"] = valeur
                elif identifiant == 8:
                    element["precision"] = valeur
            elif type_ == "structure" and identifiant == 10:
                element["logique"] = lire_union(lecteur, SPEC_LOGIQUE)
            else:
                lecteur.sauter(type_)

        lecteur.structure(visiteur)
        return element

    def lire_chunk() -> None:
        # ColumnChunk : offsets puis column_metadata.  Le detail n'est pas
        # utilise ici : la structure est traversee et ses valeurs lues.
        lecteur.sauter_structure()

    def lire_groupe() -> dict:
        # RowGroup : 1=columns, 2=total_byte_size, 3=num_rows,
        # 4=total_compressed_size, 6=file_offset.
        groupe = {"hauteur": None, "nb_colonnes": None,
                  "octets_non_compresses": None, "octets_compresses": None}

        def visiteur(identifiant, type_):
            if identifiant == 1 and type_ == "liste":
                taille, _ = lecteur.tete_liste()
                groupe["nb_colonnes"] = taille
                for _ in range(taille):
                    lire_chunk()
            elif identifiant == 2 and type_ == "i64":
                groupe["octets_non_compresses"] = lecteur.zigzag()
            elif identifiant == 3 and type_ == "i64":
                groupe["hauteur"] = lecteur.zigzag()
            elif identifiant == 4 and type_ == "i64":
                groupe["octets_compresses"] = lecteur.zigzag()
            else:
                lecteur.sauter(type_)

        lecteur.structure(visiteur)
        return groupe

    def visiteur_meta(identifiant, type_):
        # FileMetaData : 1=version, 2=schema, 3=num_rows, 4=row_groups,
        # 5=key_value_metadata, 6=created_by.
        if identifiant == 1 and type_ == "i32":
            etat["version_ecrite"] = lecteur.zigzag()
        elif identifiant == 2 and type_ == "liste":
            taille, _ = lecteur.tete_liste()
            schema_brut.extend(lire_element_schema() for _ in range(taille))
        elif identifiant == 3 and type_ == "i64":
            etat["hauteur"] = lecteur.zigzag()
        elif identifiant == 4 and type_ == "liste":
            taille, _ = lecteur.tete_liste()
            for _ in range(taille):
                etat["groupes"].append(lire_groupe())
        elif identifiant == 6 and type_ == "binaire":
            etat["createur"] = lecteur.binaire().decode("utf-8", "replace")
        else:
            lecteur.sauter(type_)

    lecteur.structure(visiteur_meta)

    if etat["hauteur"] is None:
        raise ErreurParquet(f"{chemin} : hauteur absente du pied de page")
    if not schema_brut:
        raise ErreurParquet(f"{chemin} : schema absent du pied de page")
    etat["colonnes"] = aplatissement(schema_brut, chemin)
    totaux = [g["hauteur"] for g in etat["groupes"]]
    if any(h is None for h in totaux):
        raise ErreurParquet(f"{chemin} : hauteur de groupe absent")
    if sum(totaux) != etat["hauteur"]:
        raise ErreurParquet(
            f"{chemin} : la somme des groupes ({sum(totaux)}) ne correspond "
            f"pas a la hauteur annoncee ({etat['hauteur']})"
        )
    return etat


def aplatissement(schema_brut: list[dict], chemin: str) -> list[dict]:
    """Transforme la liste pre-ordre des SchemaElement en colonnes feuilles.

    Parquet stocke le schema en pre-ordre : la racine, puis les `nb_enfants`
    sous-arbres de chaque noeud interne.  Une feuille est un noeud sans
    enfant ; son nom qualifie est le chemin des noeuds internes.

    Les niveaux de definition et de repetition sont accumules le long du
    chemin, comme la spec les definit : +1 de definition quand le noeud est
    OPTIONAL ou REPEATED, +1 de repetition quand il est REPEATED.  Une feuille
    OPTIONNELLE sous une liste porte donc rep=1 sans etre REPEATED elle-meme :
    ignorer cette accumulation rendrait faux le schema de toute colonne
    imbriquee, et la signature du manifeste avec elle.
    """
    feuilles: list[dict] = []
    # Le premier element est la racine (groupe sans nom de colonne) ; les
    # suivants sont places en pre-ordre, chacun consomme par son parent.
    position = 1

    def parcourir(element: dict, ancetres: list[str],
                  definition: int, repetition: int) -> None:
        nonlocal position
        nom = element["nom"] or ""
        chemin_nom = ancetres + [nom]
        nb_enfants = element["nb_enfants"] or 0
        if nb_enfants:
            for _ in range(nb_enfants):
                if position >= len(schema_brut):
                    raise ErreurParquet(f"{chemin} : schema Parquet tronque")
                fils = schema_brut[position]
                position += 1
                repet = REPETITION.get(fils["repetition"])
                if repet not in REPETITION.values():
                    raise ErreurParquet(
                        f"{chemin} : repetition inconnue "
                        f"{fils['repetition']!r} pour {fils['nom']!r}"
                    )
                parcourir(fils, chemin_nom,
                          definition + (0 if repet == "REQUIRED" else 1),
                          repetition + (1 if repet == "REPEATED" else 0))
        else:
            feuilles.append({
                "nom": ".".join(chemin_nom[1:]) or nom,
                "physique": TYPE_PHYSIQUE.get(
                    element["type"], f"type({element['type']})"
                ),
                "logique": type_logique(element, chemin),
                "repetition": REPETITION.get(
                    element["repetition"], str(element["repetition"])
                ),
                "definition": definition,
                "repetition_niveau": repetition,
            })

    parcourir(schema_brut[0], [], 0, 0)
    if position != len(schema_brut):
        raise ErreurParquet(
            f"{chemin} : schema Parquet surabondant "
            f"({len(schema_brut) - position} elements non rattaches)"
        )
    return feuilles


def type_logique(element: dict, chemin: str) -> str:
    """Type logique canonique d'une feuille, LogicalType ou ConvertedType.

    LogicalType primerait ; mais un fichier ancien ne porte que le
    ConvertedType herite, avec les parametres DECIMAL dans SchemaElement.  Les
    deux chemins aboutissent a la meme chaine, sinon la signature dependrait de
    l'age du fichier et non de son contenu.
    """
    if element["logique"] is not None:
        nom, parametres = element["logique"]
        if nom == "DECIMAL" and "precision" not in parametres:
            parametres = dict(parametres)
            parametres["precision"] = element["precision"]
            parametres["echelle"] = element["echelle"]
        return chaine_logique(nom, parametres)
    if element["converti"] is not None:
        cle = CONVERTI.get(element["converti"])
        if cle is None:
            raise ErreurParquet(
                f"{chemin} : ConvertedType inconnu {element['converti']}"
            )
        if cle == "DECIMAL":
            return (f"DECIMAL(precision={element['precision']},"
                    f"echelle={element['echelle']})")
        return CONVERTI_VERS_LOGIQUE[cle]
    return "AUCUN"


def signature_schema(chemin: str) -> str:
    """Signature deterministe du schema : `nom:physique:logique`, separes par `;`.

    Cette chaine sert de fait verifiable dans le manifeste : elle change des
    qu'une colonne est ajoutee, retiree, renommee ou retypee.
    """
    meta = lire_meta_parquet(chemin)
    parties = []
    for colonne in meta["colonnes"]:
        parties.append(
            f"{colonne['nom']}:{colonne['physique']}:{colonne['logique']}"
        )
    return ";".join(parties)


def niveaux_schema(chemin: str) -> list[tuple[str, int, int]]:
    """`(chemin feuille, niveau de definition, niveau de repetition)`."""
    return [(c["nom"], c["definition"], c["repetition_niveau"])
            for c in lire_meta_parquet(chemin)["colonnes"]]


def hauteur_parquet(chemin: str) -> int:
    return lire_meta_parquet(chemin)["hauteur"]


def principale() -> int:
    import sys

    for chemin in sys.argv[1:]:
        meta = lire_meta_parquet(chemin)
        print(
            f"{chemin}\n  hauteur={meta['hauteur']} "
            f"groupes={[g['hauteur'] for g in meta['groupes']]} "
            f"version={meta['version_ecrite']} createur={meta['createur']}"
        )
        for colonne in meta["colonnes"]:
            print(
                f"  {colonne['nom']:22s} {colonne['repetition']:9s} "
                f"def={colonne['definition']} rep={colonne['repetition_niveau']} "
                f"{colonne['physique']:22s} {colonne['logique']}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(principale())
