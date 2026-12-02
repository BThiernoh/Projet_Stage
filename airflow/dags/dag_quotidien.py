import glob
import logging
import os
import shutil
from datetime import datetime, timedelta

import pandas as pd
from airflow.sdk import dag, task   # Airflow 3 : namespace airflow.sdk
try:
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:
    from airflow.exceptions import AirflowFailException

logger = logging.getLogger(__name__)

# --- Dossiers (vus depuis le conteneur Docker) -------------------------------
DONNEE = "/opt/airflow/donnee"          # tes données brutes (dossier « donnees »)
TMP = f"{DONNEE}/tmp_nettoyage"         # fichiers intermédiaires
DWH = "/opt/airflow/sortie/dwh/cdr"     # couche DWH : dwh/cdr/date=AAAA-MM-JJ/
OUTPUT = "/opt/airflow/output"          # couches output/crm/ et output/dtm/
EMAIL = "thiernoh.univ@gmail.com"   # À MODIFIER : qui reçoit l'alerte

@dag(
    schedule="@daily",
    start_date=datetime(2026, 9, 1),   # 1er jour 
    end_date=datetime(2026, 9, 30),    # dernier jour 
    catchup=True,                      # crée un run pour chaque jour passé
    max_active_runs=1,                 # un jour à la fois
    default_args={
        "email": [EMAIL],
        "email_on_failure": True,           # mail ssi les 3 essais échouent
        "email_on_retry": False,            # pas de mail à chaque nouvel essai
        "retries": 2,                       # 2 nouveaux essais après le 1er échec
        "retry_delay": timedelta(minutes=2),# attente entre deux essais
    },
   # mail si une tâche échoue
    tags=["cdr", "nettoyage"],
)
def nettoyage():

    # ------------------------------------------------------------------
    # 1. Récupérer le dossier du jour : donnees/date=AAAA-MM-JJ/*.parquet
    # ------------------------------------------------------------------
    @task #(retry_delay=timedelta(minutes=10))) pour recuperer si ta source est parfois lente.
    def recuperer(ds=None) -> str:
        fichiers = sorted(glob.glob(f"{DONNEE}/date={ds}/*.parquet"))
        if not fichiers:
            raise FileNotFoundError(f"Aucun parquet dans {DONNEE}/date={ds}/")

        df = pd.concat((pd.read_parquet(f) for f in fichiers), ignore_index=True)

        chemin = f"{TMP}/{ds}/cdr.parquet"
        os.makedirs(os.path.dirname(chemin), exist_ok=True)
        df.to_parquet(chemin, index=False)
        logger.info("%d fichier(s), %d lignes pour le %s", len(fichiers), len(df), ds)
        return chemin

    # ------------------------------------------------------------------
    # 2. Doublons
    # ------------------------------------------------------------------
    @task#(retries=0) si je veux que cette tache ait un nbr de retries differents
    def doublons(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Doublons : taille initiale %s", df_cdr.shape)

        # Identifier les lignes entièrement identiques
        logger.info("Doublons : %d ligne(s) en double", df_cdr.duplicated().sum())
        logger.debug("Aperçu :\n%s", df_cdr[df_cdr.duplicated()].head(20))

        # Supprimer les doublons
        df_nettoye = df_cdr.drop_duplicates()
        logger.info("Doublons : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_doublons.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 3. Horodatage du 1er janvier 1970
    # ------------------------------------------------------------------
    @task
    def horodatage(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Horodatage : taille initiale %s", df_cdr.shape)

        # Identifier les horodatages du 1er janvier 1970
        cdr_1970 = df_cdr[df_cdr["horodatage"].astype(str).str.startswith("1970-01-01")]
        logger.info("Horodatage : %d ligne(s) au 1er janvier 1970", len(cdr_1970))
        logger.debug("Aperçu :\n%s", cdr_1970.head(20))

        # Supprimer ces lignes
        df_nettoye = df_cdr[
            ~df_cdr["horodatage"].astype(str).str.startswith("1970-01-01")].copy()
        logger.info("Horodatage : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_horodatage.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 4. Orphelins (id_abonne absent de abonnes.csv)
    # ------------------------------------------------------------------
    @task
    def orphelins(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)

        # Lire le fichier abonnés (doit être dans donnees/)
        df_ab = pd.read_csv(f"{DONNEE}/abonnes.csv")

        logger.info("Orphelins : taille initiale %s", df_cdr.shape)

        # Identifier les id_abonne orphelins
        orphelins_df = df_cdr[
            df_cdr["id_abonne"].notna()
            & ~df_cdr["id_abonne"].isin(df_ab["id_abonne"])
        ]
        logger.info("Orphelins : %d ligne(s) CDR orpheline(s)", len(orphelins_df))
        logger.debug("Aperçu :\n%s", orphelins_df.head(20))

        # Supprimer les lignes orphelines
        df_nettoye = df_cdr.drop(orphelins_df.index)
        logger.info("Orphelins : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_orphelins.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 5. Cellules vides (id_cellule manquant)
    # ------------------------------------------------------------------
    @task
    def cellules_vides(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Cellules vides : taille initiale %s", df_cdr.shape)

        # Identifier les id_cellule manquants
        nb_nan = df_cdr["id_cellule"].isna().sum()
        logger.info("Cellules vides : %d id_cellule manquant(s)", nb_nan)

        # Supprimer les lignes avec id_cellule vide
        df_nettoye = df_cdr.dropna(subset=["id_cellule"])
        logger.info("Cellules vides : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_cellules.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 6. Appels longs (voix > 24 h)
    # ------------------------------------------------------------------
    @task
    def appels_longs(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Appels longs : taille initiale %s", df_cdr.shape)

        # Identifier les appels vocaux de plus de 24 heures
        appels = df_cdr[
            (df_cdr["type_service"].str.lower() == "voix")
            & (df_cdr["duree_sec"] > 86400)
        ]
        logger.info("Appels longs : %d appel(s) vocal(aux) de plus de 24 h", len(appels))

        # Supprimer les appels concernés
        df_nettoye = df_cdr.drop(appels.index)
        logger.info("Appels longs : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_appels.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 7. Volumes négatifs
    # ------------------------------------------------------------------
    @task
    def volumes_negatifs(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Volumes : taille initiale %s", df_cdr.shape)

        # Médiane des coûts pour chaque volume positif
        references = (
            df_cdr[df_cdr["volume_mo"] > 0]
            .groupby("volume_mo")["cout_gnf"]
            .median()
        )

        # Identifier les volumes négatifs
        negatifs = df_cdr[df_cdr["volume_mo"] < 0].copy()

        # Associer chaque volume négatif à la médiane de son volume absolu
        negatifs["mediane"] = negatifs["volume_mo"].abs().map(references)

        # Garder les lignes dont le coût est égal à la médiane
        coherents = negatifs[negatifs["cout_gnf"] == negatifs["mediane"]]

        # Lignes à supprimer
        non_fiables = negatifs[
            (negatifs["cout_gnf"] != negatifs["mediane"])
            | (negatifs["mediane"].isna())
        ]

        # Supprimer les lignes non fiables
        df_nettoye = df_cdr.drop(index=non_fiables.index).copy()

        # Corriger le signe des volumes conservés
        df_nettoye.loc[coherents.index, "volume_mo"] = (
            df_nettoye.loc[coherents.index, "volume_mo"].abs()
        )

        logger.info("Volumes : %d négatif(s) détecté(s)", len(negatifs))
        logger.info("Volumes : %d corrigé(s)", len(coherents))
        logger.warning("Volumes : %d ligne(s) non fiable(s) supprimée(s)", len(non_fiables))
        logger.info("Volumes : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_volumes.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie


     # ------------------------------------------------------------------
    # Contrôle qualité : on bloque tout si le fichier nettoyé est mauvais
    # ------------------------------------------------------------------
    @task
    def controle_qualite(chemin: str) -> str:
        df = pd.read_parquet(chemin)
        avant = pd.read_parquet(f"{os.path.dirname(chemin)}/cdr.parquet")  # avant nettoyage
        abonnes = pd.read_csv(f"{DONNEE}/abonnes.csv")

        colonnes_attendues = ["id_cdr", "id_abonne", "horodatage", "type_service",
                              "direction", "duree_sec", "volume_mo", "id_cellule",
                              "id_correspondant", "statut", "cout_gnf", "heure"]
        manquantes = [c for c in colonnes_attendues if c not in df.columns]
        if manquantes:   # sans les colonnes, inutile de continuer
            raise AirflowFailException(f"Contrôle qualité : colonnes manquantes {manquantes}")

        anomalies = {
            # le fichier lui-même
            "fichier vide": int(len(df) == 0),
            "plus de lignes qu'avant le nettoyage": int(len(df) > len(avant)),
            # les 6 règles de nettoyage ne doivent plus rien trouver
            "doublons": df.duplicated().sum(),
            "horodatages 1970": df["horodatage"].astype(str).str.startswith("1970-01-01").sum(),
            "orphelins": (df["id_abonne"].notna() & ~df["id_abonne"].isin(abonnes["id_abonne"])).sum(),
            "id_cellule vides": df["id_cellule"].isna().sum(),
            "appels voix > 24 h": ((df["type_service"].str.lower() == "voix") & (df["duree_sec"] > 86400)).sum(),
            "volumes négatifs": (df["volume_mo"] < 0).sum(),
            # valeurs plausibles
            "coûts négatifs": (df["cout_gnf"] < 0).sum(),
            "durées négatives": (df["duree_sec"] < 0).sum(),
            "statut inconnu": (~df["statut"].isin(["ok", "echec"])).sum(),
            "type_service inconnu": (~df["type_service"].isin(["voix", "sms", "data"])).sum(),
        }
        erreurs = {nom: int(n) for nom, n in anomalies.items() if n > 0}
        if erreurs:
            raise AirflowFailException(f"Contrôle qualité échoué : {erreurs}")

        logger.info("Contrôle qualité OK : %d lignes (avant nettoyage : %d)", len(df), len(avant))
        return chemin   # la suite (écriture DWH) reçoit le même chemin

    # ------------------------------------------------------------------
    # 8. Écriture dans le DWH : sortie/dwh/cdr/date=AAAA-MM-JJ/
    # ------------------------------------------------------------------
    @task
    def ecrire_dwh(chemin: str, ds=None) -> str:
        dossier = f"{DWH}/date={ds}"
        shutil.rmtree(dossier, ignore_errors=True)   # relancer un jour = remplacer
        os.makedirs(dossier)

        df = pd.read_parquet(chemin)
        df.to_parquet(f"{dossier}/cdr_nettoye.parquet", index=False)
        logger.info("DWH : %d lignes écrites dans %s", len(df), dossier)

        shutil.rmtree(f"{TMP}/{ds}", ignore_errors=True)   # ménage
        return ds

    # ------------------------------------------------------------------
    # 9. Mise à jour du CRM (une ligne par abonné) 
    # ------------------------------------------------------------------
    @task
    def maj_crm(jour: str) -> None:
        # 1. Lire le Parquet du dwh
        cdr = pd.read_parquet(DWH)

        # 2. Colonnes de travail
        cdr["echec"] = (cdr["statut"] != "ok").astype(int)
        cdr["is_appel"] = (cdr["type_service"] == "voix").astype(int)
        cdr["min_voix"] = cdr["duree_sec"].where(cdr["type_service"] == "voix", 0) / 60
        cdr["mo_data"] = cdr["volume_mo"].where(cdr["type_service"] == "data", 0)

        # 3. Une ligne par abonné
        crm = cdr.groupby("id_abonne").agg(
            nb_appels=("is_appel", "sum"),
            minutes_voix=("min_voix", "sum"),
            volume_data_mo=("mo_data", "sum"),
            cout_total=("cout_gnf", "sum"),
            jours_actifs=("date", "nunique"),
            taux_echec=("echec", "mean"),
        ).round(2).reset_index()

        # 4. Sauvegarder
        os.makedirs(f"{OUTPUT}/crm", exist_ok=True)
        crm.to_parquet(f"{OUTPUT}/crm/crm_abonnes.parquet")

        # 5. Vérifier
        logger.info("CRM : %s, id_abonne unique : %s", crm.shape, crm["id_abonne"].is_unique)

    # ------------------------------------------------------------------
    # 10. Mise à jour du DTM (zone / date / heure) 
    # ------------------------------------------------------------------
    @task
    def maj_dtm(jour: str) -> None:
        # 1. Lire le CDR et les cellules (dwh)
        cdr = pd.read_parquet(DWH)
        cellules = pd.read_csv(f"{DONNEE}/cellules.csv")   # id_cellule, zone

        # 2. Ajouter la zone et la colonne d'échec
        cdr = cdr.merge(cellules[["id_cellule", "zone"]], on="id_cellule", how="left")
        cdr["echec"] = (cdr["statut"] != "ok").astype(int)

        # 3. Trafic par service : une colonne par service
        trafic = cdr.pivot_table(
            index=["zone", "date", "heure"],
            columns="type_service",
            values="id_cdr",
            aggfunc="count",
            fill_value=0,
        ).add_prefix("nb_").reset_index()

        # 4. Taux d'échec par zone, jour, heure
        echec = (cdr.groupby(["zone", "date", "heure"])["echec"]
                    .mean().round(4).rename("taux_echec").reset_index())

        # 5. Assembler
        dtm = trafic.merge(echec, on=["zone", "date", "heure"])

        # 6. Sauvegarder dans la couche dtm
        os.makedirs(f"{OUTPUT}/dtm", exist_ok=True)
        dtm.to_parquet(f"{OUTPUT}/dtm/dtm_zone_heure.parquet")

        # 7. Vérifier
        logger.info("DTM : %s, sans doublon : %s", dtm.shape,
                    dtm.duplicated(["zone", "date", "heure"]).sum() == 0)
        logger.info("Zones manquantes : %d", cdr["zone"].isna().sum())

    
    # ------------------------------------------------------------------
    # Contrôle des sorties : CRM et DTM
    # ------------------------------------------------------------------
    @task
    def controle_sorties(crm_jour: str, dtm_jour: str) -> None:
        crm = pd.read_parquet(f"{OUTPUT}/crm/crm_abonnes.parquet")
        dtm = pd.read_parquet(f"{OUTPUT}/dtm/dtm_zone_heure.parquet")
        dwh = pd.read_parquet(DWH, columns=["id_cdr", "type_service"])

        colonnes_nb = [c for c in dtm.columns if c.startswith("nb_")]
        anomalies = {
            # CRM
            "CRM : id_abonne en double": crm["id_abonne"].duplicated().sum(),
            "CRM : id_abonne vide": crm["id_abonne"].isna().sum(),
            "CRM : taux_echec hors [0, 1]": (~crm["taux_echec"].between(0, 1)).sum(),
            "CRM : nb_appels ≠ appels voix du DWH": int(crm["nb_appels"].sum() != (dwh["type_service"] == "voix").sum()),
            # DTM
            "DTM : zones manquantes": dtm["zone"].isna().sum(),
            "DTM : lignes (zone, date, heure) en double": dtm.duplicated(["zone", "date", "heure"]).sum(),
            "DTM : taux_echec hors [0, 1]": (~dtm["taux_echec"].between(0, 1)).sum(),
            "DTM : total des nb_* ≠ lignes du DWH": int(dtm[colonnes_nb].sum().sum() != len(dwh)),
        }
        erreurs = {nom: int(n) for nom, n in anomalies.items() if n > 0}
        if erreurs:
            raise AirflowFailException(f"Contrôle des sorties échoué : {erreurs}")

        logger.info("Contrôle des sorties OK : CRM %s, DTM %s", crm.shape, dtm.shape)    

    # --- Ordre des tâches ---------------------------------------------------
    nettoye = volumes_negatifs(
            appels_longs(
                cellules_vides(
                    orphelins(
                        horodatage(
                            doublons(
                                recuperer()
                            )
                        )
                    )
                )
            )
        )

    verifie = controle_qualite(nettoye)   # bloque tout si le fichier est mauvais
    jour = ecrire_dwh(verifie)
    crm_ok = maj_crm(jour)                # le CRM et le DTM démarrent tous les deux
    dtm_ok = maj_dtm(jour)                # une fois le DWH écrit
    controle_sorties(crm_ok, dtm_ok)      # puis on vérifie leurs résultats


nettoyage()
