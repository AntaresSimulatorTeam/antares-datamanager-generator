# Traitement des données thermiques (parcours classique)

Cette page décrit le parcours thermal classique implémenté par le générateur. Le parcours **ME** (modulations économiques spécifiques et séries `.arrow`) est distinct et n'est pas couvert ici.

Les détails ci-dessous reflètent le code actuel, notamment les cas où le générateur applique une valeur par défaut plutôt que de rejeter l'entrée. Les champs de `properties` sont construits par `antares.craft.ThermalClusterProperties` : leurs contraintes complètes dépendent de cette bibliothèque.

## Où se trouvent les données dans le JSON ?

Le générateur lit le fichier `<study_id>.json` dans le répertoire configuré par `PEGASE_STUDY_JSON_OUTPUT_DIRECTORY`. Dans les données d'étude, les thermals sont portés par aire sous `areas.<nom_de_l'aire>.thermals`. Chaque entrée de `thermals` représente une grappe ; le générateur lit ses sections `properties`, `data` et `modulation` avec des valeurs par défaut si elles sont absentes :

```json
{
  "mon_etude": {
    "areas": {
      "FR": {
        "thermals": {
          "Centrale charbon": {
            "properties": {
              "nominal_capacity": 500,
              "unit_count": 2,
              "min_stable_power": 100
            },
            "data": {
              "fo_duration": 1,
              "po_duration": 2,
              "fo_monthly_rate": [0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1],
              "po_monthly_rate": [0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2],
              "npo_max_winter": 5,
              "npo_max_summer": 10,
              "nb_unit": 2
            },
            "modulation": ["CM_FR.feather", "MR_FR.feather"]
          }
        }
      }
    }
  }
}
```

L'exemple montre la forme attendue par le générateur thermal ; il ne constitue pas un schéma JSON validé formellement. Le nom de la grappe devient son nom dans l'aire. `properties` est transmis à `ThermalClusterProperties`, `data` pilote la matrice technique quotidienne et `modulation` fournit les noms des fichiers facultatifs de capacité et de must-run.

## Ordre de traitement

Pour chaque aire, l'orchestrateur récupère son dictionnaire `thermals`. S'il n'est pas vide, il appelle `generate_thermal_clusters`. Pour chaque grappe, le générateur :

1. construit la matrice de modulation CM/MR à partir de `modulation` ;
2. construit les propriétés avec `ThermalClusterProperties(**properties)` et calcule la puissance minimale stable finale ;
3. transforme `data` en matrice prépro journalière ;
4. crée la grappe dans l'aire, met à jour `min_stable_power`, puis affecte les matrices prépro et modulation.

Le premier mois de l'année simulée est fourni par les paramètres généraux de l'étude. Il sert à aligner l'expansion des données mensuelles et le calendrier saisonnier.

## Propriétés et puissance minimale stable

Le dictionnaire `properties` est passé au constructeur `ThermalClusterProperties`; le générateur ne fait pas de validation métier supplémentaire de chaque propriété avant cet appel. La valeur `unit_count` est ensuite utilisée pour construire la matrice prépro.

Si `modulation` contient un nom incluant `CM_`, le générateur lit ce fichier Feather dans `PEGASE_PARAM_MODULATION_OUTPUT_DIRECTORY`, prend sa première colonne et calcule :

```text
min_stable_power_final = round(min_stable_power * min(CM), 2)
```

Sans fichier CM détecté, la puissance minimale stable reste la valeur fournie, arrondie à deux décimales. Le fichier est donc à la fois une modulation de capacité et un facteur de correction de la puissance minimale stable.

## Matrice prépro technique (365 × 6)

Les clés considérées comme obligatoires pour calculer la matrice sont `fo_duration`, `po_duration`, `npo_max_winter` et `npo_max_summer`. Si `data` est vide ou s'il en manque au moins une, le générateur n'échoue pas : il renvoie 365 lignes identiques `[1, 1, 0, 0, 0, 0]`.

Avec ces quatre clés présentes :

| Colonne | Contenu construit |
| --- | --- |
| 1 | `fo_duration`, répété chaque jour |
| 2 | `po_duration`, répété chaque jour |
| 3 | `fo_monthly_rate`, valeur du mois répétée pour chacun de ses jours |
| 4 | `po_monthly_rate`, même expansion mensuelle |
| 5 | `npo_min`, toujours égal à zéro |
| 6 | `npo_max`, valeur saisonnière calculée ci-dessous |

Les vecteurs de taux sont exprimés de janvier à décembre dans le JSON, puis réordonnés selon le premier mois de l'étude et répétés en fonction du nombre de jours de chaque mois. Chacun doit avoir 12 valeurs lorsque les deux vecteurs sont fournis.

Pour `npo_max`, le facteur de dimensionnement est `unit_count / nb_unit` lorsque `nb_unit > 0`, sinon zéro (`nb_unit` vaut 1 par défaut). Si `npo_max_summer` ou `npo_max_winter` est non nul, la valeur correspondante est multipliée par ce facteur. Si elle vaut zéro, le générateur utilise à la place `int(unit_count / 3)` en été et `int(unit_count / 4)` en hiver. Les saisons suivent `SeasonManager` et le premier mois de l'étude.

**Cas particulier important :** si les quatre clés obligatoires sont présentes, mais que l'un des deux tableaux mensuels est absent ou vide, le générateur journalise un message d'information et retourne une matrice vide (`DataFrame()`), pas une matrice de repli ni une erreur. Les valeurs omises `nb_unit` et les taux mensuels sont donc traitées différemment des quatre clés obligatoires.

## Matrice de modulation CM/MR (N × 4)

`modulation` est une liste de noms de fichiers. Le générateur cherche le premier nom contenant `CM_` et le premier contenant `MR_`; il lit la première colonne de chaque fichier avec `pandas.read_feather` depuis `PEGASE_PARAM_MODULATION_OUTPUT_DIRECTORY`.

La matrice sans en-tête suit l'ordre `[1, 1, CM, MR]` :

- sans modulation, ou sans nom reconnu CM/MR : 8 760 lignes `[1, 1, 1, 0]` ;
- CM et MR présents : leurs séries doivent avoir le même nombre de lignes ;
- CM présent sans MR : la colonne MR est complétée par `0` ;
- MR présent sans CM : la colonne CM est complétée par `1`.

Lorsqu'un ou deux fichiers sont présents, le nombre de lignes de sortie est celui de la série lue ; le code ne le force pas à 8 760. Il ne valide pas non plus ici les valeurs numériques ou une longueur annuelle précise.

Le chemin est obtenu depuis `PEGASE_PARAM_MODULATION_OUTPUT_DIRECTORY`; comme les autres chemins résolus par les paramètres, une valeur relative est relative à `NAS_PATH`, tandis qu'un chemin absolu est utilisé tel quel.

## Erreurs et messages

Les contrôles explicites du parcours thermal classique sont limités :

| Situation | Résultat ou message levé |
| --- | --- |
| `fo_monthly_rate` ou `po_monthly_rate` n'a pas 12 valeurs | `ValueError: fo_monthly_rate and po_monthly_rate must have 12 values` |
| Les fichiers CM et MR ont des tailles différentes | `ValueError: CM and MR files must have the same number of rows. Got <taille_CM> vs <taille_MR>` |
| Un fichier de modulation est absent, illisible ou invalide | L'erreur de fichier/lecture sous-jacente est propagée ; le générateur ne la convertit pas en message métier dédié. |
| `properties` ne peut pas être construit | L'exception émise par `ThermalClusterProperties` est propagée. |

Les taux absents/vides dans le cas décrit plus haut ne lèvent pas d'exception : ils donnent une matrice prépro vide. Les autres erreurs possibles de type, clé ou donnée invalide dépendent de l'opération Python, Pandas ou `antares.craft` qui les rencontre ; le code n'effectue pas de validation générale préalable du JSON.

Les fonctions thermales sont décorées avec des contextes d'exécution tels que `THERMAL_CAPACITY`, `THERMAL_TECHNICAL_COMMON_PARAMETER` et `THERMAL_TECHNICAL_MODULATION_PARAMETER`. Lorsque la couche de gestion d'erreurs enrichit l'exception, le message utilisateur peut prendre cette forme :

```text
[THERMAL_TECHNICAL_COMMON_PARAMETER] ValueError: fo_monthly_rate and po_monthly_rate must have 12 values | Call path: generate_thermal_clusters → create_prepro_data_matrix
```

Le type et le texte de l'exception d'origine sont conservés ; l'enrichissement ajoute le contexte thermal et, s'il est disponible, le chemin d'appel. Le détail présenté par l'API dépend de la couche qui intercepte l'exception.

## Code et tests de référence

- [Générateur thermal classique](../src/antares/datamanager/generator/generate_thermal_clusters.py)
- [Orchestration et lecture du JSON d'étude](../src/antares/datamanager/generator/generate_study_process.py)
- [Modèle de données d'étude](../src/antares/datamanager/models/study_data_json_model.py)
- [Tests des matrices thermales](../tests/generate_thermal_matrices_test.py)
- [Tests des modulations CM/MR](../tests/generate_modulation_matrix_test.py)
- [Tests de la puissance minimale stable](../tests/calculate_min_stable_power_test.py)
- [Enrichissement des erreurs](../src/antares/datamanager/core/error_context.py)
