# Projet 9 — Étapes 1 et 3  
## Sélection des composants cloud et évaluation de compatibilité de l’architecture hybride d’InduTechData

## 1. Objectif du document

Ce document couvre :
- **l’étape 1** : identification et sélection des composants cloud adaptés au contexte d’InduTechData ;
- **l’étape 3** : évaluation de la compatibilité de l’architecture hybride proposée avec le système d’information on-premise existant.

La solution retenue s’appuie sur **AWS** pour les services cloud et sur **Redpanda** comme plateforme centrale de streaming temps réel.

---

## 2. Synthèse des composants retenus

| Besoin | Service retenu | Rôle principal |
|---|---|---|
| Stockage des données non structurées | **Amazon S3** | Stockage objet des logs, données brutes IoT, exports et fichiers |
| Entrepôt de données analytique | **Amazon Redshift** | Centralisation analytique, requêtes SQL complexes, reporting |
| Synchronisation des bases SQL Server on-premise | **AWS Database Migration Service (AWS DMS)** | Réplication initiale + CDC vers le cloud |
| Traitement des flux en temps réel | **Redpanda Cloud sur AWS** | Ingestion, transport et orchestration des flux IoT et logs |
| Extension de l’annuaire et gestion des accès | **AWS Directory Service for Microsoft Active Directory (AWS Managed Microsoft AD)** | Extension de l’AD on-premise au cloud avec gestion unifiée des identités |
| Connectivité hybride sécurisée | **AWS Site-to-Site VPN** (ou **AWS Direct Connect** à terme) | Sécurisation des échanges entre datacenter et AWS |

---

## 3. Composants cloud sélectionnés et justification

### 3.1 Stockage de données non structurées : Amazon S3

Le service recommandé pour héberger les données non structurées est **Amazon S3**.

#### Pourquoi ce choix
- **Scalabilité élevée** : S3 est adapté à une croissance continue des volumes, notamment pour les logs, les données brutes IoT et les fichiers utilisateurs.
- **Durabilité et résilience** : les objets sont stockés de manière redondante et durable.
- **Interopérabilité avec Redpanda** : Redpanda peut alimenter S3 via des mécanismes d’intégration ou de sink, ce qui permet d’archiver les flux ou d’alimenter des traitements analytiques en aval.
- **Sécurité** : chiffrement au repos via SSE-S3 ou SSE-KMS, politiques IAM, contrôle fin des accès par bucket et par préfixe.
- **Maîtrise des coûts** : possibilité d’utiliser des classes de stockage différenciées selon la fréquence d’accès.

#### Usage proposé
- Archivage brut des messages IoT issus de Redpanda
- Centralisation des logs techniques
- Zone de dépôt pour exports batch provenant du SI on-premise
- Zone de staging éventuelle pour l’alimentation de Redshift

---

### 3.2 Entrepôt de données : Amazon Redshift

Pour l’entrepôt de données cloud, la solution recommandée est **Amazon Redshift**.

#### Pourquoi ce choix
- **Conçu pour l’analytique** : Redshift est adapté aux requêtes SQL complexes, aux agrégations volumineuses et aux tableaux de bord décisionnels.
- **Compatibilité avec l’existant** : il permet d’ingérer des données structurées issues de SQL Server ainsi que des données préparées depuis S3.
- **Évolutivité** : il peut absorber progressivement l’augmentation des volumes de données sans nécessiter une refonte complète du SI.
- **Bonne intégration AWS** : Redshift s’intègre naturellement avec S3, IAM, KMS, CloudWatch et les outils de migration de données.

#### Synchronisation avec SQL Server on-premise
La synchronisation entre les bases **SQL Server on-premise** et le cloud peut être réalisée avec **AWS DMS** :
1. **Chargement initial** des données métier vers le cloud ;
2. **Capture des changements (CDC)** pour répliquer les mises à jour, insertions et suppressions quasi en continu ;
3. Alimentation soit :
   - directement vers **Amazon Redshift** pour les cas analytiques,
   - soit vers **Amazon S3** comme zone tampon avant chargement dans Redshift.

#### Bénéfice pour InduTechData
Cette approche évite de déplacer brutalement les applications ERP et CRM hors du datacenter tout en rendant les données disponibles dans le cloud pour l’analytique avancée.

---

### 3.3 Traitement des données en temps réel : Redpanda Cloud sur AWS

La plateforme de streaming retenue est **Redpanda Cloud**, déployée sur **AWS**.

#### Pourquoi ce choix
- **Compatibilité Kafka** : les producteurs, consommateurs et outils compatibles Kafka peuvent être intégrés sans rupture majeure.
- **Simplicité d’exploitation** : Redpanda est plus léger qu’un cluster Kafka classique et réduit la complexité opérationnelle.
- **Faible consommation de ressources** : point important pour un contexte hybride où les flux IoT augmentent rapidement.
- **Performance** : adapté aux flux continus à faible latence, comme les données capteurs et les logs applicatifs.
- **Fonctionnalités intégrées** :
  - gestion de topics pour segmenter les flux,
  - rétention configurable,
  - connecteurs et sinks vers les systèmes cibles,
  - orchestration des flux de données entre on-premise et cloud.

#### Usage proposé
- Les capteurs IoT, collecteurs de logs et applications publient leurs événements dans **Redpanda**.
- Redpanda distribue ensuite ces flux vers :
  - **Amazon S3** pour l’archivage brut et l’historisation,
  - **Amazon Redshift** pour l’analyse quasi temps réel,
  - éventuellement des consommateurs internes pour supervision, alerting ou enrichissement.

#### Positionnement dans l’architecture
Redpanda devient la **colonne vertébrale temps réel** entre le SI on-premise et les services cloud AWS.

---

### 3.4 Sécurisation et gestion des accès : AWS Managed Microsoft AD

Pour étendre l’**Active Directory on-premise** vers le cloud, le service retenu est **AWS Directory Service for Microsoft Active Directory (AWS Managed Microsoft AD)**.

#### Pourquoi ce choix
- **Continuité avec l’existant** : l’entreprise utilise déjà Active Directory pour l’authentification et l’autorisation.
- **Gestion unifiée des identités** : il est possible d’établir une relation d’approbation avec l’AD on-premise afin de conserver les comptes, groupes et mécanismes de gouvernance existants.
- **Intégration AWS** : ce service facilite l’accès contrôlé aux ressources AWS pour les administrateurs, applications et services joints au domaine.
- **Réduction de la charge d’administration** : le service est managé par AWS, ce qui limite la maintenance de contrôleurs de domaine supplémentaires dans le cloud.

#### Garanties apportées
- Authentification centralisée entre on-premise et AWS
- Réutilisation des groupes AD pour piloter les permissions
- Cohérence des politiques d’accès sur toute l’infrastructure hybride
- Base saine pour le contrôle d’accès aux environnements Redpanda, aux instances d’administration et aux composants applicatifs

---

## 4. Flux de données critiques à prévoir

Les flux suivants devront apparaître dans le schéma de l’étape 2.

### Flux temps réel
- **Capteurs IoT / logs on-premise → Redpanda Cloud**
  - transmission sécurisée via TLS
  - ingestion continue dans des topics dédiés
- **Redpanda Cloud → Amazon S3**
  - archivage brut des événements
- **Redpanda Cloud → Amazon Redshift**
  - alimentation des jeux de données analytiques quasi temps réel

### Flux batch ou de réplication
- **SQL Server on-premise → AWS DMS → Amazon Redshift**
  - réplication initiale puis CDC
- **SQL Server on-premise → AWS DMS → Amazon S3**
  - staging ou historisation analytique si nécessaire

### Flux d’identité et d’administration
- **Active Directory on-premise ↔ AWS Managed Microsoft AD**
  - extension de l’annuaire et gestion cohérente des identités

### Flux réseau hybrides
- **Datacenter on-premise ↔ AWS via Site-to-Site VPN**
  - première mise en œuvre recommandée pour maîtriser le coût
- **Évolution possible vers AWS Direct Connect**
  - si les volumes, la latence ou les exigences de stabilité augmentent

---

## 5. Mesures de sécurité à intégrer dès la conception

- **Chiffrement des flux en transit** : TLS entre le datacenter, Redpanda et les services AWS
- **Chiffrement des données au repos** :
  - S3 avec SSE-KMS
  - Redshift avec KMS
- **Segmentation réseau** : déploiement dans un VPC AWS avec sous-réseaux privés pour les composants sensibles
- **Contrôle d’accès** :
  - IAM côté AWS
  - groupes AD pour la gouvernance des accès
- **Journalisation et supervision** :
  - logs techniques et métriques centralisés pour suivre les transferts et la consommation

---

## 6. Proposition finale pour l’étape 1

La sélection de composants suivante répond aux besoins d’InduTechData :

- **Amazon S3** pour le stockage objet des données non structurées ;
- **Amazon Redshift** comme entrepôt de données analytique ;
- **AWS DMS** pour synchroniser les bases SQL Server on-premise avec le cloud ;
- **Redpanda Cloud sur AWS** pour le streaming temps réel des flux IoT et des logs ;
- **AWS Managed Microsoft AD** pour étendre l’Active Directory et unifier la gestion des identités ;
- **AWS Site-to-Site VPN**, avec évolution possible vers **Direct Connect**, pour relier de façon sécurisée le datacenter et AWS.

Cette architecture hybride permet de moderniser la plateforme de données sans remettre en cause immédiatement les applications critiques on-premise. Elle apporte une base solide pour l’étape 2 (modélisation visuelle), puis pour l’analyse détaillée de compatibilité en étape 3.

---

# 7. Étape 3 — Évaluation de compatibilité avec l’environnement SI existant

## 7.1 Introduction à l’évaluation

L’architecture proposée est globalement **compatible** avec l’environnement SI on-premise d’InduTechData, car elle repose sur une approche de modernisation progressive plutôt que sur une rupture technique. Les composants métier critiques existants — SQL Server, ERP, CRM, SAN et Active Directory — restent conservés dans le datacenter, tandis que le cloud AWS absorbe les nouveaux besoins liés à la croissance des flux IoT, au stockage évolutif et à l’analytique. Cette stratégie réduit les risques de migration brutale et permet d’introduire des services managés là où ils apportent le plus de valeur : le stockage objet, l’analyse à grande échelle, le streaming et la gestion hybride des identités.

Le point central de compatibilité est le rôle joué par **Redpanda**. En tant que plateforme de streaming compatible avec l’écosystème Kafka, Redpanda sert d’intermédiaire moderne entre les producteurs de données on-premise et les cibles cloud. Les flux de capteurs et de logs peuvent ainsi être collectés, sécurisés, tamponnés et redistribués sans modifier profondément les applications historiques. En parallèle, **AWS DMS** permet d’exposer les données SQL Server au cloud pour les usages analytiques, sans déplacer immédiatement les applications ERP et CRM.

---

## 7.2 Sécurité et conformité

Du point de vue de la sécurité, l’architecture est cohérente avec les exigences d’une infrastructure hybride traitant des données potentiellement sensibles. Les flux entre le datacenter, Redpanda et les services AWS doivent être protégés par **SSL/TLS**, ce qui répond à l’exigence de sécurisation des données en transit. Cette mesure s’applique aux flux temps réel (IoT, logs) comme aux flux de réplication ou de synchronisation.

Les données stockées dans **Amazon S3** et **Amazon Redshift** doivent également être chiffrées au repos, idéalement avec **AWS KMS**, afin de centraliser la gestion des clés et de renforcer la traçabilité. Cela permet de limiter l’exposition des données en cas d’accès non autorisé à un support de stockage ou à une ressource compromise.

Pour la gestion des identités, le recours à **AWS Managed Microsoft AD** constitue un bon choix de compatibilité. Il permet d’étendre l’annuaire existant vers AWS tout en conservant un mode de gestion homogène des comptes, groupes et permissions. Cela évite la création d’un second référentiel d’identité indépendant, qui aurait complexifié la gouvernance et augmenté le risque d’erreur d’attribution de droits. La cohérence entre AD on-premise et le cloud est donc un point fort de l’architecture.

Il faut néanmoins noter plusieurs points d’attention :
- la mise en place d’une relation de confiance entre annuaires doit être soigneusement contrôlée ;
- les rôles IAM AWS ne doivent pas être attribués de manière trop large ;
- l’exposition réseau de certains composants doit rester limitée aux sous-réseaux privés ;
- les journaux d’accès et d’administration doivent être centralisés pour audit et investigation.

En résumé, la sécurité est correctement adressée par la solution proposée, à condition d’appliquer une gouvernance stricte des accès, du chiffrement et de la segmentation réseau.

---

## 7.3 Interopérabilité avec le SI on-premise

L’interopérabilité constitue l’un des principaux avantages de l’architecture retenue. **SQL Server** reste la source de vérité pour les applications existantes, tandis que **AWS DMS** permet de répliquer les données nécessaires vers le cloud. Cette approche évite de perturber le fonctionnement de l’ERP et du CRM tout en ouvrant la voie à de nouveaux usages analytiques dans Redshift.

**Redpanda** s’intègre bien à ce modèle, car il peut recevoir des événements issus des systèmes on-premise, des capteurs IoT ou de collecteurs de logs, puis les distribuer vers plusieurs cibles. Cela facilite l’automatisation des flux de données :
- ingestion continue depuis les sources IoT,
- routage des événements vers S3 pour l’archivage,
- alimentation analytique vers Redshift,
- consommation par des outils de supervision ou de traitement.

Cette architecture découple les producteurs et les consommateurs. Les applications on-premise n’ont pas besoin de connaître directement toutes les cibles cloud ; elles publient ou exposent les données, et Redpanda / DMS assurent la distribution selon les besoins. Ce découplage améliore la résilience et facilite l’évolution future du SI.

La principale limite d’interopérabilité concerne les systèmes historiques qui ne produisent pas naturellement des événements temps réel. Dans ce cas, des connecteurs, exports batch ou adaptations applicatives peuvent être nécessaires. L’intégration est donc bonne, mais elle peut demander un travail complémentaire sur certaines applications existantes.

---

## 7.4 Scalabilité et gestion des coûts

Sur le plan de la scalabilité, l’architecture répond bien au contexte d’InduTechData. L’entreprise enregistre déjà une croissance mensuelle d’environ **50 Go de données en temps réel**, et cette tendance devrait se poursuivre avec l’extension des solutions IoT. Le recours à **Amazon S3** est particulièrement adapté à cette croissance, car le stockage objet permet d’absorber des volumes élevés sans contrainte forte d’extension matérielle locale.

**Amazon Redshift** offre également une bonne capacité d’évolution pour les usages analytiques, à condition de maîtriser le périmètre des données chargées. Il n’est pas nécessaire d’y stocker l’intégralité du brut IoT ; une stratégie plus efficace consiste à conserver les données brutes sur S3 et à ne charger dans Redshift que les données utiles à l’analyse, aux agrégations et au reporting.

**Redpanda** répond à l’exigence de montée en charge sur les flux temps réel, mais son coût dépendra du débit, de la rétention, du nombre de partitions et des besoins de haute disponibilité. Il faudra donc définir précisément ce qui doit rester en streaming court terme et ce qui doit être déplacé rapidement vers S3.

La gestion des coûts représente un vrai point de vigilance dans une architecture hybride. Les principaux postes sont :
- le stockage S3 ;
- la capacité Redshift ;
- le service Redpanda Cloud ;
- les transferts réseau entre on-premise et AWS ;
- le service DMS ;
- le coût du service d’annuaire géré ;
- la supervision et les journaux.

Pour limiter les dérives, il est recommandé de mettre en place dès le départ :
- **AWS CloudWatch** pour la supervision technique ;
- **AWS Budgets** pour les alertes budgétaires ;
- **AWS Cost Explorer** pour analyser les postes de dépense ;
- des règles de cycle de vie S3 pour déplacer les données froides vers des classes moins coûteuses ;
- une politique de rétention Redpanda adaptée aux seuls besoins opérationnels.

---

## 7.5 Première estimation des coûts par composant

À ce stade, une estimation réaliste doit rester **préliminaire** et être confirmée avec un calculateur de prix. En l’absence de dimensionnement détaillé, le plus pertinent est d’évaluer les composants par ordre d’impact financier.

| Composant | Niveau de coût attendu | Commentaire |
|---|---|---|
| **Amazon S3** | Faible à modéré au démarrage, puis croissant | Coût dépendant surtout du volume stocké et des requêtes |
| **Amazon Redshift** | Modéré à élevé | Dépend du dimensionnement du cluster ou du mode serverless et de la fréquence des requêtes |
| **AWS DMS** | Modéré | Dépend du temps d’exécution et du volume de réplication |
| **Redpanda Cloud** | Modéré à élevé | Dépend du débit, de la rétention, de la haute disponibilité et de la volumétrie |
| **AWS Managed Microsoft AD** | Modéré récurrent | Coût stable, lié au service managé |
| **Site-to-Site VPN** | Faible à modéré | Bon point d’entrée pour le projet |
| **Direct Connect** | Plus élevé | À envisager seulement si la charge réseau le justifie |
| **CloudWatch / Budgets / logs** | Faible à modéré | Peut croître si la journalisation est très détaillée |

En coûts **initiaux**, les efforts principaux seront surtout liés à la mise en place, à la configuration, aux tests, à la sécurisation et au raccordement des flux. En coûts **récurrents**, les postes majeurs seront probablement Redpanda Cloud, Redshift, le stockage S3 et les transferts réseau.

---

## 7.6 Avantages, limitations et points d’attention

### Avantages
- Modernisation progressive sans interruption brutale du SI existant
- Bonne compatibilité avec SQL Server et Active Directory
- Traitement efficace des flux temps réel grâce à Redpanda
- Scalabilité forte pour les données non structurées et analytiques
- Réduction de la pression sur le datacenter on-premise
- Séparation claire entre opérations métier existantes et nouveaux usages data

### Limitations
- Dépendance accrue à AWS pour plusieurs briques critiques
- Complexité d’exploitation plus élevée qu’un SI purement on-premise
- Nécessité de surveiller finement les coûts de transfert, de stockage et d’analytique
- Besoin éventuel d’adaptations techniques pour raccorder certains systèmes historiques à Redpanda ou à DMS

### Points d’attention pour l’intégration
- Bien définir quels flux doivent être temps réel et quels flux peuvent rester batch
- Éviter de surcharger Redshift avec des données brutes peu utiles
- Définir une politique de rétention précise dans Redpanda et S3
- Sécuriser les échanges réseau et segmenter correctement le VPC
- Mettre en place une gouvernance claire des rôles AD et IAM
- Vérifier la qualité et la fréquence des synchronisations SQL Server via DMS
- Mesurer rapidement les coûts réels dès le pilote

---

## 7.7 Conclusion de l’étape 3

L’architecture hybride proposée est **pertinente et compatible** avec le système d’information d’InduTechData. Elle répond à la fois au besoin de continuité avec l’existant et à l’objectif de modernisation des flux de données. Le choix de **Redpanda** comme plateforme de streaming est cohérent avec l’augmentation des données IoT et des logs, tandis qu’**AWS** fournit les services managés nécessaires pour le stockage, l’analytique, l’identité et la connectivité.

Les bénéfices principaux sont la scalabilité, le découplage des flux et l’ouverture vers des usages analytiques modernes. Les principales réserves concernent la maîtrise des coûts, la gouvernance des accès et la qualité de l’intégration entre systèmes historiques et services cloud. En pratique, cette architecture constitue une bonne base pour un déploiement progressif, à condition d’accompagner sa mise en œuvre par un cadrage rigoureux du réseau, de la sécurité, de la supervision et du dimensionnement.
