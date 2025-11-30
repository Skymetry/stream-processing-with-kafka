# TP-02 - Kafka Streams

Ce module implémente une application Kafka Streams pour analyser des événements de visites web en temps réel.

## Structure du projet

```
tp-02/
├── src/
│   ├── main/
│   │   └── java/
│   │       └── com/esgi/kafka/tp02/
│   │           ├── model/               # Modèles de données
│   │           │   ├── Visit.java       # Événement de visite
│   │           │   ├── Metric.java      # Métrique de performance
│   │           │   └── LatencyStats.java # Statistiques de latence
│   │           ├── topology/            # Topologie Kafka Streams
│   │           │   └── StreamProcessing.java
│   │           ├── api/                 # API Interactive Queries
│   │           │   └── StoresQueryService.java
│   │           ├── serde/               # Sérialisation
│   │           │   └── JsonSerde.java
│   │           └── VisitStreamApp.java  # Application principale
│   └── test/
│       └── java/
│           └── com/esgi/kafka/tp02/
│               ├── model/               # Tests des modèles
│               ├── topology/            # Tests de la topologie
│               ├── api/                 # Tests de l'API
│               └── VisitStreamIntegrationTest.java
```

## Fonctionnalités

L'application traite deux types d'événements:

1. **Visit** - Événements de visite de pages web
2. **Metric** - Métriques de performance associées aux visites

### Stores créés

L'application crée 4 stores Kafka Streams:

1. **AllTimesVisits** - Compte le nombre total de visites par URL depuis le début
2. **VisitsPerUrlPerMinute** - Compte les visites par URL par fenêtre d'une minute
3. **VisitsPerCategoryBucketedPerMinute** - Compte les visites par catégorie par minute
4. **AverageLatencyPerUrlBucketedPerMinute** - Calcule la latence moyenne par URL par minute

### API Interactive Queries

La classe `StoresQueryService` fournit des méthodes pour interroger les stores:

- `getAllTimesVisitsForUrl(url)` - Récupère le total des visites pour une URL
- `getVisitsPerUrlPerMinute(url, from, to)` - Récupère les visites par minute pour une URL
- `getVisitsPerCategoryPerMinute(category, from, to)` - Récupère les visites par catégorie
- `getAverageLatencyPerUrlPerMinute(url, from, to)` - Récupère la latence moyenne

## Structure pour les étudiants

Le code est structuré avec des commentaires `TODO` pour indiquer les parties que les étudiants doivent implémenter:

### Partie 1 - Statistiques de base
- `buildAllTimesVisitsStore()` - Compter les visites totales par URL
- `buildVisitsPerUrlPerMinuteStore()` - Compter les visites par URL par minute

### Partie 2 - Statistiques avancées
- `buildVisitsPerCategoryPerMinuteStore()` - Compter les visites par catégorie
- `buildAverageLatencyPerUrlPerMinuteStore()` - Calculer la latence moyenne

### Partie 3 - API Interactive Queries
- Méthodes dans `StoresQueryService` pour interroger les stores

## Tests

Le module contient:

- **9 tests unitaires** pour les modèles et la logique métier
- **6 tests de topologie** pour valider le traitement des streams
- **3 tests d'intégration** pour valider le scénario complet

Total: **18 tests**

## Compilation et tests

```bash
# Compiler le projet
mvn clean install

# Exécuter uniquement les tests
mvn test

# Exécuter l'application
mvn exec:java -Dexec.mainClass="com.esgi.kafka.tp02.VisitStreamApp"
```

## Concepts Kafka Streams utilisés

- **KStream** - Pour lire les événements
- **KTable** - Pour matérialiser les agrégations
- **Windowing** - TimeWindows pour les fenêtres d'une minute
- **Grouping** - groupBy et groupByKey pour regrouper les événements
- **Aggregation** - count() et aggregate() pour calculer les statistiques
- **Join** - Pour combiner les visites et les métriques
- **Interactive Queries** - Pour interroger les stores en temps réel

## Documentation

Voir le fichier [TP-02.md](../exercices/TP-02.md) pour les instructions complètes de l'exercice.
