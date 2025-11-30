# Stream Processing with Kafka - Java

Travaux pratiques sur Apache Kafka et Kafka Streams en Java 21.

## Table des matières

- [Installation de l'environnement](#installation-de-lenvironnement)
- [Lancer les tests](#lancer-les-tests)
- [Structure du projet](#structure-du-projet)
- [Travaux Pratiques](#travaux-pratiques)

---

## Installation de l'environnement

Ce projet utilise **[mise](https://mise.jdx.dev/)** pour gérer automatiquement les versions de Java et Maven. Mise s'assure que tous les étudiants utilisent exactement les mêmes versions des outils.

### Étape 1: Installer mise

#### Sur macOS / Linux:
```bash
curl https://mise.run | sh
```

Puis ajoutez mise à votre shell (choisissez selon votre shell):

**Pour bash** (ajoutez dans `~/.bashrc`):
```bash
echo 'eval "$(~/.local/bin/mise activate bash)"' >> ~/.bashrc
source ~/.bashrc
```

**Pour zsh** (ajoutez dans `~/.zshrc`):
```bash
echo 'eval "$(~/.local/bin/mise activate zsh)"' >> ~/.zshrc
source ~/.zshrc
```

**Pour fish** (ajoutez dans `~/.config/fish/config.fish`):
```bash
echo 'mise activate fish | source' >> ~/.config/fish/config.fish
source ~/.config/fish/config.fish
```

#### Sur Windows:

Utilisez WSL2 (Windows Subsystem for Linux) et suivez les instructions Linux ci-dessus.

Alternative: Installez manuellement Java 21 et Maven 3.9+.

### Étape 2: Cloner le projet

```bash
git clone <repository-url>
cd stream-processing-with-kafka-java
```

### Étape 3: Installer les outils du projet

Mise va automatiquement installer Java 21 et Maven en lisant le fichier `mise.toml`:

```bash
mise install
```

Cette commande va:
- Télécharger et installer Java 21 (OpenJDK)
- Télécharger et installer Maven (dernière version)

### Étape 4: Vérifier l'installation

```bash
mise exec -- java -version
# Devrait afficher: openjdk version "21.0.2"

mise exec -- mvn -version
# Devrait afficher: Apache Maven 3.9.x
```

---

## Lancer les tests

Une fois l'environnement installé, vous pouvez compiler et tester le projet.

### Compiler le projet complet

```bash
mise exec -- mvn clean install
```

Cette commande va:
1. Nettoyer les fichiers compilés précédents (`clean`)
2. Compiler tous les modules (`compile`)
3. Exécuter tous les tests (`test`)
4. Créer les fichiers JAR (`package`)
5. Installer les JARs dans votre dépôt local Maven (`install`)

### Lancer uniquement les tests

```bash
# Tous les tests du projet
mise exec -- mvn test

# Tests d'un module spécifique (ex: tp-01)
mise exec -- mvn test -pl tp-01

# Tests d'une classe spécifique
mise exec -- mvn test -Dtest=ConnectionEventIntegrationTest

# Tests du module common uniquement
mise exec -- mvn test -pl common
```

### Résultats attendus

Si tout fonctionne correctement, vous devriez voir:

```
[INFO] ------------------------------------------------------------------------
[INFO] Reactor Summary:
[INFO]
[INFO] Kafka Stream Processing TPs ........................ SUCCESS
[INFO] Common - Modèles et utilitaires partagés ........... SUCCESS
[INFO] TP-01 - Kafka Producer & Consumer .................. SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------

Tests run: 13, Failures: 0, Errors: 0, Skipped: 0
```

### Raccourci (optionnel)

Si vous ne voulez pas taper `mise exec --` à chaque fois, vous pouvez activer mise dans votre shell actuel:

```bash
eval "$(mise activate bash)"  # ou zsh, fish selon votre shell
```

Après cela, vous pouvez simplement utiliser:
```bash
mvn clean install
mvn test
```

---

## Structure du projet

Ce projet utilise une architecture multi-modules Maven permettant d'ajouter facilement de nouveaux TPs:

```
stream-processing-with-kafka-java/
├── pom.xml                    # POM parent (configuration Maven)
├── mise.toml                  # Configuration des outils (Java 21, Maven)
├── common/                    # Module partagé entre tous les TPs
│   └── src/main/java/com/esgi/kafka/
│       ├── model/             # Modèles de données (ConnectionEvent, etc.)
│       └── serde/             # Sérialiseurs/Désérialiseurs JSON
├── tp-01/                     # TP-01: Producer & Consumer Kafka
│   └── src/
│       ├── main/java/com/esgi/kafka/tp01/
│       │   ├── producer/      # ConnectionEventProducer
│       │   └── consumer/      # ConnectionEventConsumer
│       └── test/java/         # Tests unitaires et d'intégration
└── exercices/                 # Énoncés des TPs
    └── TP-01.md
```

---

## Technologies utilisées

### Core
- **Apache Kafka 3.7.0**: Clients Kafka officiels (Producer, Consumer)
- **Jackson 2.17.0**: Sérialisation/Désérialisation JSON avec support Java Time
- **Java 21**: Version LTS (Long Term Support)
- **Maven 3.9**: Gestionnaire de build et dépendances

### Utilitaires
- **Lombok 1.18.30**: Annotations pour réduire le code boilerplate (@Data, @Builder, etc.)
- **SLF4J 2.0 + Logback 1.5**: Logging structuré et configurable

### Tests
- **JUnit 5.10**: Framework de tests moderne
- **AssertJ 3.25**: Assertions fluides et expressives
- **Mockito 5.11**: Framework de mocking
- **MockProducer/MockConsumer**: Simulation de Kafka sans broker réel

### Gestion des versions
- **mise**: Gestionnaire d'outils pour Java et Maven (garantit les mêmes versions pour tous)

---

## Problèmes fréquents

### "mvn: command not found"

Vous n'avez pas activé mise. Utilisez:
```bash
mise exec -- mvn test
```

Ou activez mise dans votre shell:
```bash
eval "$(mise activate bash)"  # ou zsh/fish
```

### "Java version mismatch"

Assurez-vous d'utiliser mise:
```bash
mise install
mise exec -- java -version  # Doit afficher Java 21
```

### Les tests ne passent pas

1. Vérifiez que le projet compile:
```bash
mise exec -- mvn clean compile
```

2. Vérifiez les logs d'erreur dans la sortie Maven

3. Assurez-vous que toutes les dépendances sont téléchargées:
```bash
mise exec -- mvn dependency:resolve
```

## Ressources utiles

### Documentation Kafka
- [Kafka Java Client API](https://docs.confluent.io/kafka-clients/java/current/overview.html) - Documentation officielle des clients Java
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/) - Documentation complète de Kafka
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/) - Livre de référence (gratuit en PDF)

### Outils
- [mise](https://mise.jdx.dev/) - Gestionnaire de versions d'outils
- [Maven](https://maven.apache.org/guides/index.html) - Documentation Maven
- [JUnit 5](https://junit.org/junit5/docs/current/user-guide/) - Guide utilisateur JUnit
- [AssertJ](https://assertj.github.io/doc/) - Documentation des assertions

### Tutoriels
- [Kafka Quickstart](https://kafka.apache.org/quickstart) - Démarrage rapide officiel
- [Introduction to Kafka](https://kafka.apache.org/intro) - Concepts de base

---

## Aide et support

### Pendant les TPs

Si vous rencontrez un problème:

1. **Vérifiez d'abord** que vous utilisez bien mise:
   ```bash
   mise exec -- java -version
   mise exec -- mvn -version
   ```

2. **Consultez** la section [Problèmes fréquents](#problèmes-fréquents)

3. **Lisez** les messages d'erreur Maven attentivement

4. **Demandez** de l'aide à votre enseignant ou camarades

### Contributions

Les étudiants sont encouragés à:
- Signaler les bugs ou problèmes dans le code
- Proposer des améliorations de documentation
- Partager des astuces avec leurs camarades

---

## Licence

Projet éducatif ESGI - 2025

Ce projet est destiné à un usage pédagogique dans le cadre des cours sur Kafka et le traitement de flux de données.
