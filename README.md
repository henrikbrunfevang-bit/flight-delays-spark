# BigDataUPM
## Prerequisites
- Java 8 or later
- Maven
- Apache spark
- Apache Hadoop
## Running the application (Windows)

```mvn package```

```spark-submit --class "App" --master local[4] target/arrival-delay-1.0.jar```

## Running the application (Mac)

```mvn package```

```spark-submit --class "App" --master "local[4]" target/arrival-delay-1.0.jar```