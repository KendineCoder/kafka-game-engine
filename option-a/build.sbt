name := "ring-of-the-middle-earth"
enablePlugins(JavaAppPackaging)

version := "1.0"

scalaVersion := "2.13.12"

val akkaVersion = "2.8.5"
val alpakkaKafkaVersion = "4.0.2"
val confluentVersion = "7.5.0"

resolvers ++= Seq(
  "Confluent Maven Repo" at "https://packages.confluent.io/maven/"
)

libraryDependencies ++= Seq(
  "com.typesafe.akka" %% "akka-actor-typed" % akkaVersion,
  "com.typesafe.akka" %% "akka-stream" % akkaVersion,
  "com.typesafe.akka" %% "akka-cluster-sharding-typed" % akkaVersion,
  "com.typesafe.akka" %% "akka-persistence-typed" % akkaVersion,
  "com.typesafe.akka" %% "akka-http" % "10.5.3",
  "com.typesafe.akka" %% "akka-http-spray-json" % "10.5.3",
  "com.typesafe.akka" %% "akka-stream-kafka" % alpakkaKafkaVersion,
  "com.typesafe.akka" %% "akka-serialization-jackson" % akkaVersion,
  "com.typesafe.akka" %% "akka-slf4j" % akkaVersion,
  
  // LevelDB for Persistence
  "org.fusesource.leveldbjni" % "leveldbjni-all" % "1.8",
  
  // Kafka & Avro
  "org.apache.kafka" %% "kafka-streams-scala" % "3.6.0",
  "io.confluent" % "kafka-avro-serializer" % confluentVersion,
  "io.confluent" % "kafka-streams-avro-serde" % confluentVersion,
  "org.apache.avro" % "avro" % "1.11.3",
  
  // Config
  "com.typesafe" % "config" % "1.4.3",
  
  // Logging
  "ch.qos.logback" % "logback-classic" % "1.4.11",

  // Testing
  "com.typesafe.akka" %% "akka-actor-testkit-typed" % akkaVersion % Test,
  "org.scalatest" %% "scalatest" % "3.2.17" % Test
)

val jacksonVersion = "2.14.3"
dependencyOverrides ++= Seq(
  "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-core" % jacksonVersion,
  "com.fasterxml.jackson.core" % "jackson-annotations" % jacksonVersion,
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion
)

// Generate Avro models automatically from schemas
Compile / sourceGenerators += (Compile / avroScalaGenerate).taskValue
Compile / avroScalaSource := baseDirectory.value / ".." / "kafka" / "schemas"

