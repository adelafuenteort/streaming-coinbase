ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "2.13.18"

name := "streaming-coinbase"

// Dependencias del proyecto.
// %% añade el sufijo de la versión binaria de Scala.
// https://www.scala-sbt.org/1.x/docs/Library-Dependencies.html
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "4.3.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.3.0",
  "org.apache.kafka" % "kafka-clients" % "4.3.1"
)

// Ejecuta la aplicación en una JVM separada de sbt.
// https://www.scala-sbt.org/1.x/docs/Forking.html
Compile / run / fork := true

// Memoria inicial y máxima del heap de esa JVM.
// No representa el consumo total de Docker, sbt e IntelliJ.
Compile / run / javaOptions ++= Seq(
  "-Xms256m",
  "-Xmx1g"
)