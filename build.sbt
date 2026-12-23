
ThisBuild / scalaVersion := "2.13.18"

ThisBuild / version := "0.1.0"

ThisBuild / organization := "org.wikipedia.monitor"

lazy val root = (project in file("."))
  .settings(
    name := "WikipediaEditingMonitor",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.2.0",
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
      "org.apache.kafka" % "kafka-clients" % "4.4.0",
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.3",
      "org.mongodb" % "mongodb-driver-sync" % "5.5.1"
)
  )
