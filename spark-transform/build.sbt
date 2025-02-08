name := "yelp-analytics"
version := "0.1.0"
scalaVersion := "2.12.18"

// Spark version
val sparkVersion = "3.5.0"
val icebergVersion = "1.4.3"

// Compiler options
scalacOptions ++= Seq(
  "-deprecation",
  "-encoding", "UTF-8",
  "-feature",
  "-unchecked"
)

// Dependencies
libraryDependencies ++= Seq(
  // Spark Core
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",

  // Apache Iceberg
  "org.apache.iceberg" %% "iceberg-spark-runtime-3.5" % icebergVersion,

  // Logging
  "org.slf4j" % "slf4j-api" % "2.0.9",
  "ch.qos.logback" % "logback-classic" % "1.4.11" % "runtime",

  // Testing
  "org.scalatest" %% "scalatest" % "3.2.17" % "test"
)

// Assembly settings for fat JAR
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) =>
    xs match {
      case "MANIFEST.MF" :: Nil => MergeStrategy.discard
      case "services" :: _ => MergeStrategy.concat
      case _ => MergeStrategy.discard
    }
  case "reference.conf" => MergeStrategy.concat
  case x if x.endsWith(".proto") => MergeStrategy.first
  case _ => MergeStrategy.first
}

assembly / assemblyJarName := s"${name.value}-${version.value}.jar"

// Run settings
Compile / run / fork := true
Compile / run / javaOptions ++= Seq(
  "-Xmx4g",
  "-XX:+UseG1GC"
)

// Test settings
Test / fork := true
Test / parallelExecution := false
