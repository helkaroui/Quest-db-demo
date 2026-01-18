ThisBuild / version := "0.1.0"

ThisBuild / scalaVersion := "2.12.20"

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}

lazy val root = (project in file("."))
  .settings(
    name := "job",
    libraryDependencies ++= Seq(
      "org.apache.flink" % "flink-streaming-java" % "2.1.0" % "provided",
      "org.apache.flink" % "flink-clients"        % "2.1.0" % "provided",
      "org.java-websocket" % "Java-WebSocket"     % "1.6.0",
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.20.1",
      "org.questdb" % "questdb" % "9.3.1"
    ),
  )
