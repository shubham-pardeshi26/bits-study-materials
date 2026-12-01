name := "retail-pipeline"
version := "1.0"

// Spark 4.0 is built for Scala 2.13 only. For Spark 3.5 use "3.5.x" and Scala 2.12.18 (or 2.13).
// The Scala version here MUST match the Scala build of the Spark you run on, or you get NoSuchMethodError.
scalaVersion := "2.13.16"

// "provided": spark-submit supplies Spark at runtime, so it is not packaged into our jar.
libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.0.2" % "provided"
