#!/usr/bin/env bash
# Build (if needed) and run one or all editions locally, saving output to output/logs/<lang>.log
#   ./run.sh python | java | scala | all   [n_orders]
# Then:  ./compare.sh   (checks that all three printed identical RESULT lines)
set -euo pipefail
cd "$(dirname "$0")"
MODE="${1:-all}"; N="${2:-600000}"
mkdir -p output/logs build

# --- find Spark: $SPARK_HOME, else the pip-installed pyspark package -----------------------------
if [ -z "${SPARK_HOME:-}" ]; then
  for py in python3 /usr/bin/python3; do
    if SPARK_HOME=$("$py" -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))' 2>/dev/null); then
      export PYSPARK_PYTHON="$py"; break
    fi
    SPARK_HOME=""
  done
fi
[ -n "$SPARK_HOME" ] || { echo "Spark not found: 'pip install pyspark' or set SPARK_HOME"; exit 1; }
export SPARK_HOME
SUBMIT=("$SPARK_HOME/bin/spark-submit" --master "local[*]")
echo "Using SPARK_HOME=$SPARK_HOME"

run_python() {
  "${SUBMIT[@]}" python/retail_pipeline.py "$N" output/python/enriched 2>&1 | tee output/logs/python.log
}

run_java() {
  if command -v mvn >/dev/null; then
    mvn -q -f java/pom.xml package && JAR=java/target/retail-pipeline-1.0.jar
  else   # no Maven: compile straight against Spark's own jars
    echo "(mvn not found: compiling with javac against \$SPARK_HOME/jars)"
    rm -rf build/java && mkdir -p build/java
    javac --release 17 -cp "$SPARK_HOME/jars/*" -d build/java java/src/main/java/study/RetailPipeline.java
    jar cf build/retail-java.jar -C build/java . && JAR=build/retail-java.jar
  fi
  "${SUBMIT[@]}" --class study.RetailPipeline "$JAR" "$N" output/java/enriched 2>&1 | tee output/logs/java.log
}

run_scala() {
  if command -v sbt >/dev/null; then
    (cd scala && sbt -batch package) && JAR=$(ls scala/target/scala-2.13/retail-pipeline_2.13-1.0.jar)
  else   # no sbt: Spark's jars folder already contains the Scala 2.13 compiler (used by spark-shell)
    echo "(sbt not found: compiling with the scala-compiler jar bundled in \$SPARK_HOME/jars)"
    rm -rf build/scala && mkdir -p build/scala
    java -cp "$SPARK_HOME/jars/*" scala.tools.nsc.Main -usejavacp -d build/scala scala/src/main/scala/study/RetailPipeline.scala
    jar cf build/retail-scala.jar -C build/scala . && JAR=build/retail-scala.jar
  fi
  "${SUBMIT[@]}" --class study.RetailPipeline "$JAR" "$N" output/scala/enriched 2>&1 | tee output/logs/scala.log
}

case "$MODE" in
  python) run_python ;;
  java)   run_java ;;
  scala)  run_scala ;;
  all)    run_python; run_java; run_scala; ./compare.sh ;;
  *) echo "usage: $0 python|java|scala|all [n_orders]"; exit 2 ;;
esac
