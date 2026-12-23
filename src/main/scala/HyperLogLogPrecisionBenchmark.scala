
import scala.collection.mutable
import scala.util.Random
import java.io.PrintWriter
import java.io.File

object HyperLogLogPrecisionBenchmark {

  // Experiment configuration
  private val PRECISIONS = Seq(10, 12, 14, 16)

  private val DATASETS = Seq(
    (10000, 1000),
    (100000, 10000),
    (500000, 50000),
    (1000000, 100000)
  )

  private val WARMUP_RUNS = 2
  private val BENCHMARK_RUNS = 5

  case class BenchmarkResult(
                              totalEvents: Int,
                              actualUnique: Int,
                              precision: Int,
                              registerCount: Int,
                              estimatedUnique: Long,
                              absoluteError: Long,
                              relativeErrorPercent: Double,
                              theoreticalErrorPercent: Double,
                              medianTimeMs: Double,
                              registerMemoryBytes: Long
                            )

  def median(values: Seq[Double]): Double = {
    val sorted = values.sorted
    val n = sorted.length

    if (n % 2 == 1) {
      sorted(n / 2)
    } else {
      (sorted(n / 2 - 1) + sorted(n / 2)) / 2.0
    }
  }

  def runExact(data: Array[String]): (Int, Double) = {
    val start = System.nanoTime()

    val uniqueUsers = mutable.HashSet.empty[String]
    data.foreach(uniqueUsers.add)

    val elapsed = (System.nanoTime() - start) / 1e6

    (uniqueUsers.size, elapsed)
  }

  def runHLL(
              data: Array[String],
              precision: Int
            ): (Long, Double, Long, Int) = {

    val start = System.nanoTime()

    val sketch = new HyperLogLog.Sketch(precision)

    data.foreach(sketch.add)

    val estimate = sketch.estimate().toLong

    val elapsed = (System.nanoTime() - start) / 1e6

    (
      estimate,
      elapsed,
      sketch.memoryUsageBytes,
      sketch.registerCount
    )
  }

  def benchmarkDataset(
                        totalEvents: Int,
                        uniqueEditors: Int
                      ): Seq[BenchmarkResult] = {

    println("\n" + "=" * 75)
    println(s"DATASET: $totalEvents events | $uniqueEditors unique editors")
    println("=" * 75)

    // Generate deterministic data.
    // Every precision receives exactly the same dataset.
    val data = Array.tabulate(totalEvents) { i =>
      s"editor_${i % uniqueEditors}"
    }

    // Exact result
    val exactRuns = (1 to BENCHMARK_RUNS).map { _ =>
      runExact(data)
    }

    val exactUnique = exactRuns.head._1
    val exactMedianTime = median(exactRuns.map(_._2))

    println(s"Exact Unique Editors: $exactUnique")
    println(f"Exact Median Time: $exactMedianTime%.3f ms")

    // Test each precision
    val results = PRECISIONS.map { precision =>

      println("\n" + "-" * 60)
      println(s"Testing HLL Precision: p = $precision")

      // Warm-up runs
      (1 to WARMUP_RUNS).foreach { _ =>
        runHLL(data, precision)
      }

      // Measured runs
      val runs = (1 to BENCHMARK_RUNS).map { _ =>
        runHLL(data, precision)
      }

      val estimates = runs.map(_._1)
      val times = runs.map(_._2)

      val estimatedUnique = estimates.last
      val absoluteError =
        math.abs(exactUnique.toLong - estimatedUnique)

      val relativeError =
        if (exactUnique == 0) 0.0
        else absoluteError.toDouble / exactUnique * 100.0

      val theoreticalError =
        1.04 / math.sqrt(math.pow(2, precision)) * 100.0

      val registerMemory = runs.last._3
      val registerCount = runs.last._4
      val medianTime = median(times)

      println(s"Estimated Unique: $estimatedUnique")
      println(s"Absolute Error: $absoluteError")
      println(f"Relative Error: $relativeError%.4f%%")
      println(f"Theoretical Error: $theoreticalError%.4f%%")
      println(f"Median Time: $medianTime%.3f ms")
      println(s"Registers: $registerCount")
      println(s"Register Memory: $registerMemory bytes")

      BenchmarkResult(
        totalEvents,
        exactUnique,
        precision,
        registerCount,
        estimatedUnique,
        absoluteError,
        relativeError,
        theoreticalError,
        medianTime,
        registerMemory
      )
    }

    results
  }

  def saveResults(results: Seq[BenchmarkResult]): Unit = {

    val outputDirectory = new File("outputs")
    if (!outputDirectory.exists()) {
      outputDirectory.mkdirs()
    }

    val file = new File(
      outputDirectory,
      "hll-precision-results.csv"
    )

    val writer = new PrintWriter(file)

    writer.println(
      "TotalEvents,ActualUnique,Precision,RegisterCount," +
        "EstimatedUnique,AbsoluteError,RelativeErrorPercent," +
        "TheoreticalErrorPercent,MedianTimeMs,RegisterMemoryBytes"
    )

    results.foreach { r =>
      writer.println(
        s"${r.totalEvents}," +
          s"${r.actualUnique}," +
          s"${r.precision}," +
          s"${r.registerCount}," +
          s"${r.estimatedUnique}," +
          s"${r.absoluteError}," +
          s"${r.relativeErrorPercent}," +
          s"${r.theoreticalErrorPercent}," +
          s"${r.medianTimeMs}," +
          s"${r.registerMemoryBytes}"
      )
    }

    writer.close()

    println(s"\nResults saved to: ${file.getAbsolutePath}")
  }

  def main(args: Array[String]): Unit = {

    println("=" * 75)
    println("HYPERLOGLOG PRECISION BENCHMARK")
    println("=" * 75)

    println(s"Precisions: ${PRECISIONS.mkString(", ")}")
    println(s"Warm-up Runs: $WARMUP_RUNS")
    println(s"Benchmark Runs: $BENCHMARK_RUNS")

    val allResults = DATASETS.flatMap {
      case (events, unique) =>
        benchmarkDataset(events, unique)
    }

    saveResults(allResults)

    println("\n" + "=" * 75)
    println("FINAL SUMMARY")
    println("=" * 75)

    println(
      f"${"Events"}%-12s" +
        f"${"Unique"}%-12s" +
        f"${"p"}%-6s" +
        f"${"Estimate"}%-12s" +
        f"${"Error %"}%-12s" +
        f"${"Time ms"}%-12s" +
        f"${"Memory"}%-12s"
    )

    allResults.foreach { r =>
      println(
        f"${r.totalEvents}%-12d" +
          f"${r.actualUnique}%-12d" +
          f"${r.precision}%-6d" +
          f"${r.estimatedUnique}%-12d" +
          f"${r.relativeErrorPercent}%-12.4f" +
          f"${r.medianTimeMs}%-12.3f" +
          f"${r.registerMemoryBytes}%-12d"
      )
    }

    println("\nBenchmark completed successfully.")
  }
}
