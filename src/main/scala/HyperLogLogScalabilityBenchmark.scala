
import scala.collection.mutable
import java.io.PrintWriter
import java.io.File
import java.lang.management.ManagementFactory

object HyperLogLogScalabilityBenchmark {

  // ==========================================
  // Configuration
  // ==========================================

  private val PRECISION = 12
  private val REGISTER_COUNT = 1 << PRECISION

  private val WARMUP_RUNS = 1
  private val BENCHMARK_RUNS = 3

  private val OUTPUT_FILE =
    "outputs/hll-scalability-results.csv"

  // ==========================================
  // Experiment Configuration
  // ==========================================

  case class Experiment(
                         totalEvents: Int,
                         uniqueEditors: Int
                       )

  private val experiments = Seq(
    Experiment(10000, 1000),
    Experiment(100000, 10000),
    Experiment(500000, 50000),
    Experiment(1000000, 100000)
  )

  // ==========================================
  // Result Model
  // ==========================================

  case class BenchmarkResult(
                              totalEvents: Int,
                              actualUnique: Long,
                              exactEstimate: Long,
                              hllEstimate: Long,
                              absoluteError: Long,
                              relativeErrorPercent: Double,
                              exactTimeMs: Double,
                              hllTimeMs: Double,
                              exactMemoryBytes: Long,
                              hllHeapDeltaBytes: Long,
                              hllRegisterMemoryBytes: Long
                            )

  // ==========================================
  // Utility: Force Garbage Collection
  // ==========================================

  private def forceGC(): Unit = {
    System.gc()
    Thread.sleep(300)
  }

  private def usedHeapMemory: Long = {
    val runtime = Runtime.getRuntime
    runtime.totalMemory() - runtime.freeMemory()
  }

  // ==========================================
  // Utility: Median
  // ==========================================

  private def median(values: Seq[Double]): Double = {
    val sorted = values.sorted

    if (sorted.isEmpty) {
      0.0
    } else if (sorted.length % 2 == 1) {
      sorted(sorted.length / 2)
    } else {
      (
        sorted(sorted.length / 2 - 1) +
          sorted(sorted.length / 2)
        ) / 2.0
    }
  }

  // ==========================================
  // Generate Dataset
  // ==========================================

  private def generateDataset(
                               totalEvents: Int,
                               uniqueEditors: Int
                             ): Array[String] = {

    Array.tabulate(totalEvents) { i =>
      "editor_" + (i % uniqueEditors)
    }
  }

  // ==========================================
  // Exact Counting
  // ==========================================

  private def runExact(
                        dataset: Array[String]
                      ): (Long, Double) = {

    val start = System.nanoTime()

    val exactSet = mutable.HashSet.empty[String]

    dataset.foreach { username =>
      exactSet.add(username)
    }

    val count = exactSet.size.toLong

    val end = System.nanoTime()

    val elapsedMs = (end - start) / 1e6

    (count, elapsedMs)
  }

  // ==========================================
  // HyperLogLog Counting
  // ==========================================

  private def runHLL(
                      dataset: Array[String]
                    ): (Long, Double, Long) = {

    val start = System.nanoTime()

    val hll = new HyperLogLog.Sketch(PRECISION)

    dataset.foreach { username =>
      hll.add(username)
    }

    val estimate = hll.estimate().toLong

    val registerMemory = hll.memoryUsageBytes

    val end = System.nanoTime()

    val elapsedMs = (end - start) / 1e6

    (estimate, elapsedMs, registerMemory)
  }

  // ==========================================
  // Measure Exact Heap Delta
  // ==========================================

  private def measureExactMemory(
                                  dataset: Array[String]
                                ): Long = {

    forceGC()

    val before = usedHeapMemory

    val exactSet = mutable.HashSet.empty[String]

    dataset.foreach { username =>
      exactSet.add(username)
    }

    val after = usedHeapMemory

    // Keep the structure reachable until after measurement.
    val keepAlive = exactSet.size

    math.max(0L, after - before)
  }

  // ==========================================
  // Measure HLL Heap Delta
  // ==========================================

  private def measureHLLMemory(
                                dataset: Array[String]
                              ): Long = {

    forceGC()

    val before = usedHeapMemory

    val hll = new HyperLogLog.Sketch(PRECISION)

    dataset.foreach { username =>
      hll.add(username)
    }

    val after = usedHeapMemory

    // Keep the structure reachable until after measurement.
    val keepAlive = hll.estimate()

    math.max(0L, after - before)
  }

  // ==========================================
  // Run One Experiment
  // ==========================================

  private def runExperiment(
                             experiment: Experiment
                           ): BenchmarkResult = {

    println("\n------------------------------------------")
    println(s"Events: ${experiment.totalEvents}")
    println(s"Expected Unique Editors: ${experiment.uniqueEditors}")
    println("------------------------------------------")

    val dataset = generateDataset(
      experiment.totalEvents,
      experiment.uniqueEditors
    )

    // --------------------------------------
    // Warmup
    // --------------------------------------

    println("Running warmup...")

    for (_ <- 0 until WARMUP_RUNS) {
      runExact(dataset)
      runHLL(dataset)
    }

    // --------------------------------------
    // Exact Benchmark
    // --------------------------------------

    println("Benchmarking Exact Counting...")

    val exactTimes = mutable.ArrayBuffer[Double]()
    var exactCount = 0L

    for (i <- 1 to BENCHMARK_RUNS) {

      val (count, time) = runExact(dataset)

      exactCount = count
      exactTimes += time

      println(
        f"Exact Run $i%d: Count=$count%d, Time=$time%.3f ms"
      )
    }

    val exactMedianTime = median(exactTimes.toSeq)

    // --------------------------------------
    // HLL Benchmark
    // --------------------------------------

    println("\nBenchmarking HyperLogLog...")

    val hllTimes = mutable.ArrayBuffer[Double]()
    var hllEstimate = 0L
    var registerMemory = 0L

    for (i <- 1 to BENCHMARK_RUNS) {

      val (estimate, time, memory) = runHLL(dataset)

      hllEstimate = estimate
      registerMemory = memory
      hllTimes += time

      println(
        f"HLL Run $i%d: Estimate=$estimate%d, Time=$time%.3f ms"
      )
    }

    val hllMedianTime = median(hllTimes.toSeq)

    // --------------------------------------
    // Memory Benchmark
    // --------------------------------------

    println("\nMeasuring memory consumption...")

    val exactMemory = measureExactMemory(dataset)

    val hllHeapMemory = measureHLLMemory(dataset)

    // --------------------------------------
    // Accuracy
    // --------------------------------------

    val absoluteError =
      math.abs(exactCount - hllEstimate)

    val relativeError =
      if (exactCount > 0) {
        absoluteError.toDouble / exactCount * 100.0
      } else {
        0.0
      }

    // --------------------------------------
    // Display
    // --------------------------------------

    println("\nRESULTS")

    println(s"Total Events: ${experiment.totalEvents}")
    println(s"Exact Unique: $exactCount")
    println(s"HLL Estimate: $hllEstimate")
    println(s"Absolute Error: $absoluteError")
    println(f"Relative Error: $relativeError%.4f%%")

    println(f"Exact Median Time: $exactMedianTime%.3f ms")
    println(f"HLL Median Time: $hllMedianTime%.3f ms")

    println(s"Exact Heap Delta: $exactMemory bytes")
    println(s"HLL Heap Delta: $hllHeapMemory bytes")
    println(s"HLL Register Memory: $registerMemory bytes")

    BenchmarkResult(
      totalEvents = experiment.totalEvents,
      actualUnique = experiment.uniqueEditors.toLong,
      exactEstimate = exactCount,
      hllEstimate = hllEstimate,
      absoluteError = absoluteError,
      relativeErrorPercent = relativeError,
      exactTimeMs = exactMedianTime,
      hllTimeMs = hllMedianTime,
      exactMemoryBytes = exactMemory,
      hllHeapDeltaBytes = hllHeapMemory,
      hllRegisterMemoryBytes = registerMemory
    )
  }

  // ==========================================
  // Save Results to CSV
  // ==========================================

  private def saveResults(
                           results: Seq[BenchmarkResult]
                         ): Unit = {

    val output = new File(OUTPUT_FILE)

    output.getParentFile.mkdirs()

    val writer = new PrintWriter(output)

    try {

      writer.println(
        "TotalEvents,ActualUnique,ExactCount,HLL_Estimate," +
          "AbsoluteError,RelativeErrorPercent," +
          "ExactTimeMs,HLLTimeMs," +
          "ExactHeapBytes,HLLHeapDeltaBytes,HLLRegisterBytes"
      )

      results.foreach { r =>

        writer.println(
          s"${r.totalEvents}," +
            s"${r.actualUnique}," +
            s"${r.exactEstimate}," +
            s"${r.hllEstimate}," +
            s"${r.absoluteError}," +
            s"${r.relativeErrorPercent}," +
            s"${r.exactTimeMs}," +
            s"${r.hllTimeMs}," +
            s"${r.exactMemoryBytes}," +
            s"${r.hllHeapDeltaBytes}," +
            s"${r.hllRegisterMemoryBytes}"
        )
      }

    } finally {
      writer.close()
    }

    println(s"\nCSV saved to: ${output.getAbsolutePath}")
  }

  // ==========================================
  // Main
  // ==========================================

  def main(args: Array[String]): Unit = {

    println("\n==========================================")
    println(" HYPERLOGLOG SCALABILITY BENCHMARK")
    println(" Exact Counting vs HyperLogLog")
    println("==========================================")

    println(s"Precision: $PRECISION")
    println(s"Registers: $REGISTER_COUNT")
    println(s"Warmup Runs: $WARMUP_RUNS")
    println(s"Benchmark Runs: $BENCHMARK_RUNS")

    val results = experiments.map { experiment =>
      runExperiment(experiment)
    }

    // ======================================
    // Final Summary
    // ======================================

    println("\n\n==========================================")
    println(" FINAL SCALABILITY RESULTS")
    println("==========================================")

    println(
      f"${"Events"}%-12s" +
        f"${"Exact"}%-12s" +
        f"${"HLL"}%-12s" +
        f"${"Error %"}%-12s" +
        f"${"Exact ms"}%-12s" +
        f"${"HLL ms"}%-12s"
    )

    results.foreach { r =>

      println(
        f"${r.totalEvents}%-12d" +
          f"${r.exactEstimate}%-12d" +
          f"${r.hllEstimate}%-12d" +
          f"${r.relativeErrorPercent}%-12.3f" +
          f"${r.exactTimeMs}%-12.3f" +
          f"${r.hllTimeMs}%-12.3f"
      )
    }

    // ======================================
    // Save CSV
    // ======================================

    saveResults(results)

    println("\n==========================================")
    println(" BENCHMARK COMPLETED SUCCESSFULLY")
    println("==========================================")
  }
}
