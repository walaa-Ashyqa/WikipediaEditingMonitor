
import scala.collection.mutable
import scala.util.Random

object HyperLogLogBenchmark {

  // Benchmark configuration
  val TOTAL_EVENTS = 100000
  val UNIQUE_EDITORS = 10000
  val PRECISION = 12
  val WARMUP_RUNS = 2
  val BENCHMARK_RUNS = 5

  case class BenchmarkResult(
                              method: String,
                              estimatedCount: Long,
                              executionTimeMs: Double,
                              memoryBytes: Long,
                              errorPercent: Double
                            )

  // Generate simulated Wikipedia edit events
  def generateEvents(): Array[String] = {

    val random = new Random(42)

    Array.fill(TOTAL_EVENTS) {

      val editorId = random.nextInt(UNIQUE_EDITORS) + 1

      s"editor_$editorId"
    }
  }

  // Exact Counting using HashSet
  def runExactCounting(
                        events: Array[String]
                      ): (Long, Double, Long) = {

    val runtime = Runtime.getRuntime

    System.gc()
    Thread.sleep(100)

    val memoryBefore = runtime.totalMemory() - runtime.freeMemory()

    val startTime = System.nanoTime()

    val exactEditors = mutable.HashSet[String]()

    events.foreach { editor =>
      exactEditors.add(editor)
    }

    val executionTime =
      (System.nanoTime() - startTime) / 1e6

    val memoryAfter = runtime.totalMemory() - runtime.freeMemory()

    val memoryUsed = math.max(0L, memoryAfter - memoryBefore)

    (
      exactEditors.size.toLong,
      executionTime,
      memoryUsed
    )
  }

  // HyperLogLog Counting
  def runHyperLogLog(
                      events: Array[String]
                    ): (Long, Double, Long) = {

    val runtime = Runtime.getRuntime

    System.gc()
    Thread.sleep(100)

    val memoryBefore = runtime.totalMemory() - runtime.freeMemory()

    val startTime = System.nanoTime()

    val hll = new HyperLogLog.Sketch(PRECISION)

    events.foreach { editor =>
      hll.add(editor)
    }

    val estimatedCount = hll.estimate()

    val executionTime =
      (System.nanoTime() - startTime) / 1e6

    val memoryAfter = runtime.totalMemory() - runtime.freeMemory()

    // Register array memory only
    val memoryUsed = hll.memoryUsageBytes

    (
      estimatedCount,
      executionTime,
      memoryUsed
    )
  }

  // Calculate relative error
  def calculateError(
                      exact: Long,
                      estimated: Long
                    ): Double = {

    if (exact == 0) 0.0
    else {
      math.abs(exact - estimated).toDouble /
        exact.toDouble * 100.0
    }
  }

  def main(args: Array[String]): Unit = {

    println("================================================")
    println(" WIKIPEDIA EDITOR COUNTING BENCHMARK")
    println("================================================")

    println(s"Total Edit Events: $TOTAL_EVENTS")
    println(s"Expected Unique Editors: $UNIQUE_EDITORS")
    println(s"HLL Precision: $PRECISION")
    println(s"HLL Registers: ${1 << PRECISION}")

    // Generate the same dataset for both algorithms
    val events = generateEvents()

    println("\nDataset generated successfully.")

    // Warm-up JVM
    println("\nRunning JVM warm-up...")

    for (_ <- 1 to WARMUP_RUNS) {
      runExactCounting(events)
      runHyperLogLog(events)
    }

    // Benchmark Exact Counting
    println("\nRunning Exact Counting Benchmark...")

    val exactResults = (1 to BENCHMARK_RUNS).map { run =>

      val (count, time, memory) =
        runExactCounting(events)

      println(
        f"Exact Run $run: Count=$count, Time=$time%.2f ms"
      )

      (count, time, memory)
    }

    // Benchmark HyperLogLog
    println("\nRunning HyperLogLog Benchmark...")

    val hllResults = (1 to BENCHMARK_RUNS).map { run =>

      val (count, time, memory) =
        runHyperLogLog(events)

      println(
        f"HLL Run $run: Estimate=$count, Time=$time%.2f ms"
      )

      (count, time, memory)
    }

    // Calculate exact reference count
    val exactReference =
      events.toSet.size.toLong

    // Average execution times
    val exactAverageTime =
      exactResults.map(_._2).sum / BENCHMARK_RUNS

    val hllAverageTime =
      hllResults.map(_._2).sum / BENCHMARK_RUNS

    // Average HLL estimate
    val averageHllEstimate =
      math.round(
        hllResults.map(_._1).sum.toDouble / BENCHMARK_RUNS
      )

    val exactError =
      calculateError(exactReference, exactReference)

    val hllError =
      calculateError(exactReference, averageHllEstimate)

    // Memory information
    val exactAverageMemory =
      exactResults.map(_._3).sum / BENCHMARK_RUNS

    val hllMemory =
      new HyperLogLog.Sketch(PRECISION).memoryUsageBytes

    // Final results
    println("\n================================================")
    println(" FINAL BENCHMARK RESULTS")
    println("================================================")

    println(f"Actual Unique Editors: $exactReference")
    println()

    println("EXACT COUNTING")
    println(f"Average Time: $exactAverageTime%.2f ms")
    println(s"Approximate Heap Delta: $exactAverageMemory bytes")
    println(f"Relative Error: $exactError%.4f%%")

    println("\nHYPERLOGLOG")
    println(f"Average Estimate: $averageHllEstimate")
    println(f"Average Time: $hllAverageTime%.2f ms")
    println(s"Register Memory: $hllMemory bytes")
    println(f"Relative Error: $hllError%.4f%%")

    // Memory comparison
    println("\n================================================")
    println(" MEMORY COMPARISON")
    println("================================================")

    if (hllMemory > 0) {

      val memoryReduction =
        (1.0 - hllMemory.toDouble /
          math.max(1L, exactAverageMemory).toDouble) * 100.0

      println(f"Estimated Memory Reduction: $memoryReduction%.2f%%")
    }

    // Time comparison
    println("\n================================================")
    println(" PERFORMANCE COMPARISON")
    println("================================================")

    println(f"Exact Average Time: $exactAverageTime%.2f ms")
    println(f"HLL Average Time: $hllAverageTime%.2f ms")

    if (hllAverageTime < exactAverageTime) {
      println("HLL was faster in this benchmark.")
    } else {
      println("Exact Counting was faster in this benchmark.")
    }

    println("\n================================================")
    println(" BENCHMARK COMPLETED")
    println("================================================")
  }
}
