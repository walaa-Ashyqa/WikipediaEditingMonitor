
import scala.collection.mutable

object HyperLogLog {

  class Sketch(val precision: Int = 12) extends Serializable {

    require(
      precision >= 4 && precision <= 16,
      "Precision must be between 4 and 16"
    )

    private val p: Int = precision
    private val m: Int = 1 << p

    private val registers: Array[Byte] = Array.fill(m)(0)

    private val alpha: Double = {
      if (m == 16) 0.673
      else if (m == 32) 0.697
      else if (m == 64) 0.709
      else 0.7213 / (1.0 + 1.079 / m)
    }

    // 64-bit FNV-1a hash
    // 64-bit FNV-1a hash with avalanche mixing
    private def hash64(value: String): Long = {

      val offsetBasis = 0xcbf29ce484222325L
      val prime = 0x100000001b3L

      var hash = offsetBasis

      val bytes = value.getBytes("UTF-8")

      var i = 0

      while (i < bytes.length) {
        hash ^= (bytes(i).toLong & 0xffL)
        hash *= prime
        i += 1
      }

      // Avalanche mixing (SplitMix64 finalizer)
      hash ^= (hash >>> 30)
      hash *= 0xbf58476d1ce4e5b9L

      hash ^= (hash >>> 27)
      hash *= 0x94d049bb133111ebL

      hash ^= (hash >>> 31)

      hash
    }
    // Add an item to the HyperLogLog sketch
    def add(value: String): Unit = {

      require(value != null, "Value cannot be null")

      val hash = hash64(value)

      // Register index: first p bits
      val index = ((hash >>> (64 - p)).toInt) & (m - 1)

      // Remaining bits determine rank
      val remaining = hash << p

      val rank = math.min(
        java.lang.Long.numberOfLeadingZeros(remaining) + 1,
        64 - p + 1
      )

      // Update register
      if (rank > registers(index).toInt) {
        registers(index) = rank.toByte
      }
    }

    // Estimate the number of unique elements
    def estimate(): Long = {

      var sum = 0.0
      var zeroRegisters = 0

      var i = 0

      while (i < m) {

        val registerValue = registers(i).toInt

        sum += math.pow(2.0, -registerValue)

        if (registerValue == 0) {
          zeroRegisters += 1
        }

        i += 1
      }

      // Raw HyperLogLog estimate
      val rawEstimate =
        alpha * m.toDouble * m.toDouble / sum

      // Small-range correction: Linear Counting
      val correctedEstimate =
        if (rawEstimate <= 2.5 * m && zeroRegisters > 0) {

          m * math.log(m.toDouble / zeroRegisters)

        } else {

          rawEstimate
        }

      math.max(0L, math.round(correctedEstimate))
    }

    // Merge another sketch with the same precision
    def merge(other: Sketch): Unit = {

      require(
        this.precision == other.precision,
        "Cannot merge sketches with different precision"
      )

      var i = 0

      while (i < m) {

        if (other.registers(i) > this.registers(i)) {
          this.registers(i) = other.registers(i)
        }

        i += 1
      }
    }

    // Theoretical register memory usage
    def memoryUsageBytes: Long = {
      registers.length.toLong * 1L
    }

    def registerCount: Int = m

    def relativeError: Double = {
      1.04 / math.sqrt(m.toDouble)
    }

    def getRegisters: Array[Byte] = {
      registers.clone()
    }
    // Restore registers from Spark state
    def loadRegisters(values: Array[Byte]): Unit = {

      require(
        values.length == m,
        "Invalid register array size"
      )

      var i = 0

      while (i < m) {

        require(
          values(i) >= 0 && values(i) <= 64 - p + 1,
          "Invalid register value"
        )

        registers(i) = values(i)

        i += 1
      }
    }

    def reset(): Unit = {
      java.util.Arrays.fill(registers, 0.toByte)
    }

  }

  // Simple standalone test
  def main(args: Array[String]): Unit = {

    println("====================================")
    println(" HyperLogLog - Initial Test")
    println("====================================")

    val hll = new Sketch(precision = 12)

    val exactUsers = mutable.Set[String]()

    val numberOfUsers = 100000

    val startTime = System.nanoTime()

    var i = 1

    while (i <= numberOfUsers) {

      val username = s"user_$i"

      hll.add(username)

      exactUsers.add(username)

      i += 1
    }

    val endTime = System.nanoTime()

    val exactCount = exactUsers.size
    val estimatedCount = hll.estimate()

    val absoluteError =
      math.abs(exactCount - estimatedCount).toDouble

    val relativeError =
      absoluteError / exactCount.toDouble * 100.0

    val executionTime =
      (endTime - startTime) / 1e6

    println(s"Precision: ${hll.precision}")
    println(s"Registers: ${hll.registerCount}")

    println("------------------------------------")

    println(s"Exact Unique Users: $exactCount")
    println(s"HLL Estimated Users: $estimatedCount")

    println("------------------------------------")

    println(f"Absolute Error: $absoluteError%.0f")
    println(f"Relative Error: $relativeError%.4f%%")

    println(f"Expected Relative Error: ${hll.relativeError * 100}%.4f%%")

    println(f"Execution Time: $executionTime%.2f ms")

    println(s"Register Memory: ${hll.memoryUsageBytes} bytes")

    println("====================================")
    println(" Test Completed")
    println("====================================")
  }
}
