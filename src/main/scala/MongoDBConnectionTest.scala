
object MongoDBConnectionTest {

  def main(args: Array[String]): Unit = {

    println("Testing MongoDB connection...")

    MongoDBWriter.initialize()

    println("MongoDB connection test completed.")
  }
}
