import org.apache.spark.{SparkConf, SparkContext}
import scala.io.Source
import scala.util.Using

final case class Student(id: String, name: String, department: String, semester: Int, marks: Double)

object StudentPerformance {
  def main(args: Array[String]): Unit = {
    val path = args.headOption.getOrElse("data/students.csv")
    val students = Using.resource(Source.fromFile(path, "UTF-8")) { source =>
      val lines = source.getLines()
      require(lines.next() == "student_id,name,department,semester,marks", "Unexpected CSV header")
      lines.filter(_.nonEmpty).map { line =>
        val row = line.split(",", -1)
        require(row.length == 5, s"Expected five columns in: $line")
        val student = Student(row(0), row(1), row(2), row(3).toInt, row(4).toDouble)
        require(student.semester > 0 && student.marks >= 0 && student.marks <= 100,
          s"Invalid semester or marks for ${student.id}")
        student
      }.toVector
    }
    require(students.nonEmpty, "Supply at least one student record")

    val conf = new SparkConf().setAppName("Student Academic Performance")
    if (!conf.contains("spark.master")) conf.setMaster("local[2]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")
    try {
      val records = sc.parallelize(students, 4)
      println(s"Input rows: ${students.size}, partitions: ${records.getNumPartitions}")
      println("All records")
      records.collect().foreach(println)

      sc.setJobGroup("high-scorers", "Select students with marks greater than 75")
      val visited = sc.longAccumulator("Students checked by the filter")
      val highScorers = records.filter { student =>
        visited.add(1)
        student.marks > 75
      }.map(student => f"${student.id} ${student.name} (${student.department}) ${student.marks}%.1f")
      println(s"Before collect: ${visited.value} students checked")
      println("Scores above 75")
      val highRows = highScorers.collect()
      highRows.foreach(println)
      println(s"After collect: ${visited.value} students checked, ${highRows.length} passed")
      sc.clearJobGroup()

      sc.setJobGroup("department-counts", "Count students in each department")
      val counts = records.map(student => student.department -> 1).reduceByKey(_ + _)
      println("Department count lineage")
      println(counts.toDebugString)
      println("Students per department")
      counts.collect().sortBy(_._1).foreach { case (department, count) =>
        println(s"$department: $count")
      }
      sc.clearJobGroup()

      val marks = records.map(_.marks)
      println(f"Mean marks: ${marks.mean()}%.2f")
      val highest = records.takeOrdered(1)(Ordering.by[Student, (Double, String)](student => (-student.marks, student.id))).head
      println(f"Highest marks: ${highest.name} (${highest.id}, ${highest.department}) ${highest.marks}%.1f")

      val sizes = records.mapPartitionsWithIndex { (index, partition) =>
        Iterator(index -> partition.size)
      }.collect().sortBy(_._1)
      println("Records processed per partition")
      sizes.foreach { case (index, size) => println(s"Partition $index: $size") }
    } finally {
      sc.stop()
    }
  }
}
