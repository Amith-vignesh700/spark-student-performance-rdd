# Student academic performance using Spark RDDs

Assignment 1 · Scala · Apache Spark 4.0.2

## Run the program

Install Java 17 or 21, sbt, and the Scala 2.13 build of Apache Spark 4.0.2. Run these commands from the repository root.

```sh
sbt package
spark-submit --class StudentPerformance --master 'local[2]' target/scala-2.13/student-performance_2.13-1.0.jar
```

An optional application argument overrides `data/students.csv`. This teaching CSV contains fictional student records with five columns. The driver reads the small CSV, constructs typed `Student` objects, and parallelizes them as an RDD with four partitions.

## Results

The dataset contains 20 students across four departments. Twelve scored above 75, and the record with exactly 75 was excluded. Mean marks were 79.48. Tara (S008, CSE) had the highest score, 97. The department counts were AI and DS 5, CSE 5, ECE 4, and Mechanical 6.

## Transformations, actions, and the DAG

The high-scorer query uses `filter` and `map`. These transformations build lineage. The accumulator shows zero students visited before `collect` and records visits when the filter runs. In a cluster with retries, accumulator updates made inside transformations can be repeated.

The department query maps each student to a `(department, 1)` pair. `reduceByKey` combines counts within each input partition, then shuffles the partial counts so that the same department reaches one destination partition. The `ShuffledRDD` in the printed lineage marks this stage dependency. Spark can pipeline narrow transformations such as `map` and `filter` within a stage.

Actions such as `collect`, `mean`, and `takeOrdered` trigger jobs. The driver schedules stages according to their dependencies and sends one task per partition in each stage to executor slots. This run used four input partitions and two concurrent local task slots. In a cluster, the slots can reside on multiple worker machines. The last section of [the execution output](results/output.txt) reports how the input records were divided. Because the sample fits in driver memory, the program collects the records for display.
