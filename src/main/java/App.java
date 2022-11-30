/* SimpleApp.java */
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class App {
  public static void main(String[] args) {

    String csvFileLocation = "src/main/java/resources/";

    SparkSession spark = SparkSession.builder().appName("Flight delay application").config("spark.master", "local").getOrCreate();
    spark.sparkContext().setLogLevel("ERROR");

    Dataset<Row> airports = spark.read().csv(csvFileLocation + "airports.csv").cache();
    Dataset<Row> carriers = spark.read().csv(csvFileLocation + "carriers.csv").cache();
    Dataset<Row> planeData = spark.read().csv(csvFileLocation + "plane-data.csv").cache();

    System.out.println("Number of rows in airports: " + airports.count());
    System.out.println("Number of rows in carriers: " + carriers.count());
    System.out.println("Number of rows in planeData: " + planeData.count());

    spark.stop();
  }
}