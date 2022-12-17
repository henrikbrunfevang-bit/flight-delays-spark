/* SimpleApp.java */
import org.apache.spark.sql.SparkSession;
import preprocessing.Analysis;
import preprocessing.CleanData;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.mllib.*;


public class App {
  public static void main(String[] args) {

    String csvFileLocation = "src/main/java/resources/";
    SparkSession spark = SparkSession.builder().appName("Flight delay application").config("spark.master", "local").getOrCreate();
    spark.sparkContext().setLogLevel("ERROR");
    Dataset<Row> flights = spark.read().option("header", true).csv(csvFileLocation + "2008.csv").cache();
    Dataset<Row> airports = spark.read().option("header", true).csv(csvFileLocation + "airports.csv").cache();
    Dataset<Row> carriers = spark.read().option("header", true).csv(csvFileLocation + "carriers.csv").cache();
    Dataset<Row> planeData = spark.read().option("header", true).csv(csvFileLocation + "plane-data.csv").cache();


    CleanData cleaner = new CleanData();
    Analysis analysis = new Analysis();
    Dataset<Row> mergeDataset = cleaner.cleanDataset(flights, planeData);
    mergeDataset.show(10);
    mergeDataset.printSchema();
    //analysis.StatisticalSummary(mergeDataset).show();
    spark.stop();

  }
}
