package preprocessing;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;


public class Analysis {
    public Dataset<Row> StatisticalSummary(Dataset<Row> data){
           // Calculate univariate statistics for each column
            Dataset<Row> numerical_stats = data.drop("TailNum","Month", "DayOfMonth", "DayOfWeek", "HourOfDay", "UniqueCarrier", "Aircraft_model", "OState", "DState", "Origin", "Destination");
            Dataset<Row> stats = numerical_stats.summary();
            // Print the statistics for each column
            return stats;
  }
        
    }
    

