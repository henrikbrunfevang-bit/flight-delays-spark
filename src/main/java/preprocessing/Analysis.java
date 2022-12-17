package preprocessing;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;


public class Analysis {

    public Dataset<Row> StatisticalSummary(Dataset<Row> data){
           // Calculate univariate statistics for each column
            Dataset<Row> stats = data.summary();
            // Print the statistics for each column
            return stats;
  }
        
    }
    

