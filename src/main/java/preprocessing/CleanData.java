package preprocessing;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.*;
import static org.apache.spark.sql.functions.*;

public class CleanData {

    private final String[] illegalColumns = {
        "ArrTime",
        "ActualElapsedTime",
        "AirTime",
        "TaxiIn",
        "Diverted",
        "CarrierDelay",
        "WeatherDelay",
        "NASDelay",
        "SecurityDelay",
        "LateAircraftDelay"};
    
    public Dataset<Row> removeIllegalColumns(Dataset<Row> data) {
        return data.drop(illegalColumns);

    }

    public Dataset<Row> convertToHours(Dataset<Row> data){
        Dataset<Row> newData = data.withColumn("DepTime",col("DepTime").cast("integer"));
        return newData.withColumn("DepTime", 
        when(col("DepTime").lt(130), 1)
        .when(col("DepTime").lt(230), 2)
        .when(col("DepTime").lt(330), 3)
        .when(col("DepTime").lt(430), 4)
        .when(col("DepTime").lt(530), 5)
        .when(col("DepTime").lt(630), 6)
        .when(col("DepTime").lt(730), 7)
        .when(col("DepTime").lt(830), 8)
        .when(col("DepTime").lt(930), 9)
        .when(col("DepTime").lt(1030), 10)
        .when(col("DepTime").lt(1130), 11)
        .when(col("DepTime").lt(1230), 12)
        .when(col("DepTime").lt(1330), 13)
        .when(col("DepTime").lt(1430), 14)
        .when(col("DepTime").lt(1530) , 15)
        .when(col("DepTime").lt(1630), 16)
        .when(col("DepTime").lt(1730) , 17)
        .when(col("DepTime").lt(1830), 18)
        .when(col("DepTime").lt(1930), 19)
        .when(col("DepTime").lt(2030), 20)
        .when(col("DepTime").lt(2130), 21)
        .when(col("DepTime").lt(2230), 22)
        .when(col("DepTime").lt(2330), 23)
        .when(col("DepTime").lt(2430), 24)
        .otherwise(null));
    }

    public Dataset<Row> convertColumnToInteger(Dataset<Row> data, String col) {
        return data.withColumn(col, col(col).cast("integer"));
    }

}
