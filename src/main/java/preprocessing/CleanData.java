package preprocessing;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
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
    
    private final String[] filterFlightsColumns = {
        "CRSDepTime",
        "CRSArrTime",
        "FlightNum",
        "ArrDelay",
        "DepDelay",
        "CancellationCode",
        "aircraft_type"
    };
    
    private final String [] filterPlaneColumns = {
        "type",
        "manufacturer",
        "issue_date",
        "status",
        "aircraft_type",
        "engine_type"
    };

    
    public Dataset<Row> removeIllegalColumns(Dataset<Row> data) {
        return data.drop(illegalColumns);

    }

    public Dataset<Row> filterFlightColumns(Dataset<Row> data){
        return data.drop(filterFlightsColumns);
    }

    public Dataset<Row> filterPlaneDataColumns(Dataset<Row> data) {
        return data.drop(filterPlaneColumns);
    }

    public Dataset<Row> mergeDataset(Dataset<Row> dataset1, Dataset<Row> dataset2){
        dataset2 = dataset2.withColumnRenamed("tailnum", "TailNum");
        dataset2 = dataset2.withColumnRenamed("year", "plane_age");
        dataset2 = dataset2.withColumnRenamed("model", "Aircraft_model");
        return dataset1.join(dataset2, "TailNum");
    }

    public Dataset<Row> convertToMonths(Dataset<Row> data){

        /* 
        Maybe faster to use a HashMap?

        HashMap<Integer, String> monthMap = new HashMap<Integer, String>();
        monthMap.put(1, "January");
        monthMap.put(2, "February");
        monthMap.put(3, "March");
        monthMap.put(4, "April");
        monthMap.put(5, "May");
        monthMap.put(6, "June");
        monthMap.put(7, "July");
        monthMap.put(8, "August");
        monthMap.put(9, "September");
        monthMap.put(10, "October");
        monthMap.put(11, "November");
        monthMap.put(12, "December");
        */
        return data.withColumn("Month", 
         when(data.col("Month").equalTo(1), "January")
        .when(data.col("Month").equalTo(2), "February")
        .when(data.col("Month").equalTo(3), "March")
        .when(data.col("Month").equalTo(4), "April")
        .when(data.col("Month").equalTo(5), "May")
        .when(data.col("Month").equalTo(6), "June")
        .when(data.col("Month").equalTo(7), "July")
        .when(data.col("Month").equalTo(8), "August")
        .when(data.col("Month").equalTo(9), "September")
        .when(data.col("Month").equalTo(10), "October")
        .when(data.col("Month").equalTo(11), "November")
        .when(data.col("Month").equalTo(12), "December")
        .otherwise(null));
    }

    public Dataset<Row> convertToWeeks(Dataset<Row> data){
        return data.withColumn("DayOfWeek", 
         when(data.col("DayOfWeek").equalTo(1), "Monday")
        .when(data.col("DayOfWeek").equalTo(2), "Tuesday")
        .when(data.col("DayOfWeek").equalTo(3), "Wednesday")
        .when(data.col("DayOfWeek").equalTo(4), "Thursday")
        .when(data.col("DayOfWeek").equalTo(5), "Friday")
        .when(data.col("DayOfWeek").equalTo(6), "Saturday")
        .when(data.col("DayOfWeek").equalTo(7), "Sunday")
        .otherwise(null));
    }

    public Dataset<Row> convertToHours(Dataset<Row> data){
        data = data.withColumnRenamed("DepTime", "HourOfDay");
        data = data.withColumn("HourOfDay",col("HourOfDay").cast("integer"));
        data = data.withColumn("HourOfDay", 
        when(col("HourOfDay").lt(130), 1)
        .when(col("HourOfDay").lt(230), 2)
        .when(col("HourOfDay").lt(330), 3)
        .when(col("HourOfDay").lt(430), 4)
        .when(col("HourOfDay").lt(530), 5)
        .when(col("HourOfDay").lt(630), 6)
        .when(col("HourOfDay").lt(730), 7)
        .when(col("HourOfDay").lt(830), 8)
        .when(col("HourOfDay").lt(930), 9)
        .when(col("HourOfDay").lt(1030), 10)
        .when(col("HourOfDay").lt(1130), 11)
        .when(col("HourOfDay").lt(1230), 12)
        .when(col("HourOfDay").lt(1330), 13)
        .when(col("HourOfDay").lt(1430), 14)
        .when(col("HourOfDay").lt(1530) , 15)
        .when(col("HourOfDay").lt(1630), 16)
        .when(col("HourOfDay").lt(1730) , 17)
        .when(col("HourOfDay").lt(1830), 18)
        .when(col("HourOfDay").lt(1930), 19)
        .when(col("HourOfDay").lt(2030), 20)
        .when(col("HourOfDay").lt(2130), 21)
        .when(col("HourOfDay").lt(2230), 22)
        .when(col("HourOfDay").lt(2330), 23)
        .when(col("HourOfDay").lt(2430), 24)
        .otherwise(null));
    
        return data.withColumn("HourOfDay",col("HourOfDay").cast("string"));
    }

    public Dataset<Row> createAircraftAge (Dataset<Row> data){
        data = data.withColumn("Year",col("Year").cast("integer"));
        data = data.withColumn("year", col("year").cast("integer"));
        data = data.withColumn("Aircraft_age", expr("year - plane_age"));
        return data.drop("year").drop("plane_age");
        
    }

    public Dataset<Row> cleanDataset(Dataset<Row> dataset1, Dataset<Row> dataset2){
        dataset1 = removeIllegalColumns(dataset1);
        dataset1 = filterFlightColumns(dataset1);
        dataset2 = filterPlaneDataColumns(dataset2);

        Dataset<Row> mergedDataset = mergeDataset(dataset1, dataset2);

        mergedDataset = convertToMonths(mergedDataset);
        mergedDataset = convertToWeeks(mergedDataset);
        mergedDataset = convertToHours(mergedDataset);
        mergedDataset = createAircraftAge(mergedDataset);

        return mergedDataset;
    }

    public Dataset<Row> convertColumnToInteger(Dataset<Row> data, String col) {
        return data.withColumn(col, col(col).cast("integer"));
    }

}
