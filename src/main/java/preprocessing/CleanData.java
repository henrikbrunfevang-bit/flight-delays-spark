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

    
    private Dataset<Row> removeColumns(Dataset<Row> data, String [] columns) {
        return data.drop(columns);

    }

    private Dataset<Row> convertColumnToInteger(Dataset<Row> data, String col) {
        return data.withColumn(col, col(col).cast("integer"));
    }

    private Dataset<Row> renameColumn (Dataset<Row> data, String oldName, String newName) {
        return data.withColumnRenamed(oldName, newName);
    }

    private Dataset<Row> mergeDataset(Dataset<Row> flights, Dataset<Row> planeData, String column){
        return flights.join(planeData, column);
    }

    private Dataset<Row> createAircraftAge (Dataset<Row> data){
        data = data.withColumn("Aircraft_age", expr("year - plane_age"));
        return data.drop("year").drop("plane_age");
        
    }


    private Dataset<Row> convertToMonths(Dataset<Row> data){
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

    private Dataset<Row> convertToWeeks(Dataset<Row> data){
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

    private Dataset<Row> convertToHours(Dataset<Row> data){
        data = renameColumn(data, "DepTime", "HourOfDay");
        data = convertColumnToInteger(data, "HourOfDay");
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

    private Dataset<Row> removeNullValues(Dataset<Row> data){
        /* 
        for (String column: data.columns()){
            data
            .select(count(when(col(column).isNull(), column)))
            .show();
          }
          System.out.println(data.count());
          */

          data = data.na().drop();

          /* 
          for (String column: data.columns()){
            data
            .select(count(when(col(column).isNull(), column)))
            .show();
          }
           //System.out.println(data.count());
          */
          return data;
    
    }

    private Dataset<Row> cleanPlaneData(Dataset<Row> planeData) {
        return convertColumnToInteger(
                removeColumns(
                    planeData
                        .withColumnRenamed("tailnum", "TailNum")
                        .withColumnRenamed("year", "plane_age")
                        .withColumnRenamed("model", "Aircraft_model")
                    , filterPlaneColumns)
                , "plane_age");
    }

    private Dataset<Row> addStateOriginAndDest(Dataset<Row> data, Dataset<Row> airports) {
        Dataset<Row> relevantAirportData = airports.select("iata", "state");
        return data.join(relevantAirportData)
            .where(col("Origin").equalTo(col("iata")))
            .withColumnRenamed("state", "OState")
            .drop("iata")
            .join(relevantAirportData)
            .where(col("Dest").equalTo(col("iata")))
            .withColumnRenamed("state", "DState")
            .drop("iata");
    }

    public Dataset<Row> cleanDataset(Dataset<Row> flights, Dataset<Row> airports, Dataset<Row> carriers, Dataset<Row> planeData){
        flights = removeColumns(flights, illegalColumns);
        flights = removeColumns(flights, filterFlightsColumns);
        flights = convertColumnToInteger(flights, "Year");
        flights = flights
            .filter(col("Cancelled").equalTo("0"))
            .drop("Cancelled");

        planeData = cleanPlaneData(planeData);
        Dataset<Row> mergedDataset = mergeDataset(flights, planeData, "TailNum");

        mergedDataset = convertToMonths(mergedDataset);
        mergedDataset = convertToWeeks(mergedDataset);
        mergedDataset = convertToHours(mergedDataset);
        mergedDataset = createAircraftAge(mergedDataset);
        mergedDataset = addStateOriginAndDest(mergedDataset, airports);
        mergedDataset = removeNullValues(mergedDataset);

        mergedDataset = convertColumnToInteger(mergedDataset, "Distance");
        mergedDataset = convertColumnToInteger(mergedDataset, "CRSElapsedTime");
        mergedDataset = convertColumnToInteger(mergedDataset, "TaxiOut");
        mergedDataset = convertColumnToInteger(mergedDataset, "ArrDelay");
        mergedDataset = convertColumnToInteger(mergedDataset, "DepDelay");
        mergedDataset = convertColumnToInteger(mergedDataset, "Aircraft_age");

        return mergedDataset;
    }

}
