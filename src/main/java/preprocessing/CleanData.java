package preprocessing;

import java.util.Arrays;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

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
}
