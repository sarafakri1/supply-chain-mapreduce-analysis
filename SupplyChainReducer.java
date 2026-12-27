import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
 
public class SupplyChainReducer
    extends Reducer<Text, Text, Text, Text> {
@Override
    public void reduce(Text key, Iterable<Text> values,
                       Context context)
                       throws IOException, InterruptedException {
 
        long totalProductsSold = 0;
        double totalRevenue = 0.0;
        double totalManufacturingCost = 0.0;
        int count = 0;
 
        for (Text value : values) {
 
            String[] data = value.toString().split(",");
            totalProductsSold += Long.parseLong(data[0]);
            totalRevenue += Double.parseDouble(data[1]);
            totalManufacturingCost += Double.parseDouble(data[2]);
 
            count++;
        }
        double averageManufacturingCost = 0.0;
 
        if (count > 0) {
            averageManufacturingCost =
                totalManufacturingCost / count;
        }
 
        String result = String.format(
            java.util.Locale.US,
            "Total Products Sold: %d, Total Revenue: %.2f, " +
            "Average Manufacturing Cost: %.2f",
            totalProductsSold,
            totalRevenue,
            averageManufacturingCost
        );
        context.write(key, new Text(result));
    }
}
