import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
 
public class SupplyChainMapper
    extends Mapper<LongWritable, Text, Text, Text> {
    @Override
    public void map(LongWritable key, Text value,
                    Context context)
                    throws IOException, InterruptedException {
        String line = value.toString();
	if (line.trim().isEmpty()) {
    return;
}
 
        // Skip the header row
        if (line.startsWith("Product type")) {
            return;
        }
        String[] columns = line.split("\t", -1);
        if (columns.length == 24) {
            try {
                String productType = columns[0].trim();
 
                int productsSold =
                    Integer.parseInt(columns[4].trim());
                double revenue =
                    Double.parseDouble(columns[5].trim());
 
                double manufacturingCost =
                    Double.parseDouble(columns[18].trim());
 
                String result = productsSold + "," +
                                revenue + "," +
                                manufacturingCost;
 
                context.write(new Text(productType),
                              new Text(result));
 
            } catch (NumberFormatException e) {
                context.getCounter("Data Quality",
                                   "Invalid Records").increment(1);
            }
        } else {
            context.getCounter("Data Quality",
 
                               "Invalid Records").increment(1);
        }
    }
}
