package it.polito.bigdata.hadoop.lab;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Lab 4 - Mapper 1
 * Reads CSV lines, emits: (UserId, "ProductId:Score")
 */
class MapperBigData1 extends Mapper<
                    LongWritable, // Input key type
                    Text,         // Input value type
                    Text,         // Output key type  -> UserId
                    Text> {       // Output value type -> "ProductId:Score"

    protected void map(
            LongWritable key,
            Text value,
            Context context) throws IOException, InterruptedException {

        String line = value.toString();

        // Skip header
        if (line.startsWith("Id,")) return;

        // Format: Id,ProductId,UserId,ProfileName,...,Score,...
        String[] fields = line.split(",");
        if (fields.length < 7) return;

        String productId = fields[1].trim();
        String userId    = fields[2].trim();
        String scoreStr  = fields[6].trim();

        if (productId.isEmpty() || userId.isEmpty() || scoreStr.isEmpty()) return;

        try {
            Double.parseDouble(scoreStr);
        } catch (NumberFormatException e) {
            return;
        }

        // key=UserId, value="ProductId:Score"
        context.write(new Text(userId), new Text(productId + ":" + scoreStr));
    }
}
