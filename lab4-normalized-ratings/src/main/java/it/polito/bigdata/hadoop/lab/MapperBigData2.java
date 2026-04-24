package it.polito.bigdata.hadoop.lab;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Lab 4 - Mapper 2
 * Reads Job1 output lines: "ProductId\tnormalizedScore"
 * Emits: (ProductId, normalizedScore)
 */
class MapperBigData2 extends Mapper<
                    LongWritable,   // Input key type
                    Text,           // Input value type
                    Text,           // Output key type  -> ProductId
                    DoubleWritable> // Output value type -> normalizedScore
{

    protected void map(
            LongWritable key,
            Text value,
            Context context) throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty()) return;

        // Job1 output: "ProductId\tnormalizedScore"
        String[] parts = line.split("\t");
        if (parts.length < 2) return;

        String productId = parts[0].trim();
        double normalizedScore;
        try {
            normalizedScore = Double.parseDouble(parts[1].trim());
        } catch (NumberFormatException e) {
            return;
        }

        context.write(new Text(productId), new DoubleWritable(normalizedScore));
    }
}
