package it.polito.bigdata.hadoop.lab;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Lab 4 - Reducer 1
 * Input:  (UserId, ["ProductId:Score", ...])
 * For each user: compute mean, then emit (ProductId, score - mean)
 */
class ReducerBigData1 extends Reducer<
                Text,           // Input key type  -> UserId
                Text,           // Input value type -> "ProductId:Score"
                Text,           // Output key type  -> ProductId
                DoubleWritable> // Output value type -> normalizedScore
{

    @Override
    protected void reduce(
        Text key,
        Iterable<Text> values,
        Context context) throws IOException, InterruptedException {

        // Collect all ratings for this user in memory (sparse matrix assumption)
        List<String> productIds = new ArrayList<>();
        List<Double> scores     = new ArrayList<>();
        double sum   = 0.0;
        int    count = 0;

        for (Text val : values) {
            String[] parts = val.toString().split(":");
            if (parts.length < 2) continue;
            String productId = parts[0].trim();
            double score;
            try {
                score = Double.parseDouble(parts[1].trim());
            } catch (NumberFormatException e) {
                continue;
            }
            productIds.add(productId);
            scores.add(score);
            sum += score;
            count++;
        }

        if (count == 0) return;

        double mean = sum / count;

        // Emit normalized score for each product this user rated
        for (int i = 0; i < productIds.size(); i++) {
            context.write(new Text(productIds.get(i)),
                          new DoubleWritable(scores.get(i) - mean));
        }
    }
}
