package it.polito.bigdata.hadoop.lab;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Lab 4 - Reducer 2
 * Input:  (ProductId, [normalizedScore, ...])
 * Output: (ProductId, avgNormalizedRating)
 */
class ReducerBigData2 extends Reducer<
                Text,           // Input key type  -> ProductId
                DoubleWritable, // Input value type -> normalizedScore
                Text,           // Output key type  -> ProductId
                DoubleWritable> // Output value type -> avgNormalizedRating
{

    @Override
    protected void reduce(
        Text key,
        Iterable<DoubleWritable> values,
        Context context) throws IOException, InterruptedException {

        double sum   = 0.0;
        int    count = 0;

        for (DoubleWritable val : values) {
            sum += val.get();
            count++;
        }

        if (count == 0) return;

        context.write(key, new DoubleWritable(sum / count));
    }
}
