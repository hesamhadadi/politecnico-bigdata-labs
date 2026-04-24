package it.polito.bigdata.hadoop.lab;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Lab 4 - Driver
 *
 * Arguments: <numReducers1> <inputPath> <intermediateOutputDir> <numReducers2> <finalOutputDir>
 *
 * Job1: CSV -> (UserId -> ProductId:Score) -> (ProductId -> normalizedScore)
 * Job2: (ProductId -> normalizedScore) -> (ProductId -> avgNormalizedRating)
 */
public class DriverBigData extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {

        int exitCode;
        Configuration conf = this.getConf();

        // Parse arguments
        int  numberOfReducersJob1 = Integer.parseInt(args[0]);
        Path inputPath            = new Path(args[1]);
        Path intermediateOutput   = new Path(args[2]);
        int  numberOfReducersJob2 = Integer.parseInt(args[3]);
        Path finalOutput          = new Path(args[4]);

        // ── JOB 1: per-user normalization ──────────────────────────────────
        Job job1 = Job.getInstance(conf);
        job1.setJobName("Lab4 - Step1: per-user normalization");
        job1.setJarByClass(DriverBigData.class);

        FileInputFormat.addInputPath(job1, inputPath);
        FileOutputFormat.setOutputPath(job1, intermediateOutput);

        job1.setInputFormatClass(TextInputFormat.class);
        job1.setOutputFormatClass(TextOutputFormat.class);

        job1.setMapperClass(MapperBigData1.class);
        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(Text.class);

        job1.setReducerClass(ReducerBigData1.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(DoubleWritable.class);

        job1.setNumReduceTasks(numberOfReducersJob1);

        if (job1.waitForCompletion(true)) {

            // ── JOB 2: average normalized ratings per product ───────────────
            Job job2 = Job.getInstance(conf);
            job2.setJobName("Lab4 - Step2: avg normalized ratings");
            job2.setJarByClass(DriverBigData.class);

            FileInputFormat.addInputPath(job2, intermediateOutput);
            FileOutputFormat.setOutputPath(job2, finalOutput);

            job2.setInputFormatClass(TextInputFormat.class);
            job2.setOutputFormatClass(TextOutputFormat.class);

            job2.setMapperClass(MapperBigData2.class);
            job2.setMapOutputKeyClass(Text.class);
            job2.setMapOutputValueClass(DoubleWritable.class);

            job2.setReducerClass(ReducerBigData2.class);
            job2.setOutputKeyClass(Text.class);
            job2.setOutputValueClass(DoubleWritable.class);

            job2.setNumReduceTasks(numberOfReducersJob2);

            exitCode = job2.waitForCompletion(true) ? 0 : 1;

        } else {
            exitCode = 1;
        }

        return exitCode;
    }

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new Configuration(), new DriverBigData(), args);
        System.exit(res);
    }
}
