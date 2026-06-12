import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class LogFrequencyAggregator {

    public static class LogMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

        private final static IntWritable ONE = new IntWritable(1);
        private Text outputKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();

            if (line.isEmpty() || line.toLowerCase().startsWith("timestamp")) {
                return;
            }

            String[] fields;

            if (line.contains(",")) {
                fields = line.split(",");
            } else if (line.contains("\t")) {
                fields = line.split("\t");
            } else {
                fields = line.split("\\s+");

                // Space format:
                // date time ip user_id event_type resource
                if (fields.length == 6) {
                    fields = new String[]{
                            fields[0] + " " + fields[1],
                            fields[2],
                            fields[3],
                            fields[4],
                            fields[5]
                    };
                }
            }

            if (fields.length != 5) {
                return;
            }

            String ip = fields[1].trim();
            String userId = fields[2].trim().toLowerCase();
            String eventType = fields[3].trim().toLowerCase();
            String resource = fields[4].trim().toLowerCase();

            if (ip.isEmpty() || userId.isEmpty() || eventType.isEmpty() || resource.isEmpty()) {
                return;
            }

            if (eventType.equals("क्लिक")) {
                eventType = "click";
            }

            String task = context.getConfiguration().get("task.type");

            if (task.equals("event")) {
                outputKey.set(eventType);
            } else if (task.equals("ip")) {
                outputKey.set(ip);
            } else if (task.equals("resource")) {
                outputKey.set(resource);
            } else if (task.equals("user")) {
                outputKey.set(userId);
            } else {
                return;
            }

            context.write(outputKey, ONE);
        }
    }

    public static class SumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {

            int sum = 0;

            for (IntWritable value : values) {
                sum += value.get();
            }

            context.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println("Usage: LogFrequencyAggregator <input> <output> <task.type>");
            System.err.println("task.type = event | ip | resource | user");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        conf.set("task.type", args[2]);

        Job job = Job.getInstance(conf, "Log Frequency Aggregator");

        job.setJarByClass(LogFrequencyAggregator.class);

        job.setMapperClass(LogMapper.class);

        // Optional Combiner Optimization
        job.setCombinerClass(SumReducer.class);

        job.setReducerClass(SumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}