package com.example.pipeline.exercises;

import com.example.pipeline.Event;
import com.example.pipeline.WindowMetric;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Runs the completed Lab 15 operators against the small raw JSONL fixture. */
public final class FlinkOperatorDrillJob {
    private FlinkOperatorDrillJob() {
    }

    public static void main(String[] args) throws Exception {
        boolean solution = false;
        String input = "/workspace/labs/15-operator-drills/data/events.jsonl";
        for (int index = 0; index < args.length; index++) {
            if ("--solution".equals(args[index])) {
                solution = true;
            } else if ("--input".equals(args[index]) && index + 1 < args.length) {
                input = args[++index];
            } else {
                throw new IllegalArgumentException("unknown argument: " + args[index]);
            }
        }

        FlinkOperators operators = solution
                ? new FlinkOperatorSolutions()
                : new FlinkOperatorExercises();
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);

        FileSource<String> source = FileSource.forRecordStreamFormat(
                        new TextLineInputFormat(), new Path(input))
                .build();
        DataStream<String> raw = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "operator-drill-jsonl");
        DataStream<Event> valid = operators.parseValid(raw);
        DataStream<Event> deduplicated = operators.firstSeenByEventId(valid);
        DataStream<Event> purchases = operators.purchases(deduplicated);
        DataStream<Tuple2<String, Long>> revenue =
                operators.runningRevenueByRegion(purchases);
        DataStream<WindowMetric> metrics = operators.fiveMinuteMetrics(deduplicated);

        purchases.print("PURCHASE");
        revenue.print("RUNNING_REGION_REVENUE");
        metrics.print("WINDOW_METRIC");
        env.execute("flink-operator-drill");
    }
}
