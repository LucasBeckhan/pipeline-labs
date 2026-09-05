package com.example.pipeline;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Locale;

/**
 * End-to-end Flink DataStream lab.
 *
 * <p>It supports a bounded JSONL directory or Kafka, quarantines invalid input,
 * deduplicates by event_id with bounded state, computes event-time metrics, and
 * writes metrics/quarantine/late streams using checkpoint-aware FileSinks.
 */
public final class FlinkPipelineJob {
    private static final OutputTag<Event> LATE_EVENTS_TAG =
            new OutputTag<Event>("late-events") {
                private static final long serialVersionUID = 1L;
            };

    private FlinkPipelineJob() {
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        if (options.help) {
            System.out.println(Options.usage());
            return;
        }

        Configuration configuration = new Configuration();
        if (!options.isBounded()) {
            configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
            configuration.set(
                    CheckpointingOptions.CHECKPOINTS_DIRECTORY, asUri(options.checkpoint));
        }
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(options.parallelism);
        env.setRuntimeMode(options.isBounded()
                ? RuntimeExecutionMode.BATCH
                : RuntimeExecutionMode.STREAMING);
        env.getConfig().setAutoWatermarkInterval(1_000L);
        configureCheckpoints(env, options);

        DataStreamSource<String> source = createSource(env, options);
        source.name("canonical-json-source").uid("canonical-json-source-v1");

        SingleOutputStreamOperator<Event> parsed = source
                .process(new ParseAndValidateFunction(options.source))
                .name("parse-and-validate")
                .uid("parse-and-validate-v1");
        DataStream<QuarantineRecord> quarantine =
                parsed.getSideOutput(ParseAndValidateFunction.QUARANTINE_TAG);

        WatermarkStrategy<Event> watermarks =
                WatermarkStrategy.<Event>forBoundedOutOfOrderness(
                                Duration.ofSeconds(options.watermarkSeconds))
                        .withTimestampAssigner(
                                (event, previousTimestamp) -> event.eventTimeMillis);
        if (options.idleSeconds > 0) {
            watermarks = watermarks.withIdleness(Duration.ofSeconds(options.idleSeconds));
        }

        SingleOutputStreamOperator<Event> timestamped = parsed
                .assignTimestampsAndWatermarks(watermarks)
                .name("event-time-and-watermarks")
                .uid("event-time-and-watermarks-v1");

        SingleOutputStreamOperator<Event> deduplicated = timestamped
                .keyBy(new EventIdKeySelector())
                .process(new DeduplicateFunction(
                        Duration.ofHours(options.dedupTtlHours), !options.isBounded()))
                .name("event-id-deduplicate")
                .uid("event-id-deduplicate-v1");

        // Default allowed lateness is zero: one append-only result per window.
        // A value > 0 intentionally enables late firings. In that experiment the
        // FileSink is a snapshot log, not an upsert table: collapse repeated rows
        // by (window_start, window_end, region, category) before summing.
        SingleOutputStreamOperator<WindowMetric> metrics = deduplicated
                .keyBy(new MetricKeySelector())
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .allowedLateness(Duration.ofSeconds(options.allowedLatenessSeconds))
                .sideOutputLateData(LATE_EVENTS_TAG)
                .aggregate(
                        new MetricAggregateFunction(),
                        new AddWindowMetadataFunction())
                .name("five-minute-region-category-metrics")
                .uid("five-minute-region-category-metrics-v1");

        DataStream<Event> lateEvents = metrics.getSideOutput(LATE_EVENTS_TAG);

        sinkJson(
                metrics,
                appendPath(options.output, "metrics"),
                "metrics",
                "metrics-v1");
        sinkJson(
                quarantine,
                appendPath(options.output, "quarantine"),
                "quarantine",
                "quarantine-v1");
        sinkJson(
                lateEvents,
                appendPath(options.output, "late"),
                "late-events",
                "late-events-v1");

        env.execute("pipeline-lab-flink");
    }

    private static DataStreamSource<String> createSource(
            StreamExecutionEnvironment env, Options options) {
        if ("file".equals(options.source)) {
            FileSource<String> fileSource = FileSource.forRecordStreamFormat(
                            new TextLineInputFormat(), new Path(options.input))
                    .build();
            return env.fromSource(
                    fileSource, WatermarkStrategy.noWatermarks(), "bounded-jsonl-files");
        }

        var builder = KafkaSource.<String>builder()
                .setBootstrapServers(options.brokers)
                .setTopics(options.topic)
                .setGroupId(options.groupId)
                .setStartingOffsets("latest".equals(options.startingOffsets)
                        ? OffsetsInitializer.latest()
                        : OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema());
        if (options.kafkaBounded) {
            builder.setBounded(OffsetsInitializer.latest());
        }
        return env.fromSource(
                builder.build(), WatermarkStrategy.noWatermarks(), "kafka-json-events");
    }

    private static void configureCheckpoints(
            StreamExecutionEnvironment env, Options options) {
        if (options.isBounded()) {
            // BATCH recovery uses materialized stages, not streaming checkpoints.
            // The unified FileSink commits bounded output at end-of-input.
            // Also clear any checkpoint interval inherited from cluster config.
            env.getCheckpointConfig().disableCheckpointing();
            return;
        }
        env.enableCheckpointing(
                options.checkpointIntervalMillis, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(
                Math.min(5_000L, options.checkpointIntervalMillis / 2));
        checkpointConfig.setCheckpointTimeout(120_000L);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    }

    private static <T> void sinkJson(
            DataStream<T> input,
            String path,
            String label,
            String uidPrefix) {
        SingleOutputStreamOperator<String> json = input
                .map(new JsonMapFunction<T>())
                .returns(Types.STRING)
                .name(label + "-json-serialization")
                .uid(uidPrefix + "-json");

        FileSink<String> sink = FileSink
                .forRowFormat(
                        new Path(path),
                        new SimpleStringEncoder<String>(StandardCharsets.UTF_8.name()))
                .withBucketAssigner(new BasePathBucketAssigner<>())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();
        json.sinkTo(sink)
                .name(label + "-file-sink")
                .uid(uidPrefix + "-file-sink");
    }

    private static String appendPath(String base, String child) {
        return base.endsWith("/") ? base + child : base + "/" + child;
    }

    private static String asUri(String value) {
        URI uri = URI.create(value);
        if (uri.getScheme() != null) {
            return value;
        }
        return Paths.get(value).toAbsolutePath().toUri().toString();
    }

    static final class Options {
        String source = "file";
        String input = "/workspace/data/generated";
        String brokers = "kafka:9092";
        String topic = "pipeline-events";
        String groupId = "flink-pipeline-lab";
        String startingOffsets = "earliest";
        String output = "/workspace/output/flink";
        String checkpoint = "/workspace/checkpoints/flink";
        int parallelism = 2;
        long checkpointIntervalMillis = 10_000L;
        long watermarkSeconds = 600L;
        long idleSeconds = 60L;
        long allowedLatenessSeconds = 0L;
        long dedupTtlHours = 24L;
        boolean kafkaBounded;
        boolean help;

        boolean isBounded() {
            return "file".equals(source) || kafkaBounded;
        }

        static Options parse(String[] args) {
            Options result = new Options();
            for (int index = 0; index < args.length; index++) {
                String argument = args[index];
                if ("--help".equals(argument) || "-h".equals(argument)) {
                    result.help = true;
                    continue;
                }
                if ("--kafka-bounded".equals(argument)) {
                    result.kafkaBounded = true;
                    continue;
                }

                String name;
                String value;
                int equals = argument.indexOf('=');
                if (equals > 0) {
                    name = argument.substring(0, equals);
                    value = argument.substring(equals + 1);
                } else {
                    name = argument;
                    if (!name.startsWith("--") || index + 1 >= args.length) {
                        throw new IllegalArgumentException(
                                "Expected --name value, got: " + argument);
                    }
                    value = args[++index];
                }

                switch (name) {
                    case "--source" -> result.source = value.toLowerCase(Locale.ROOT);
                    case "--input" -> result.input = value;
                    case "--brokers" -> result.brokers = value;
                    case "--topic" -> result.topic = value;
                    case "--group-id" -> result.groupId = value;
                    case "--starting-offsets" ->
                            result.startingOffsets = value.toLowerCase(Locale.ROOT);
                    case "--output" -> result.output = value;
                    case "--checkpoint" -> result.checkpoint = value;
                    case "--parallelism" -> result.parallelism = parseInt(name, value);
                    case "--checkpoint-interval-ms" ->
                            result.checkpointIntervalMillis = parseLong(name, value);
                    case "--watermark-seconds" ->
                            result.watermarkSeconds = parseLong(name, value);
                    case "--idle-seconds" -> result.idleSeconds = parseLong(name, value);
                    case "--allowed-lateness-seconds" ->
                            result.allowedLatenessSeconds = parseLong(name, value);
                    case "--dedup-ttl-hours" ->
                            result.dedupTtlHours = parseLong(name, value);
                    default -> throw new IllegalArgumentException(
                            "Unknown option: " + name + "\n" + usage());
                }
            }
            result.validate();
            return result;
        }

        private void validate() {
            if (!"file".equals(source) && !"kafka".equals(source)) {
                throw new IllegalArgumentException("--source must be file or kafka");
            }
            if (!"earliest".equals(startingOffsets)
                    && !"latest".equals(startingOffsets)) {
                throw new IllegalArgumentException(
                        "--starting-offsets must be earliest or latest");
            }
            if (parallelism <= 0
                    || checkpointIntervalMillis <= 0
                    || watermarkSeconds < 0
                    || idleSeconds < 0
                    || allowedLatenessSeconds < 0
                    || dedupTtlHours <= 0) {
                throw new IllegalArgumentException(
                        "parallelism/interval/TTL must be positive; time bounds cannot be negative");
            }
            if ("file".equals(source) && input.isBlank()) {
                throw new IllegalArgumentException("--input is required for file source");
            }
            if ("kafka".equals(source)
                    && (brokers.isBlank() || topic.isBlank() || groupId.isBlank())) {
                throw new IllegalArgumentException(
                        "--brokers, --topic, and --group-id are required for Kafka");
            }
        }

        private static int parseInt(String option, String value) {
            try {
                return Integer.parseInt(value);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException(option + " must be an integer", exception);
            }
        }

        private static long parseLong(String option, String value) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException(option + " must be an integer", exception);
            }
        }

        static String usage() {
            return """
                    Usage: flink run -c com.example.pipeline.FlinkPipelineJob JAR [options]

                      --source file|kafka               Source type (default: file)
                      --input PATH                      JSONL file/directory for file source
                      --brokers HOSTS                   Kafka bootstrap servers
                      --topic NAME                      Kafka topic
                      --group-id NAME                   Kafka consumer group
                      --starting-offsets earliest|latest
                      --kafka-bounded                   Stop Kafka at startup's latest offsets
                      --output PATH                     Base output; creates metrics/quarantine/late
                      --checkpoint PATH                 Durable checkpoint directory
                      --parallelism N
                      --checkpoint-interval-ms N
                      --watermark-seconds N             Max event-time out-of-orderness
                      --idle-seconds N                  0 disables idle-input detection
                      --allowed-lateness-seconds N      Default 0; >0 may append updated window rows
                      --dedup-ttl-hours N
                    """;
        }
    }
}
