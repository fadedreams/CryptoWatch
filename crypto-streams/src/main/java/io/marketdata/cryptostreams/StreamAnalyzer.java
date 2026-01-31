package io.marketdata.cryptostreams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

public class StreamAnalyzer {

    // Simple POJO for parsed price data
    static class PriceRecord {
        String symbol;
        double price;
        long timestamp;

        public PriceRecord(String symbol, double price, long timestamp) {
            this.symbol = symbol;
            this.price = price;
            this.timestamp = timestamp;
        }

        @Override
        public String toString() {
            return "PriceRecord{symbol='" + symbol + "', price=" + price + 
                   ", timestamp=" + timestamp + "}";
        }
    }

    // Aggregate to track min/max prices
    static class PriceStats {
        double minPrice = Double.MAX_VALUE;
        double maxPrice = Double.MIN_VALUE;
        int count = 0;

        public PriceStats add(double price) {
            minPrice = Math.min(minPrice, price);
            maxPrice = Math.max(maxPrice, price);
            count++;
            return this;
        }

        @Override
        public String toString() {
            return "PriceStats{min=" + minPrice + ", max=" + maxPrice + 
                   ", count=" + count + "}";
        }
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "crypto-stream-analyzer");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        StreamsBuilder builder = new StreamsBuilder();

        // Read from the crypto-prices topic
        KStream<String, String> pricesStream = builder.stream("crypto-prices");

        // Parse JSON and extract event-time timestamp using transform
        KStream<String, PriceRecord> timestampedStream = pricesStream
            .mapValues(StreamAnalyzer::parseJson)
            .filter((key, record) -> record != null)
            .selectKey((key, record) -> record.symbol)
            .transform(() -> new Transformer<String, PriceRecord, KeyValue<String, PriceRecord>>() {
                private org.apache.kafka.streams.processor.ProcessorContext context;

                @Override
                public void init(org.apache.kafka.streams.processor.ProcessorContext context) {
                    this.context = context;
                }

                @Override
                public KeyValue<String, PriceRecord> transform(String key, PriceRecord record) {
                    // Forward with event-time timestamp
                    context.forward(key, record, org.apache.kafka.streams.processor.To.all()
                        .withTimestamp(record.timestamp));
                    return null; // Don't forward from transform, already done above
                }

                @Override
                public void close() {}
            })
            .filter((key, value) -> value != null); // Remove nulls from transform

        // Alternative simpler approach: just use the record timestamp in grouping
        KStream<String, PriceRecord> parsedStream = pricesStream
            .mapValues(StreamAnalyzer::parseJson)
            .filter((key, record) -> record != null)
            .selectKey((key, record) -> record.symbol);

        // Configure 15-second tumbling windows with 5-second grace period (FIXED)
        TimeWindows tumblingWindow = TimeWindows
            .ofSizeAndGrace(Duration.ofSeconds(15), Duration.ofSeconds(5));

        // Group by symbol and aggregate statistics
        KTable<Windowed<String>, PriceStats> windowedStats = parsedStream
            .groupByKey(Grouped.with(Serdes.String(), new PriceRecordSerde()))
            .windowedBy(tumblingWindow)
            .aggregate(
                PriceStats::new,
                (key, record, stats) -> stats.add(record.price),
                Materialized.with(Serdes.String(), new PriceStatsSerde())
            );

        // Convert to stream and process window results
        windowedStats.toStream()
            .peek((windowedKey, stats) -> {
                String symbol = windowedKey.key();
                long windowStart = windowedKey.window().start();
                long windowEnd = windowedKey.window().end();

                logStatistics(symbol, stats, windowStart, windowEnd);
                checkAlert(symbol, stats, windowStart, windowEnd);
            });

        // Build and start topology
        Topology topology = builder.build();
        KafkaStreams streams = new KafkaStreams(topology, props);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        streams.start();
        System.out.println("StreamAnalyzer started.");
    }

    // Parse JSON string to PriceRecord
    // Parse JSON string to PriceRecord
    private static PriceRecord parseJson(String json) {
      try {
        // Simple JSON parsing (for production, use Jackson or Gson)
        String symbol = extractJsonValue(json, "symbol");
        String priceStr = extractJsonValue(json, "price_usd");
        String timestampStr = extractJsonValue(json, "provider_timestamp");  // CHANGED

        if (symbol == null || priceStr == null) {
          System.err.println("Missing required fields in: " + json);
          return null;
        }

        double price = Double.parseDouble(priceStr);
        long timestamp = timestampStr != null ? 
          Long.parseLong(timestampStr) : System.currentTimeMillis();

        System.out.println("Parsed: " + symbol + " = " + price + " at " + timestamp);
        return new PriceRecord(symbol, price, timestamp);
      } catch (Exception e) {
        System.err.println("Error parsing JSON: " + json + " - " + e.getMessage());
        return null;
      }
    }

    // Simple JSON value extraction
    private static String extractJsonValue(String json, String key) {
        String pattern = "\"" + key + "\"\\s*:\\s*\"?([^,}\"]+)\"?";
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(pattern);
        java.util.regex.Matcher m = p.matcher(json);
        return m.find() ? m.group(1).trim() : null;
    }

    // Log statistics to file
    private static void logStatistics(String symbol, PriceStats stats, 
                                     long windowStart, long windowEnd) {
        try (PrintWriter writer = new PrintWriter(
                new FileWriter("Ist_report.txt", true))) {
            writer.printf("[%s] Window: %s to %s | Symbol: %s | Min: %.2f | Max: %.2f | Count: %d%n",
                Instant.now(),
                Instant.ofEpochMilli(windowStart),
                Instant.ofEpochMilli(windowEnd),
                symbol,
                stats.minPrice,
                stats.maxPrice,
                stats.count
            );
            writer.flush();
        } catch (IOException e) {
            System.err.println("Error writing to Ist_report.txt: " + e.getMessage());
        }
    }

    // Check for alerts and write to file
    private static void checkAlert(String symbol, PriceStats stats, 
                                   long windowStart, long windowEnd) {
        // Retrieve previous max price for this symbol
        Double previousMax = previousMaxPrices.get(symbol);

        if (previousMax != null) {
            double percentageChange = 
                ((stats.maxPrice - previousMax) / previousMax) * 100.0;

            if (Math.abs(percentageChange) > 5.0) {
                try (PrintWriter writer = new PrintWriter(
                        new FileWriter("Alert.txt", true))) {
                    writer.printf("[ALERT] %s | Symbol: %s | Previous Max: %.2f | " +
                                "Current Max: %.2f | Change: %.2f%%%n",
                        Instant.now(),
                        symbol,
                        previousMax,
                        stats.maxPrice,
                        percentageChange
                    );
                    writer.flush();
                    System.out.println("ALERT: " + symbol + " changed by " + 
                        String.format("%.2f%%", percentageChange));
                } catch (IOException e) {
                    System.err.println("Error writing to Alert.txt: " + e.getMessage());
                }
            }
        }

        // Store current max for next window
        previousMaxPrices.put(symbol, stats.maxPrice);
    }

    // In-memory storage for previous window max prices
    private static final java.util.concurrent.ConcurrentHashMap<String, Double> 
        previousMaxPrices = new java.util.concurrent.ConcurrentHashMap<>();

    // Custom Serde for PriceRecord
    static class PriceRecordSerde implements org.apache.kafka.common.serialization.Serde<PriceRecord> {
        @Override
        public org.apache.kafka.common.serialization.Serializer<PriceRecord> serializer() {
            return (topic, data) -> {
                if (data == null) return null;
                String str = data.symbol + "|" + data.price + "|" + data.timestamp;
                return str.getBytes();
            };
        }

        @Override
        public org.apache.kafka.common.serialization.Deserializer<PriceRecord> deserializer() {
            return (topic, bytes) -> {
                if (bytes == null) return null;
                String str = new String(bytes);
                String[] parts = str.split("\\|");
                return new PriceRecord(parts[0], 
                    Double.parseDouble(parts[1]), 
                    Long.parseLong(parts[2]));
            };
        }
    }

    // Custom Serde for PriceStats
    static class PriceStatsSerde implements org.apache.kafka.common.serialization.Serde<PriceStats> {
        @Override
        public org.apache.kafka.common.serialization.Serializer<PriceStats> serializer() {
            return (topic, data) -> {
                if (data == null) return null;
                String str = data.minPrice + "|" + data.maxPrice + "|" + data.count;
                return str.getBytes();
            };
        }

        @Override
        public org.apache.kafka.common.serialization.Deserializer<PriceStats> deserializer() {
            return (topic, bytes) -> {
                if (bytes == null) return null;
                String str = new String(bytes);
                String[] parts = str.split("\\|");
                PriceStats stats = new PriceStats();
                stats.minPrice = Double.parseDouble(parts[0]);
                stats.maxPrice = Double.parseDouble(parts[1]);
                stats.count = Integer.parseInt(parts[2]);
                return stats;
            };
        }
    }
}
