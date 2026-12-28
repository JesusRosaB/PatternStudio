import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Send events of several streams to one shared events topic, without the API.
 *
 * <p>Needs Java 19 or newer (older versions write some fractions with other digits), kafka-clients and
 * jackson-databind; both are among the libraries of a Kafka installation. The events come from standard
 * input, one JSON object per line:
 *
 * <pre>
 * {"stream": "order", "event": {"order_id": "A-1", "total": 30}}
 * {"stream": "payment", "event": {"order_id": "A-1", "paid": true}}
 *
 * java -cp "/opt/kafka/libs/*" SharedTopicProducer.java 127.0.0.1:29092 patternstudio.events order_id &lt; events.jsonl
 * </pre>
 *
 * <p>The third argument is the event key fields, separated by commas: the same ones, in the same order, as
 * PATTERNSTUDIO_API_EVENT_KEY_FIELDS of the API. The workers read the topic with --shared-events.
 *
 * <p>Three things must be as in the API, or rules miss events and nothing reports it: the header that
 * names the stream, the bytes of the key ({@link #eventKey}) and the partition ({@link #partition}). The
 * default partitioner of the Java client is another one (murmur2), so the partition is given with each
 * record. The guide is "Several streams in one topic" in docs/runtime.md.
 */
public final class SharedTopicProducer {
    static final String STREAM_HEADER = "patternstudio-stream";

    /** The message key. One text is sent as it is; anything else, and several fields, as JSON. */
    static byte[] eventKey(JsonNode event, List<String> fields) throws CharacterCodingException {
        if (fields.isEmpty()) {
            return utf8("all");
        }
        if (fields.size() == 1) {
            JsonNode value = event.get(fields.get(0));
            boolean text = value != null && value.isTextual() && !value.textValue().isEmpty();
            return utf8(text ? value.textValue() : json(value));
        }
        List<String> parts = new ArrayList<>();
        for (String field : fields) {
            parts.add(json(event.get(field)));
        }
        return utf8("[" + String.join(",", parts) + "]");
    }

    /** What librdkafka's partitioner "consistent" chooses: CRC32 as an unsigned number. */
    static int partition(byte[] key, int partitions) {
        CRC32 crc = new CRC32();
        crc.update(key);
        return (int) (crc.getValue() % partitions); // getValue() is a long, never negative
    }

    private static String json(JsonNode value) {
        if (value == null || value.isNull()) {
            return "null"; // a missing field counts as null
        }
        if (value.isTextual()) {
            return quoted(value.textValue());
        }
        if (value.isBoolean()) {
            return value.booleanValue() ? "1" : "0"; // for the engine true, 1 and 1.0 are one key
        }
        if (value.isIntegralNumber()) {
            return value.bigIntegerValue().toString();
        }
        if (value.isNumber() && Double.isFinite(value.doubleValue())) {
            return number(value.doubleValue());
        }
        throw new IllegalArgumentException("a key field must be a text, a number, true, false or null");
    }

    /** As Python writes it: 1.0 is 1, and 0.00001 is 1e-05. (Below 1e-307 a digit can differ.)
     * Locale.ROOT, because some locales have digits of their own. */
    private static String number(double value) {
        if (value == Math.rint(value)) {
            BigInteger whole = new BigDecimal(value).toBigInteger();
            return whole.toString();
        }
        BigDecimal digits = new BigDecimal(Double.toString(value)).stripTrailingZeros();
        int exponent = digits.precision() - digits.scale() - 1;
        if (exponent >= -4) {
            return digits.toPlainString();
        }
        String all = digits.unscaledValue().abs().toString();
        String fraction = all.length() > 1 ? "." + all.substring(1) : "";
        String sign = value < 0 ? "-" : "";
        return sign + all.charAt(0) + fraction + String.format(Locale.ROOT, "e-%02d", -exponent);
    }

    private static String quoted(String text) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : text.toCharArray()) {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                default -> out.append(
                        c < 0x20 ? String.format(Locale.ROOT, "\\u%04x", (int) c) : String.valueOf(c));
            }
        }
        return out.append('"').toString();
    }

    /** Fails for half of a surrogate pair, which getBytes would replace with "?". */
    private static byte[] utf8(String text) throws CharacterCodingException {
        ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(text));
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        return bytes;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: SharedTopicProducer BOOTSTRAP TOPIC KEY_FIELDS < events");
            System.exit(2);
        }
        String topic = args[1];
        List<String> keyFields = new ArrayList<>();
        for (String name : args[2].split(",")) {
            if (!name.isBlank()) {
                keyFields.add(name.strip());
            }
        }
        // idempotence is on by default: a retry neither repeats events nor changes their order
        Map<String, Object> config = Map.of("bootstrap.servers", args[0], "acks", "all");
        ObjectMapper mapper = new ObjectMapper();
        AtomicInteger failed = new AtomicInteger();
        int sent = 0;
        try (var producer =
                        new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
                var lines = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                if (line.isBlank()) {
                    continue;
                }
                JsonNode input = mapper.readTree(line);
                JsonNode event = input.required("event");
                byte[] key = eventKey(event, keyFields);
                int partition = partition(key, producer.partitionsFor(topic).size());
                var record = new ProducerRecord<>(topic, partition, key, mapper.writeValueAsBytes(event));
                record.headers().add(STREAM_HEADER, utf8(input.required("stream").textValue()));
                producer.send(record, (metadata, error) -> {
                    if (error != null && failed.getAndIncrement() == 0) {
                        System.err.println("not stored: " + error);
                    }
                });
                sent++;
            }
        } // close() waits until each event was confirmed, or has failed
        if (failed.get() > 0) {
            System.err.println(failed.get() + " of " + sent + " events were not stored");
            System.exit(1);
        }
        System.out.println(sent + " events stored");
    }
}
