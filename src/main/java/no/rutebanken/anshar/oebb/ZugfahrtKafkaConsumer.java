package no.rutebanken.anshar.oebb;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import jakarta.annotation.PreDestroy;
import no.rutebanken.anshar.config.AnsharConfiguration;
import no.rutebanken.anshar.routes.siri.helpers.SiriObjectFactory;
import no.rutebanken.anshar.subscription.SiriDataType;
import no.rutebanken.anshar.subscription.SubscriptionManager;
import no.rutebanken.anshar.subscription.SubscriptionSetup;
import org.apache.avro.generic.GenericRecord;
import org.apache.camel.Produce;
import org.apache.camel.ProducerTemplate;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.entur.siri21.util.SiriXml;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import uk.org.siri.siri21.EstimatedVehicleJourney;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

import static no.rutebanken.anshar.routes.HttpParameter.INTERNAL_SIRI_DATA_TYPE;

/**
 * Feeds SIRI ET from the OEBB Flink {@code mmt_zugfahrt} Avro topic into Anshar through the regular
 * ingestion route, as deliveries of an internal {@code KAFKA_PUBSUB} subscription.
 * <p>
 * MVP: partitions are assigned manually and always start at the latest offset - no consumer group,
 * no offset commits and no replay. Data published while Anshar is down is not recovered.
 */
@Component
public class ZugfahrtKafkaConsumer {

    private static final Logger logger = LoggerFactory.getLogger(ZugfahrtKafkaConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);
    private static final long ERROR_BACKOFF_MILLIS = 5_000;
    private static final long STATS_INTERVAL_MILLIS = 60_000;

    @Value("${anshar.oebb.zugfahrt.kafka.enabled:false}")
    private boolean enabled;
    @Value("${anshar.oebb.zugfahrt.subscriptionId:}")
    private String subscriptionId;
    @Value("${anshar.oebb.zugfahrt.kafka.topic:}")
    private String topic;
    @Value("${anshar.oebb.zugfahrt.kafka.brokers:}")
    private String brokers;
    @Value("${anshar.oebb.zugfahrt.kafka.security.protocol:SASL_SSL}")
    private String securityProtocol;
    @Value("${anshar.oebb.zugfahrt.kafka.sasl.mechanism:SCRAM-SHA-512}")
    private String saslMechanism;
    @Value("${anshar.oebb.zugfahrt.kafka.sasl.username:}")
    private String saslUsername;
    @Value("${anshar.oebb.zugfahrt.kafka.sasl.password:}")
    private String saslPassword;
    @Value("${anshar.oebb.zugfahrt.kafka.ssl.truststore.location:}")
    private String pemTruststoreLocation;
    @Value("${anshar.oebb.zugfahrt.kafka.ssl.truststore.resource:}")
    private String pemTruststoreResource;
    @Value("${anshar.oebb.zugfahrt.kafka.schema.registry.url:}")
    private String schemaRegistryUrl;
    @Value("${anshar.oebb.zugfahrt.kafka.schema.registry.username:}")
    private String schemaRegistryUsername;
    @Value("${anshar.oebb.zugfahrt.kafka.schema.registry.password:}")
    private String schemaRegistryPassword;
    @Value("${anshar.oebb.zugfahrt.kafka.max.poll.records:500}")
    private int maxPollRecords;

    private final AnsharConfiguration configuration;
    private final SubscriptionManager subscriptionManager;
    private final SiriObjectFactory siriObjectFactory;

    @Produce("direct:enqueue.message")
    private ProducerTemplate enqueue;

    private volatile boolean running;
    private volatile KafkaConsumer<byte[], Object> consumer;
    private Thread thread;

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong delivered = new AtomicLong();
    private final AtomicLong tombstones = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    public ZugfahrtKafkaConsumer(AnsharConfiguration configuration, SubscriptionManager subscriptionManager,
                                 SiriObjectFactory siriObjectFactory) {
        this.configuration = configuration;
        this.subscriptionManager = subscriptionManager;
        this.siriObjectFactory = siriObjectFactory;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!enabled) {
            return;
        }
        if (!configuration.processAdmin()) {
            logger.info("Zugfahrt Kafka consumer only runs in PROXY mode - not started");
            return;
        }
        SubscriptionSetup setup = subscriptionManager.get(subscriptionId);
        if (setup == null || setup.getSubscriptionMode() != SubscriptionSetup.SubscriptionMode.KAFKA_PUBSUB
                || setup.getSubscriptionType() != SiriDataType.ESTIMATED_TIMETABLE) {
            logger.error("Zugfahrt Kafka consumer not started - anshar.oebb.zugfahrt.subscriptionId '{}' must reference "
                    + "an ESTIMATED_TIMETABLE subscription with subscriptionMode KAFKA_PUBSUB", subscriptionId);
            return;
        }
        if (StringUtils.isAnyBlank(topic, brokers, schemaRegistryUrl)) {
            logger.error("Zugfahrt Kafka consumer not started - topic, brokers and schema registry url are required");
            return;
        }
        running = true;
        thread = new Thread(this::run, "zugfahrt-kafka-consumer");
        thread.setDaemon(true);
        thread.start();
    }

    @PreDestroy
    public void stop() {
        running = false;
        KafkaConsumer<byte[], Object> current = consumer;
        if (current != null) {
            current.wakeup();
        }
        if (thread != null) {
            try {
                thread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void run() {
        long nextStats = System.currentTimeMillis() + STATS_INTERVAL_MILLIS;
        try (KafkaConsumer<byte[], Object> kafkaConsumer = createConsumer()) {
            consumer = kafkaConsumer;
            assignAtEnd(kafkaConsumer);
            while (running) {
                try {
                    ConsumerRecords<byte[], Object> records = kafkaConsumer.poll(POLL_TIMEOUT);
                    if (!records.isEmpty()) {
                        process(records);
                    }
                } catch (RecordDeserializationException e) {
                    failed.incrementAndGet();
                    logger.warn("Skipping undeserializable record at {} offset {}: {}", e.topicPartition(), e.offset(), e.getMessage());
                    kafkaConsumer.seek(e.topicPartition(), e.offset() + 1);
                } catch (WakeupException e) {
                    if (running) throw e;
                } catch (Exception e) {
                    logger.error("Error in Zugfahrt Kafka consumer - retrying in {} ms", ERROR_BACKOFF_MILLIS, e);
                    sleep(ERROR_BACKOFF_MILLIS);
                }
                if (System.currentTimeMillis() >= nextStats) {
                    logger.info("Zugfahrt Kafka consumer: received={}, delivered={}, tombstones={}, failed={}",
                            received.get(), delivered.get(), tombstones.get(), failed.get());
                    nextStats = System.currentTimeMillis() + STATS_INTERVAL_MILLIS;
                }
            }
        } catch (WakeupException e) {
            // shutdown
        } catch (Exception e) {
            logger.error("Zugfahrt Kafka consumer stopped", e);
        } finally {
            consumer = null;
            logger.info("Zugfahrt Kafka consumer stopped");
        }
    }

    private void assignAtEnd(KafkaConsumer<byte[], Object> kafkaConsumer) {
        List<TopicPartition> partitions = kafkaConsumer.partitionsFor(topic).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        kafkaConsumer.assign(partitions);
        kafkaConsumer.seekToEnd(partitions);
        Map<Integer, Long> positions = new LinkedHashMap<>();
        // position() resolves the lazy seek, so only records produced from now on are read
        partitions.forEach(p -> positions.put(p.partition(), kafkaConsumer.position(p)));
        logger.info("Zugfahrt Kafka consumer reading topic {} from latest offsets {} into subscription {}",
                topic, positions, subscriptionId);
    }

    void process(Iterable<ConsumerRecord<byte[], Object>> records) {
        // Latest version per journey within the batch
        Map<String, EstimatedVehicleJourney> journeys = new LinkedHashMap<>();
        for (ConsumerRecord<byte[], Object> record : records) {
            received.incrementAndGet();
            if (record.value() == null) {
                // Anshar has no ET delete - journeys expire after their last call
                tombstones.incrementAndGet();
                continue;
            }
            try {
                EstimatedVehicleJourney journey = ZugfahrtSiriMapper.toEstimatedVehicleJourney((GenericRecord) record.value());
                journeys.put(journey.getFramedVehicleJourneyRef().getDataFrameRef().getValue() + ":"
                        + journey.getFramedVehicleJourneyRef().getDatedVehicleJourneyRef(), journey);
            } catch (RuntimeException e) {
                failed.incrementAndGet();
                logger.warn("Skipping unmappable record at {}-{} offset {}: {}",
                        record.topic(), record.partition(), record.offset(), e.toString());
            }
        }
        if (journeys.isEmpty()) {
            return;
        }
        String xml;
        try {
            xml = SiriXml.toXml(siriObjectFactory.createETServiceDelivery(journeys.values()));
        } catch (Exception e) {
            failed.addAndGet(journeys.size());
            logger.warn("Could not marshal {} journeys to SIRI XML", journeys.size(), e);
            return;
        }
        Map<String, Object> headers = new HashMap<>();
        headers.put("subscriptionId", subscriptionId);
        headers.put(INTERNAL_SIRI_DATA_TYPE, SiriDataType.ESTIMATED_TIMETABLE.name());
        enqueue.sendBodyAndHeaders(xml, headers);
        delivered.addAndGet(journeys.size());
    }

    private KafkaConsumer<byte[], Object> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "anshar-zugfahrt");
        // No group.id: manual assignment without commits needs only topic read access
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
        if (securityProtocol.startsWith("SASL")) {
            props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
            props.put(SaslConfigs.SASL_JAAS_CONFIG, String.format(
                    "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"%s\" password=\"%s\";",
                    saslUsername.trim(), saslPassword.trim()));
        }
        if (StringUtils.isNotBlank(pemTruststoreLocation)) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, pemTruststoreLocation);
        } else if (StringUtils.isNotBlank(pemTruststoreResource)) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG, readClasspathResource(pemTruststoreResource));
        }

        Map<String, Object> registryConfig = new HashMap<>();
        registryConfig.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        registryConfig.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, false);
        if (StringUtils.isNotBlank(schemaRegistryUsername)) {
            registryConfig.put(AbstractKafkaSchemaSerDeConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO");
            registryConfig.put(AbstractKafkaSchemaSerDeConfig.USER_INFO_CONFIG, schemaRegistryUsername + ":" + schemaRegistryPassword);
        }
        KafkaAvroDeserializer valueDeserializer = new KafkaAvroDeserializer();
        valueDeserializer.configure(registryConfig, false);

        return new KafkaConsumer<>(props, new ByteArrayDeserializer(), valueDeserializer);
    }

    private static String readClasspathResource(String resource) {
        try (InputStream in = ZugfahrtKafkaConsumer.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("Classpath resource not found: " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.US_ASCII).trim();
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read classpath resource " + resource, e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
