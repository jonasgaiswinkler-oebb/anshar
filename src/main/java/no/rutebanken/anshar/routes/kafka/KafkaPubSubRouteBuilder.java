/*
 * Licensed under the EUPL, Version 1.2 or – as soon they will be approved by
 * the European Commission - subsequent versions of the EUPL (the "Licence");
 * You may not use this work except in compliance with the Licence.
 * You may obtain a copy of the Licence at:
 *
 *   https://joinup.ec.europa.eu/software/page/eupl
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the Licence is distributed on an "AS IS" basis,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the Licence for the specific language governing permissions and
 * limitations under the Licence.
 */
package no.rutebanken.anshar.routes.kafka;

import no.rutebanken.anshar.routes.avro.AvroClassSecurity;
import no.rutebanken.anshar.subscription.SubscriptionSetup;
import no.rutebanken.anshar.subscription.helpers.RequestType;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.springframework.core.env.Environment;

import java.util.Objects;

import static no.rutebanken.anshar.routes.HttpParameter.INTERNAL_SIRI_DATA_TYPE;

public class KafkaPubSubRouteBuilder extends KafkaConfig {

    private static final String BYTE_ARRAY_DESERIALIZER = "org.apache.kafka.common.serialization.ByteArrayDeserializer";
    private static final String AVRO_DESERIALIZER = "io.confluent.kafka.serializers.KafkaAvroDeserializer";
    private static final String STARTUP_MODE_PROPERTY = "anshar.kafka.pubsub.startup-mode";

    private enum StartupMode {
        EARLIEST, LATEST, RESUME
    }

    private final SubscriptionSetup subscription;
    private final String groupId;
    private final StartupMode startupMode;

    public KafkaPubSubRouteBuilder(SubscriptionSetup subscription, Environment environment) {
        super(
                environment.getProperty("anshar.kafka.brokers", ""),
                environment.getProperty("anshar.kafka.security.protocol", ""),
                environment.getProperty("anshar.kafka.security.sasl.mechanism", ""),
                environment.getProperty("anshar.kafka.sasl.username", ""),
                environment.getProperty("anshar.kafka.sasl.password", ""),
                environment.getProperty("anshar.kafka.clientId", "anshar")
        );
        this.subscription = subscription;
        this.groupId = environment.getProperty("anshar.kafka.pubsub.group-id", "anshar");
        this.startupMode = environment.getProperty(STARTUP_MODE_PROPERTY, StartupMode.class, StartupMode.EARLIEST);
        AvroClassSecurity.trustSiriAvroModel();
    }

    @Override
    public void configure() {
        String topic = subscription.getUrlMap().get(RequestType.SUBSCRIBE);
        boolean resume = startupMode == StartupMode.RESUME;
        String endpoint = "kafka:" + createConsumerConfig(
                topic, groupId, BYTE_ARRAY_DESERIALIZER, AVRO_DESERIALIZER)
                + "&autoCommitEnable=false"
                + switch (startupMode) {
                    case EARLIEST -> "&seekTo=BEGINNING";
                    case LATEST -> "&seekTo=END";
                    case RESUME -> "&autoOffsetReset=earliest&allowManualCommit=true&breakOnFirstError=true";
                }
                + "&additionalProperties[specific.avro.reader]=true";

        var route = from(endpoint).routeId("anshar.kafka.pubsub." + subscription.getInternalId());
        if (resume) {
            // The enqueue route removes Kafka headers before sending to the queue.
            route.setProperty(KafkaConstants.MANUAL_COMMIT, header(KafkaConstants.MANUAL_COMMIT));
        }
        route.filter(body().isNotNull())
                .process(new KafkaPubSubProcessor(subscription.getSubscriptionId(), subscription.getSubscriptionType()))
                .setHeader("subscriptionId", constant(subscription.getSubscriptionId()))
                .setHeader(INTERNAL_SIRI_DATA_TYPE, constant(subscription.getSubscriptionType().name()))
                .to(resume ? "direct:enqueue.message?synchronous=true" : "direct:enqueue.message")
                .end();
        if (resume) {
            route.process(exchange -> Objects.requireNonNull(
                    exchange.getProperty(KafkaConstants.MANUAL_COMMIT, KafkaManualCommit.class),
                    "Kafka manual commit is not available"
            ).commit());
        }
    }
}
