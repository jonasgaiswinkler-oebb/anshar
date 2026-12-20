package no.rutebanken.anshar.routes.kafka;

import no.rutebanken.anshar.subscription.SiriDataType;
import no.rutebanken.anshar.subscription.SubscriptionSetup;
import no.rutebanken.anshar.subscription.helpers.RequestType;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.camel.component.kafka.SeekPolicy;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.impl.DefaultCamelContext;
import org.entur.avro.realtime.siri.model.VehicleActivityRecord;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.mock.env.MockEnvironment;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class KafkaPubSubRouteBuilderTest {

    @Test
    void defaultsToReplayingFromTheBeginningWithoutCommitting() throws Exception {
        assertSeekWithoutCommit(new MockEnvironment(), SeekPolicy.BEGINNING);
    }

    @Test
    void canStartAtTheEndWithoutCommittingViaEnvironmentVariable() throws Exception {
        MockEnvironment environment = new MockEnvironment().withProperty("anshar.kafka.pubsub.startup-mode", "EARLIEST");
        environment.getPropertySources().addFirst(new SystemEnvironmentPropertySource(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                Map.of("ANSHAR_KAFKA_PUBSUB_STARTUPMODE", "LATEST")
        ));
        ConfigurationPropertySources.attach(environment);
        assertSeekWithoutCommit(environment, SeekPolicy.END);
    }

    @Test
    void resumesWithoutForcingASeekAndCommitsOnlyAfterHandoff() throws Exception {
        KafkaManualCommit commit = mock(KafkaManualCommit.class);
        Exchange result = runResumeRoute(new VehicleActivityRecord(), commit, exchange -> verifyNoInteractions(commit));

        assertNull(result.getException());
        verify(commit).commit();
    }

    @Test
    void doesNotCommitWhenHandoffFails() throws Exception {
        KafkaManualCommit commit = mock(KafkaManualCommit.class);
        Exchange result = runResumeRoute(new VehicleActivityRecord(), commit, exchange -> {
            throw new IllegalStateException("Queue unavailable");
        });

        assertTrue(result.isFailed());
        verifyNoInteractions(commit);
    }

    @Test
    void commitsSkippedTombstones() throws Exception {
        KafkaManualCommit commit = mock(KafkaManualCommit.class);
        Processor enqueue = mock(Processor.class);
        Exchange result = runResumeRoute(null, commit, enqueue);

        assertNull(result.getException());
        verifyNoInteractions(enqueue);
        verify(commit).commit();
    }

    private void assertSeekWithoutCommit(MockEnvironment environment, SeekPolicy seekPolicy) throws Exception {
        try (DefaultCamelContext context = new DefaultCamelContext()) {
            KafkaEndpoint endpoint = addRoute(context, environment);
            var configuration = endpoint.getConfiguration();
            assertEquals(seekPolicy, configuration.getSeekTo());
            assertFalse(configuration.isAutoCommitEnable());
            assertFalse(configuration.isAllowManualCommit());
            assertTrue(endpoint.getEndpointUri().contains(
                    "keyDeserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer"));
            assertTrue(endpoint.getEndpointUri().contains(
                    "valueDeserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer"));
        }
    }

    private Exchange runResumeRoute(Object body, KafkaManualCommit commit, Processor enqueue) throws Exception {
        try (DefaultCamelContext context = new DefaultCamelContext()) {
            var configuration = addRoute(context, new MockEnvironment()
                    .withProperty("anshar.kafka.pubsub.startup-mode", "RESUME")).getConfiguration();
            assertNull(configuration.getSeekTo());
            assertEquals("earliest", configuration.getAutoOffsetReset());
            assertFalse(configuration.isAutoCommitEnable());
            assertTrue(configuration.isAllowManualCommit());
            assertTrue(configuration.isBreakOnFirstError());
            AdviceWith.adviceWith(context, context.getRouteDefinitions().getFirst().getId(),
                    advice -> advice.replaceFromWith("direct:input"));
            context.addRoutes(new RouteBuilder() {
                @Override
                public void configure() {
                    from("direct:enqueue.message").removeHeaders("*").process(enqueue);
                }
            });
            context.start();
            try (var producer = context.createProducerTemplate()) {
                return producer.send("direct:input", exchange -> {
                    exchange.getMessage().setBody(body);
                    exchange.getMessage().setHeader(KafkaConstants.MANUAL_COMMIT, commit);
                });
            }
        }
    }

    private KafkaEndpoint addRoute(DefaultCamelContext context, MockEnvironment environment) throws Exception {
        environment.setProperty("anshar.kafka.brokers", "localhost:9092");
        SubscriptionSetup subscription = new SubscriptionSetup();
        subscription.setSubscriptionMode(SubscriptionSetup.SubscriptionMode.KAFKA_PUBSUB);
        subscription.setSubscriptionType(SiriDataType.VEHICLE_MONITORING);
        subscription.setSubscriptionId("test");
        subscription.setUrlMap(Map.of(RequestType.SUBSCRIBE, "test.topic"));
        context.addRoutes(new KafkaPubSubRouteBuilder(subscription, environment));
        return context.getEndpoint(context.getRouteDefinitions().getFirst().getInput().getEndpointUri(), KafkaEndpoint.class);
    }
}
