package no.rutebanken.anshar.oebb;

import no.rutebanken.anshar.routes.siri.helpers.SiriVersionConverter;
import no.rutebanken.anshar.routes.siri.handlers.OutboundIdMappingPolicy;
import no.rutebanken.anshar.routes.siri.processor.CodespaceOutboundProcessor;
import no.rutebanken.anshar.routes.siri.processor.CodespaceProcessor;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.io.ClassPathResource;
import uk.org.siri.siri21.EstimatedCall;
import uk.org.siri.siri21.EstimatedTimetableDeliveryStructure;
import uk.org.siri.siri21.EstimatedVehicleJourney;
import uk.org.siri.siri21.EstimatedVersionFrameStructure;
import uk.org.siri.siri21.RecordedCall;
import uk.org.siri.siri21.ServiceDelivery;
import uk.org.siri.siri21.Siri;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZugfahrtSiriMapperTest {

    private static final Schema SCHEMA = loadSchema();

    @Test
    void mapsJourneyWithCalls() throws Exception {
        GenericRecord value = journey("2026-12-13", "at:obb:DatedVehicleJourney:644:2026-12-13");
        value.put("Cancellation", false);
        value.put("Delay", "PT3M");
        value.put("TrainNumbers", record(SCHEMA, "TrainNumbers", "TrainNumberRef", List.of("644")));

        GenericRecord recorded = record(arrayItem(SCHEMA, "RecordedCalls", "RecordedCall"),
                "StopPointRef", "at:obb:Quay:1", "AimedDepartureTime", "2026-12-13T10:00:00",
                "ActualDepartureTime", "2026-12-13T10:02:00+01:00");
        recorded.put("DepartureStopAssignment", record(fieldSchema(recorded.getSchema(), "DepartureStopAssignment"),
                "AimedQuayRef", "at:obb:Quay:1a", "AimedQuayName", "1A"));
        value.put("RecordedCalls", record(SCHEMA, "RecordedCalls", "RecordedCall", List.of(recorded)));

        GenericRecord estimated = record(arrayItem(SCHEMA, "EstimatedCalls", "EstimatedCall"),
                "StopPointRef", "at:obb:Quay:2", "AimedArrivalTime", "2026-12-13T11:00:00",
                "ExpectedArrivalTime", "2026-12-13T11:05:00", "ArrivalPredictionUnknown", true,
                "ExpectedDepartureTime", "2026-12-13T11:07:00", "Cancellation", true);
        value.put("EstimatedCalls", record(SCHEMA, "EstimatedCalls", "EstimatedCall", List.of(estimated)));

        EstimatedVehicleJourney journey = ZugfahrtSiriMapper.toEstimatedVehicleJourney(value);

        assertEquals("2026-12-13", journey.getFramedVehicleJourneyRef().getDataFrameRef().getValue());
        assertEquals("at:obb:DatedVehicleJourney:644:2026-12-13", journey.getFramedVehicleJourneyRef().getDatedVehicleJourneyRef());
        assertEquals(Boolean.FALSE, journey.isCancellation());
        assertEquals(Duration.ofMinutes(3), journey.getDelay());
        assertEquals("644", journey.getTrainNumbers().getTrainNumberReves().get(0).getValue());

        RecordedCall recordedCall = journey.getRecordedCalls().getRecordedCalls().get(0);
        assertEquals(ZonedDateTime.of(2026, 12, 13, 10, 0, 0, 0, ZoneId.of("Europe/Vienna")), recordedCall.getAimedDepartureTime());
        assertEquals(ZonedDateTime.of(2026, 12, 13, 10, 2, 0, 0, ZoneId.of("Europe/Vienna")), recordedCall.getActualDepartureTime());
        assertEquals("at:obb:Quay:1a", recordedCall.getDepartureStopAssignments().get(0).getAimedQuayRef().getValue());
        assertTrue(recordedCall.getArrivalStopAssignments().isEmpty());

        EstimatedCall estimatedCall = journey.getEstimatedCalls().getEstimatedCalls().get(0);
        assertEquals("", estimatedCall.getArrivalPredictionUnknown());
        assertNull(estimatedCall.getExpectedArrivalTime(), "unknown prediction replaces the expected time");
        assertEquals(ZonedDateTime.of(2026, 12, 13, 11, 7, 0, 0, ZoneId.of("Europe/Vienna")), estimatedCall.getExpectedDepartureTime());
        assertEquals(Boolean.TRUE, estimatedCall.isCancellation());

        String siri20Xml = org.rutebanken.siri20.util.SiriXml.toXml(SiriVersionConverter.toSiri20(wrap(journey)));
        assertTrue(siri20Xml.contains("at:obb:DatedVehicleJourney:644:2026-12-13"), siri20Xml);
    }

    @Test
    void emitsOebbDataSourceAfterConfiguredCodespaceMapping() throws Exception {
        var properties = new YamlPropertiesFactoryBean();
        properties.setResources(new ClassPathResource("subscriptions-oebb-zugfahrt.yml"));
        String datasetId = properties.getObject().getProperty("anshar.subscriptions[0].datasetId");
        GenericRecord value = journey("2026-12-13", "J1");
        value.put("DataSource", "at:obb");

        for (OutboundIdMappingPolicy policy : OutboundIdMappingPolicy.values()) {
            Siri siri = wrap(ZugfahrtSiriMapper.toEstimatedVehicleJourney(value));
            new CodespaceProcessor(datasetId).process(siri);
            new CodespaceOutboundProcessor(policy).process(siri);

            String xml = org.rutebanken.siri20.util.SiriXml.toXml(SiriVersionConverter.toSiri20(siri));
            assertTrue(xml.contains("<DataSource>at:obb</DataSource>"), xml);
        }
    }

    @Test
    void rejectsJourneyThatIsBothExtraAndCancelled() {
        GenericRecord value = journey("2026-12-13", "J1");
        value.put("ExtraJourney", true);
        value.put("Cancellation", true);

        assertThrows(IllegalArgumentException.class, () -> ZugfahrtSiriMapper.toEstimatedVehicleJourney(value));
    }

    @Test
    void rejectsJourneyWithoutFramedVehicleJourneyRef() {
        GenericRecord value = new GenericData.Record(SCHEMA);

        assertThrows(IllegalArgumentException.class, () -> ZugfahrtSiriMapper.toEstimatedVehicleJourney(value));
    }

    private static GenericRecord journey(String dataFrameRef, String datedVehicleJourneyRef) {
        GenericRecord value = new GenericData.Record(SCHEMA);
        value.put("RecordedAtTime", "2026-12-13T09:59:00");
        value.put("FramedVehicleJourneyRef", record(fieldSchema(SCHEMA, "FramedVehicleJourneyRef"),
                "DataFrameRef", dataFrameRef, "DatedVehicleJourneyRef", datedVehicleJourneyRef));
        return value;
    }

    private static Siri wrap(EstimatedVehicleJourney journey) {
        var frame = new EstimatedVersionFrameStructure();
        frame.getEstimatedVehicleJourneies().add(journey);
        var delivery = new EstimatedTimetableDeliveryStructure();
        delivery.setVersion("2.1");
        delivery.getEstimatedJourneyVersionFrames().add(frame);
        var serviceDelivery = new ServiceDelivery();
        serviceDelivery.setResponseTimestamp(ZonedDateTime.now());
        serviceDelivery.getEstimatedTimetableDeliveries().add(delivery);
        var siri = new Siri();
        siri.setVersion("2.1");
        siri.setServiceDelivery(serviceDelivery);
        return siri;
    }

    /** Non-null branch of a nullable union field */
    private static Schema fieldSchema(Schema parent, String field) {
        Schema schema = parent.getField(field).schema();
        return schema.getType() == Schema.Type.UNION
                ? schema.getTypes().stream().filter(s -> s.getType() != Schema.Type.NULL).findFirst().orElseThrow()
                : schema;
    }

    private static Schema arrayItem(Schema parent, String wrapperField, String arrayField) {
        Schema array = fieldSchema(fieldSchema(parent, wrapperField), arrayField);
        Schema item = array.getElementType();
        return item.getType() == Schema.Type.UNION
                ? item.getTypes().stream().filter(s -> s.getType() != Schema.Type.NULL).findFirst().orElseThrow()
                : item;
    }

    private static GenericRecord record(Schema parent, String wrapperField, String arrayField, List<?> items) {
        return record(fieldSchema(parent, wrapperField), arrayField, items);
    }

    private static GenericRecord record(Schema schema, Object... fieldValuePairs) {
        GenericRecord record = new GenericData.Record(schema);
        for (int i = 0; i < fieldValuePairs.length; i += 2) {
            record.put((String) fieldValuePairs[i], fieldValuePairs[i + 1]);
        }
        return record;
    }

    private static Schema loadSchema() {
        try (InputStream in = ZugfahrtSiriMapperTest.class.getResourceAsStream("/oebb/zugfahrt-schema.avsc")) {
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
