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
import no.rutebanken.anshar.subscription.SiriDataType;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.entur.avro.realtime.siri.model.EstimatedVehicleJourneyRecord;
import org.entur.avro.realtime.siri.model.PtSituationElementRecord;
import org.entur.avro.realtime.siri.model.VehicleActivityRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaPubSubProcessorTest {

    @BeforeAll
    static void trustSiriAvroModel() {
        AvroClassSecurity.trustSiriAvroModel();
    }

    @Test
    void convertsEstimatedVehicleJourneyRecordsToSiriXml() throws Exception {
        EstimatedVehicleJourneyRecord journey = new EstimatedVehicleJourneyRecord();
        journey.setVehicleModes(java.util.List.of("RAIL"));
        journey.setLineRef("TST:Line:1");

        assertConverted(journey, SiriDataType.ESTIMATED_TIMETABLE, "EstimatedVehicleJourney");
    }

    @Test
    void convertsVehicleActivityRecordsToSiriXml() throws Exception {
        VehicleActivityRecord activity = VehicleActivityRecord.newBuilder()
                .setRecordedAtTime(null)
                .setValidUntilTime(null)
                .setProgressBetweenStops(null)
                .setMonitoredVehicleJourney(null)
                .build();

        assertConverted(activity, SiriDataType.VEHICLE_MONITORING, "VehicleActivity");
    }

    @Test
    void convertsSituationRecordsToSiriXml() throws Exception {
        PtSituationElementRecord situation = new PtSituationElementRecord();
        situation.setReportType("GENERAL");

        assertConverted(situation, SiriDataType.SITUATION_EXCHANGE, "PtSituationElement");
    }

    @Test
    void rejectsRecordTypeThatDoesNotMatchSubscription() {
        EstimatedVehicleJourneyRecord journey = new EstimatedVehicleJourneyRecord();
        DefaultExchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setBody(journey);

        assertThrows(IllegalArgumentException.class, () ->
                new KafkaPubSubProcessor("test-subscription", SiriDataType.SITUATION_EXCHANGE).process(exchange)
        );
    }

    private void assertConverted(Object record, SiriDataType type, String expectedElement) throws Exception {
        DefaultExchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setBody(record);

        new KafkaPubSubProcessor("test-subscription", type).process(exchange);

        assertTrue(exchange.getMessage().getBody(String.class).contains(expectedElement));
    }
}
