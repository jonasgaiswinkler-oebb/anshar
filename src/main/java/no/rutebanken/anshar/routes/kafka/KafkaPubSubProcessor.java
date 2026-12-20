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

import no.rutebanken.anshar.subscription.SiriDataType;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.entur.avro.realtime.siri.converter.avro2jaxb.Avro2JaxbConverter;
import org.entur.avro.realtime.siri.model.EstimatedJourneyVersionFrameRecord;
import org.entur.avro.realtime.siri.model.EstimatedTimetableDeliveryRecord;
import org.entur.avro.realtime.siri.model.EstimatedVehicleJourneyRecord;
import org.entur.avro.realtime.siri.model.PtSituationElementRecord;
import org.entur.avro.realtime.siri.model.ServiceDeliveryRecord;
import org.entur.avro.realtime.siri.model.SiriRecord;
import org.entur.avro.realtime.siri.model.SituationExchangeDeliveryRecord;
import org.entur.avro.realtime.siri.model.VehicleActivityRecord;
import org.entur.avro.realtime.siri.model.VehicleMonitoringDeliveryRecord;
import org.entur.siri21.util.SiriXml;

import java.util.List;

public class KafkaPubSubProcessor implements Processor {

    private final String subscriptionId;
    private final SiriDataType subscriptionType;

    public KafkaPubSubProcessor(String subscriptionId, SiriDataType subscriptionType) {
        this.subscriptionId = subscriptionId;
        this.subscriptionType = subscriptionType;
    }

    @Override
    public void process(Exchange exchange) throws Exception {
        Object body = exchange.getIn().getBody();
        SiriRecord siriRecord = toSiriRecord(body);
        exchange.getMessage().setBody(SiriXml.toXml(Avro2JaxbConverter.convert(siriRecord)));
    }

    private SiriRecord toSiriRecord(Object body) {
        if (body instanceof SiriRecord siriRecord) {
            return validateDeliveryType(siriRecord);
        }

        ServiceDeliveryRecord.Builder serviceDelivery = ServiceDeliveryRecord.newBuilder()
                .setResponseTimestamp(null)
                .setProducerRef(null)
                .setRequestMessageRef(null)
                .setMoreData(null);
        switch (subscriptionType) {
            case ESTIMATED_TIMETABLE -> {
                if (!(body instanceof EstimatedVehicleJourneyRecord journey)) {
                    throw unexpectedRecord(body);
                }
                EstimatedJourneyVersionFrameRecord frame = EstimatedJourneyVersionFrameRecord.newBuilder()
                        .setRecordedAtTime(journey.getRecordedAtTime())
                        .setEstimatedVehicleJourneys(List.of(journey))
                        .build();
                EstimatedTimetableDeliveryRecord delivery = EstimatedTimetableDeliveryRecord.newBuilder()
                        .setVersion("2.1")
                        .setResponseTimestamp(null)
                        .setEstimatedJourneyVersionFrames(List.of(frame))
                        .build();
                serviceDelivery.setEstimatedTimetableDeliveries(List.of(delivery));
            }
            case VEHICLE_MONITORING -> {
                if (!(body instanceof VehicleActivityRecord activity)) {
                    throw unexpectedRecord(body);
                }
                VehicleMonitoringDeliveryRecord delivery = VehicleMonitoringDeliveryRecord.newBuilder()
                        .setVersion("2.1")
                        .setResponseTimestamp(null)
                        .setVehicleActivities(List.of(activity))
                        .build();
                serviceDelivery.setVehicleMonitoringDeliveries(List.of(delivery));
            }
            case SITUATION_EXCHANGE -> {
                if (!(body instanceof PtSituationElementRecord situation)) {
                    throw unexpectedRecord(body);
                }
                SituationExchangeDeliveryRecord delivery = SituationExchangeDeliveryRecord.newBuilder()
                        .setVersion("2.1")
                        .setResponseTimestamp(null)
                        .setSituations(List.of(situation))
                        .build();
                serviceDelivery.setSituationExchangeDeliveries(List.of(delivery));
            }
            default -> throw new IllegalArgumentException("Unsupported KAFKA_PUBSUB type: " + subscriptionType);
        }

        return SiriRecord.newBuilder()
                .setVersion("2.1")
                .setServiceDelivery(serviceDelivery.build())
                .setServiceRequest(null)
                .setSubscriptionRequest(null)
                .setSubscriptionResponse(null)
                .setTerminateSubscriptionRequest(null)
                .setTerminateSubscriptionResponse(null)
                .setHeartbeatNotification(null)
                .build();
    }

    private SiriRecord validateDeliveryType(SiriRecord siriRecord) {
        ServiceDeliveryRecord delivery = siriRecord.getServiceDelivery();
        if (delivery == null) {
            throw new IllegalArgumentException("Kafka SIRI record has no ServiceDelivery for subscription " + subscriptionId);
        }

        boolean hasEt = !delivery.getEstimatedTimetableDeliveries().isEmpty();
        boolean hasVm = !delivery.getVehicleMonitoringDeliveries().isEmpty();
        boolean hasSx = !delivery.getSituationExchangeDeliveries().isEmpty();
        boolean matchingType = switch (subscriptionType) {
            case ESTIMATED_TIMETABLE -> hasEt && !hasVm && !hasSx;
            case VEHICLE_MONITORING -> hasVm && !hasEt && !hasSx;
            case SITUATION_EXCHANGE -> hasSx && !hasEt && !hasVm;
            default -> false;
        };
        if (!matchingType) {
            throw new IllegalArgumentException(
                    "Kafka SIRI record does not contain only " + subscriptionType + " data for subscription " + subscriptionId
            );
        }
        return siriRecord;
    }

    private IllegalArgumentException unexpectedRecord(Object body) {
        return new IllegalArgumentException(
                "Unexpected Kafka record type for " + subscriptionType + " subscription " + subscriptionId + ": "
                        + (body == null ? "null" : body.getClass().getName())
        );
    }
}
