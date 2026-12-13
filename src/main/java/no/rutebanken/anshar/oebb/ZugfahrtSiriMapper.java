package no.rutebanken.anshar.oebb;

import org.apache.avro.generic.GenericRecord;
import uk.org.siri.siri21.ArrivalBoardingActivityEnumeration;
import uk.org.siri.siri21.CallStatusEnumeration;
import uk.org.siri.siri21.DataFrameRefStructure;
import uk.org.siri.siri21.DepartureBoardingActivityEnumeration;
import uk.org.siri.siri21.DestinationRef;
import uk.org.siri.siri21.DirectionRefStructure;
import uk.org.siri.siri21.EstimatedCall;
import uk.org.siri.siri21.EstimatedVehicleJourney;
import uk.org.siri.siri21.FramedVehicleJourneyRefStructure;
import uk.org.siri.siri21.JourneyPartInfoStructure;
import uk.org.siri.siri21.JourneyPlaceRefStructure;
import uk.org.siri.siri21.JourneyRelationStructure;
import uk.org.siri.siri21.JourneyRelationTypeEnumeration;
import uk.org.siri.siri21.JourneyRelationsStructure;
import uk.org.siri.siri21.LineRef;
import uk.org.siri.siri21.NaturalLanguagePlaceNameStructure;
import uk.org.siri.siri21.NaturalLanguageStringStructure;
import uk.org.siri.siri21.OperatorRefStructure;
import uk.org.siri.siri21.ProductCategoryRefStructure;
import uk.org.siri.siri21.QuayRefStructure;
import uk.org.siri.siri21.RecordedCall;
import uk.org.siri.siri21.RelatedCallStructure;
import uk.org.siri.siri21.RelatedJourney;
import uk.org.siri.siri21.RelatedJourneyPartStructure;
import uk.org.siri.siri21.StopAssignmentStructure;
import uk.org.siri.siri21.StopPointRefStructure;
import uk.org.siri.siri21.TrainNumberRefStructure;
import uk.org.siri.siri21.VehicleModesEnumeration;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;

/**
 * Maps the OEBB Flink {@code mmt_zugfahrt} Avro value (SIRI-shaped field names) to a SIRI 2.1
 * {@link EstimatedVehicleJourney}. The MMTIS SIRI API maps the same topic - keep both mappings in sync.
 */
public final class ZugfahrtSiriMapper {

    static final ZoneId DEFAULT_ZONE = ZoneId.of("Europe/Vienna");

    private ZugfahrtSiriMapper() {}

    public static EstimatedVehicleJourney toEstimatedVehicleJourney(GenericRecord source) {
        var journey = new EstimatedVehicleJourney();
        journey.setRecordedAtTime(time(str(source, "RecordedAtTime")));

        String lineRef = str(source, "LineRef");
        if (lineRef != null) {
            var line = new LineRef();
            line.setValue(lineRef);
            journey.setLineRef(line);
        }
        String directionRef = str(source, "DirectionRef");
        if (directionRef != null) {
            var direction = new DirectionRefStructure();
            direction.setValue(directionRef);
            journey.setDirectionRef(direction);
        }

        GenericRecord framed = rec(source, "FramedVehicleJourneyRef");
        if (framed == null) {
            throw new IllegalArgumentException("FramedVehicleJourneyRef is required by SIRI");
        }
        journey.setFramedVehicleJourneyRef(framedRef(str(framed, "DataFrameRef"), str(framed, "DatedVehicleJourneyRef")));

        Boolean extra = bool(source, "ExtraJourney");
        Boolean cancellation = bool(source, "Cancellation");
        checkAlteration(extra, cancellation);
        if (Boolean.TRUE.equals(extra) || cancellation == null) {
            journey.setExtraJourney(extra);
        } else {
            journey.setCancellation(cancellation);
        }

        String vehicleMode = str(source, "VehicleMode");
        if (vehicleMode != null) {
            journey.getVehicleModes().add(VehicleModesEnumeration.fromValue(vehicleMode));
        }
        String originRef = str(source, "OriginRef");
        if (originRef != null) {
            var origin = new JourneyPlaceRefStructure();
            origin.setValue(originRef);
            journey.setOriginRef(origin);
        }
        String originName = str(source, "OriginName");
        if (originName != null) {
            var origin = new NaturalLanguagePlaceNameStructure();
            origin.setValue(originName);
            journey.getOriginNames().add(origin);
        }
        String destinationRef = str(source, "DestinationRef");
        if (destinationRef != null) {
            var destination = new DestinationRef();
            destination.setValue(destinationRef);
            journey.setDestinationRef(destination);
        }
        String destinationName = str(source, "DestinationName");
        if (destinationName != null) {
            journey.getDestinationNames().add(name(destinationName));
        }
        journey.setMonitored(bool(source, "Monitored"));
        journey.setDataSource(str(source, "DataSource"));
        journey.setDelay(duration(str(source, "Delay")));

        String operatorRef = str(source, "OperatorRef");
        if (operatorRef != null) {
            journey.setOperatorRef(operatorRef(operatorRef));
        }
        String productCategoryRef = str(source, "ProductCategoryRef");
        if (productCategoryRef != null) {
            var productCategory = new ProductCategoryRefStructure();
            productCategory.setValue(productCategoryRef);
            journey.setProductCategoryRef(productCategory);
        }

        var trainNumbers = new EstimatedVehicleJourney.TrainNumbers();
        for (Object number : list(rec(source, "TrainNumbers"), "TrainNumberRef")) {
            if (number == null) continue;
            var trainNumberRef = new TrainNumberRefStructure();
            trainNumberRef.setValue(number.toString());
            trainNumbers.getTrainNumberReves().add(trainNumberRef);
        }
        if (!trainNumbers.getTrainNumberReves().isEmpty()) {
            journey.setTrainNumbers(trainNumbers);
        }

        journey.setIsCompleteStopSequence(bool(source, "IsCompleteStopSequence"));
        journey.setJourneyParts(journeyParts(source));
        journey.setRecordedCalls(recordedCalls(source));
        journey.setEstimatedCalls(estimatedCalls(source));
        journey.setJourneyRelations(journeyRelations(source));
        return journey;
    }

    private static void checkAlteration(Boolean extra, Boolean cancellation) {
        if (Boolean.TRUE.equals(extra) && Boolean.TRUE.equals(cancellation)) {
            throw new IllegalArgumentException("A journey or call cannot be both extra and cancelled in SIRI");
        }
    }

    private static EstimatedVehicleJourney.JourneyParts journeyParts(GenericRecord source) {
        var result = new EstimatedVehicleJourney.JourneyParts();
        for (GenericRecord input : records(rec(source, "JourneyParts"), "JourneyPartInfo")) {
            var part = new JourneyPartInfoStructure();
            part.setJourneyPartRef(str(input, "JourneyPartRef"));
            String operatorRef = str(input, "OperatorRef");
            if (operatorRef != null) {
                part.setOperatorRef(operatorRef(operatorRef));
            }
            part.setFromStopPointRef(stopPointRef(str(input, "FromStopPointRef")));
            part.setToStopPointRef(stopPointRef(str(input, "ToStopPointRef")));
            part.setStartTime(time(str(input, "StartTime")));
            part.setEndTime(time(str(input, "EndTime")));
            result.getJourneyPartInfos().add(part);
        }
        return result.getJourneyPartInfos().isEmpty() ? null : result;
    }

    private static JourneyRelationsStructure journeyRelations(GenericRecord source) {
        var result = new JourneyRelationsStructure();
        for (GenericRecord input : records(rec(source, "JourneyRelations"), "JourneyRelation")) {
            var relation = new JourneyRelationStructure();
            String type = str(input, "JourneyRelationType");
            if (type == null) {
                throw new IllegalArgumentException("JourneyRelationType is required by SIRI");
            }
            relation.setJourneyRelationType(JourneyRelationTypeEnumeration.fromValue(type));

            GenericRecord callInfo = rec(input, "CallInfo");
            GenericRecord partsSource = rec(input, "JourneyParts");
            if (callInfo != null && partsSource != null) {
                throw new IllegalArgumentException("JourneyRelation cannot contain both CallInfo and JourneyParts");
            }
            if (callInfo != null) {
                relation.setCallInfo(relatedCall(callInfo));
            } else if (partsSource != null) {
                var parts = new RelatedJourney.JourneyParts();
                for (GenericRecord inputPart : records(partsSource, "JourneyPartInfo")) {
                    var part = new RelatedJourneyPartStructure();
                    part.setFromStopPointRef(stopPointRef(str(inputPart, "FromStopPointRef")));
                    part.setToStopPointRef(stopPointRef(str(inputPart, "ToStopPointRef")));
                    part.setStartTime(time(str(inputPart, "StartTime")));
                    part.setEndTime(time(str(inputPart, "EndTime")));
                    parts.getJourneyPartInfos().add(part);
                }
                if (!parts.getJourneyPartInfos().isEmpty()) {
                    relation.setJourneyParts(parts);
                }
            }
            if (relation.getCallInfo() == null && relation.getJourneyParts() == null) {
                throw new IllegalArgumentException("JourneyRelation requires CallInfo or JourneyParts");
            }

            for (GenericRecord inputJourney : records(input, "RelatedJourney")) {
                var related = new RelatedJourney();
                GenericRecord relatedFramed = rec(inputJourney, "FramedVehicleJourneyRef");
                if (relatedFramed != null) {
                    related.setFramedVehicleJourneyRef(framedRef(str(relatedFramed, "DataFrameRef"), str(relatedFramed, "DatedVehicleJourneyRef")));
                }
                String relatedLine = str(inputJourney, "LineRef");
                if (relatedLine != null) {
                    var line = new LineRef();
                    line.setValue(relatedLine);
                    related.setLineRef(line);
                }
                String relatedTrainNumber = str(inputJourney, "TrainNumberRef");
                if (relatedTrainNumber != null) {
                    var number = new TrainNumberRefStructure();
                    number.setValue(relatedTrainNumber);
                    related.setTrainNumberRef(number);
                }
                GenericRecord relatedCallInfo = rec(inputJourney, "CallInfo");
                if (relatedCallInfo != null) {
                    related.setCallInfo(relatedCall(relatedCallInfo));
                }
                relation.getRelatedJourneies().add(related);
            }
            if (relation.getRelatedJourneies().isEmpty()) {
                throw new IllegalArgumentException("JourneyRelation requires a RelatedJourney");
            }
            result.getJourneyRelations().add(relation);
        }
        return result.getJourneyRelations().isEmpty() ? null : result;
    }

    private static RelatedCallStructure relatedCall(GenericRecord source) {
        var call = new RelatedCallStructure();
        call.setStopPointRef(requiredStopPointRef(str(source, "StopPointRef")));
        call.setAimedArrivalTime(time(str(source, "AimedArrivalTime")));
        call.setAimedDepartureTime(time(str(source, "AimedDepartureTime")));
        return call;
    }

    private static EstimatedVehicleJourney.EstimatedCalls estimatedCalls(GenericRecord source) {
        var result = new EstimatedVehicleJourney.EstimatedCalls();
        for (GenericRecord input : records(rec(source, "EstimatedCalls"), "EstimatedCall")) {
            var call = new EstimatedCall();
            call.setStopPointRef(requiredStopPointRef(str(input, "StopPointRef")));
            String stopPointName = str(input, "StopPointName");
            if (stopPointName != null) {
                call.getStopPointNames().add(name(stopPointName));
            }
            Boolean extra = bool(input, "ExtraCall");
            Boolean cancellation = bool(input, "Cancellation");
            checkAlteration(extra, cancellation);
            if (Boolean.TRUE.equals(extra) || cancellation == null) {
                call.setExtraCall(extra);
            } else {
                call.setCancellation(cancellation);
            }
            call.setRequestStop(bool(input, "RequestStop"));
            addCallNotes(call.getCallNotes(), input);
            call.setArrivalBoardingActivity(arrivalBoarding(str(input, "ArrivalBoardingActivity")));
            call.setDepartureBoardingActivity(departureBoarding(str(input, "DepartureBoardingActivity")));

            call.setArrivalStatus(callStatus(str(input, "ArrivalStatus")));
            call.setArrivalPlatformName(name(str(input, "ArrivalPlatformName")));
            addStopAssignment(call.getArrivalStopAssignments(), rec(input, "ArrivalStopAssignment"));
            call.setAimedArrivalTime(time(str(input, "AimedArrivalTime")));
            // xsd:choice - an unknown prediction replaces the expected time
            if (Boolean.TRUE.equals(bool(input, "ArrivalPredictionUnknown"))) {
                call.setArrivalPredictionUnknown("");
            } else {
                call.setExpectedArrivalTime(time(str(input, "ExpectedArrivalTime")));
            }

            call.setAimedDepartureTime(time(str(input, "AimedDepartureTime")));
            if (Boolean.TRUE.equals(bool(input, "DeparturePredictionUnknown"))) {
                call.setDeparturePredictionUnknown("");
            } else {
                call.setExpectedDepartureTime(time(str(input, "ExpectedDepartureTime")));
            }
            call.setDepartureStatus(callStatus(str(input, "DepartureStatus")));
            call.setDeparturePlatformName(name(str(input, "DeparturePlatformName")));
            addStopAssignment(call.getDepartureStopAssignments(), rec(input, "DepartureStopAssignment"));

            result.getEstimatedCalls().add(call);
        }
        return result.getEstimatedCalls().isEmpty() ? null : result;
    }

    private static EstimatedVehicleJourney.RecordedCalls recordedCalls(GenericRecord source) {
        var result = new EstimatedVehicleJourney.RecordedCalls();
        for (GenericRecord input : records(rec(source, "RecordedCalls"), "RecordedCall")) {
            var call = new RecordedCall();
            call.setStopPointRef(requiredStopPointRef(str(input, "StopPointRef")));
            String stopPointName = str(input, "StopPointName");
            if (stopPointName != null) {
                call.getStopPointNames().add(name(stopPointName));
            }
            Boolean extra = bool(input, "ExtraCall");
            Boolean cancellation = bool(input, "Cancellation");
            checkAlteration(extra, cancellation);
            if (Boolean.TRUE.equals(extra) || cancellation == null) {
                call.setExtraCall(extra);
            } else {
                call.setCancellation(cancellation);
            }
            call.setRequestStop(bool(input, "RequestStop"));
            addCallNotes(call.getCallNotes(), input);
            call.setArrivalBoardingActivity(arrivalBoarding(str(input, "ArrivalBoardingActivity")));
            call.setDepartureBoardingActivity(departureBoarding(str(input, "DepartureBoardingActivity")));

            call.setAimedArrivalTime(time(str(input, "AimedArrivalTime")));
            call.setExpectedArrivalTime(time(str(input, "ExpectedArrivalTime")));
            call.setActualArrivalTime(time(str(input, "ActualArrivalTime")));
            call.setArrivalStatus(callStatus(str(input, "ArrivalStatus")));
            call.setArrivalPlatformName(name(str(input, "ArrivalPlatformName")));
            addStopAssignment(call.getArrivalStopAssignments(), rec(input, "ArrivalStopAssignment"));

            call.setAimedDepartureTime(time(str(input, "AimedDepartureTime")));
            call.setExpectedDepartureTime(time(str(input, "ExpectedDepartureTime")));
            call.setActualDepartureTime(time(str(input, "ActualDepartureTime")));
            call.setDepartureStatus(callStatus(str(input, "DepartureStatus")));
            call.setDeparturePlatformName(name(str(input, "DeparturePlatformName")));
            addStopAssignment(call.getDepartureStopAssignments(), rec(input, "DepartureStopAssignment"));

            result.getRecordedCalls().add(call);
        }
        return result.getRecordedCalls().isEmpty() ? null : result;
    }

    private static void addStopAssignment(List<StopAssignmentStructure> target, GenericRecord source) {
        if (source == null) return;
        var assignment = new StopAssignmentStructure();
        assignment.setAimedQuayRef(quayRef(str(source, "AimedQuayRef")));
        assignment.setExpectedQuayRef(quayRef(str(source, "ExpectedQuayRef")));
        assignment.setActualQuayRef(quayRef(str(source, "ActualQuayRef")));
        addName(assignment.getAimedQuayNames(), str(source, "AimedQuayName"));
        addName(assignment.getExpectedQuayNames(), str(source, "ExpectedQuayName"));
        addName(assignment.getActualQuayNames(), str(source, "ActualQuayName"));
        if (assignment.getAimedQuayRef() != null || assignment.getExpectedQuayRef() != null
                || assignment.getActualQuayRef() != null || !assignment.getAimedQuayNames().isEmpty()
                || !assignment.getExpectedQuayNames().isEmpty() || !assignment.getActualQuayNames().isEmpty()) {
            target.add(assignment);
        }
    }

    private static void addCallNotes(List<NaturalLanguageStringStructure> target, GenericRecord call) {
        for (GenericRecord note : records(call, "CallNote")) {
            var name = name(str(note, "value"));
            if (name == null) {
                throw new IllegalArgumentException("CallNote must contain a value");
            }
            name.setLang(str(note, "lang"));
            target.add(name);
        }
    }

    private static FramedVehicleJourneyRefStructure framedRef(String frame, String journey) {
        if (frame == null || journey == null) {
            throw new IllegalArgumentException("FramedVehicleJourneyRef requires DataFrameRef and DatedVehicleJourneyRef");
        }
        var result = new FramedVehicleJourneyRefStructure();
        var dataFrame = new DataFrameRefStructure();
        dataFrame.setValue(frame);
        result.setDataFrameRef(dataFrame);
        result.setDatedVehicleJourneyRef(journey);
        return result;
    }

    private static StopPointRefStructure requiredStopPointRef(String value) {
        if (value == null) throw new IllegalArgumentException("StopPointRef is required by SIRI");
        return stopPointRef(value);
    }

    private static StopPointRefStructure stopPointRef(String value) {
        if (value == null) return null;
        var ref = new StopPointRefStructure();
        ref.setValue(value);
        return ref;
    }

    private static QuayRefStructure quayRef(String value) {
        if (value == null) return null;
        var ref = new QuayRefStructure();
        ref.setValue(value);
        return ref;
    }

    private static OperatorRefStructure operatorRef(String value) {
        var ref = new OperatorRefStructure();
        ref.setValue(value);
        return ref;
    }

    private static void addName(List<NaturalLanguageStringStructure> target, String value) {
        if (value != null) target.add(name(value));
    }

    private static NaturalLanguageStringStructure name(String value) {
        if (value == null) return null;
        var name = new NaturalLanguageStringStructure();
        name.setValue(value);
        return name;
    }

    private static CallStatusEnumeration callStatus(String value) {
        return value == null ? null : CallStatusEnumeration.fromValue(value);
    }

    private static ArrivalBoardingActivityEnumeration arrivalBoarding(String value) {
        return value == null ? null : ArrivalBoardingActivityEnumeration.fromValue(value);
    }

    private static DepartureBoardingActivityEnumeration departureBoarding(String value) {
        return value == null ? null : DepartureBoardingActivityEnumeration.fromValue(value);
    }

    /** Local timestamps (no offset) are interpreted as Europe/Vienna. */
    static ZonedDateTime time(String value) {
        if (value == null) return null;
        try {
            return LocalDateTime.parse(value).atZone(DEFAULT_ZONE);
        } catch (DateTimeParseException e) {
            return OffsetDateTime.parse(value).atZoneSameInstant(DEFAULT_ZONE);
        }
    }

    static Duration duration(String value) {
        return value == null ? null : Duration.parse(value);
    }

    // Field lookups tolerate fields missing from the writer schema
    private static Object get(GenericRecord record, String field) {
        if (record == null || record.getSchema().getField(field) == null) return null;
        return record.get(field);
    }

    private static String str(GenericRecord record, String field) {
        Object value = get(record, field);
        return value == null ? null : value.toString();
    }

    private static Boolean bool(GenericRecord record, String field) {
        return (Boolean) get(record, field);
    }

    private static GenericRecord rec(GenericRecord record, String field) {
        return (GenericRecord) get(record, field);
    }

    private static List<?> list(GenericRecord record, String field) {
        Object value = get(record, field);
        return value == null ? List.of() : (List<?>) value;
    }

    private static List<GenericRecord> records(GenericRecord record, String field) {
        return list(record, field).stream()
                .filter(GenericRecord.class::isInstance)
                .map(GenericRecord.class::cast)
                .toList();
    }
}
