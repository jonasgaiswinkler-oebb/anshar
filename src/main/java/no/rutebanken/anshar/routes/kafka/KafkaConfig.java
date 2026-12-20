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

import org.apache.camel.builder.RouteBuilder;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;

public abstract class KafkaConfig extends RouteBuilder {


    public static final String CODESPACE_ID_KAFKA_HEADER_NAME = "codespaceId";

    private final static String jaasConfigContents = "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"%s\" password=\"%s\";";

    @Value("${anshar.kafka.et.enabled:false}")
    protected boolean publishEtToKafkaEnabled;
    @Value("${anshar.kafka.vm.enabled:false}")
    protected boolean publishVmToKafkaEnabled;
    @Value("${anshar.kafka.sx.enabled:false}")
    protected boolean publishSxToKafkaEnabled;

    @Value("${anshar.kafka.siri.enrich.et.enabled:false}")
    protected boolean kafkaEnrichEtEnabled;

    @Value("${anshar.kafka.security.protocol}")
    protected String securityProtocol;
    @Value("${anshar.kafka.security.sasl.mechanism}")
    protected String saslMechanism;
    @Value("${anshar.kafka.sasl.username}")
    protected String saslUsername;
    @Value("${anshar.kafka.sasl.password}")
    protected String saslPassword;
    @Value("${anshar.kafka.brokers}")
    protected String brokers;
    @Value("${anshar.kafka.clientId:}")
    protected String clientId;
    @Value("${anshar.kafka.compressionType:gzip}")
    private String compressionType;

    protected KafkaConfig() {
    }

    protected KafkaConfig(String brokers, String securityProtocol, String saslMechanism, String saslUsername,
                          String saslPassword, String clientId) {
        this.brokers = brokers;
        this.securityProtocol = securityProtocol;
        this.saslMechanism = saslMechanism;
        this.saslUsername = saslUsername;
        this.saslPassword = saslPassword;
        this.clientId = clientId;
    }

    protected String createConsumerConfig(String topicName) {
        return createConsumerConfig(topicName, clientId, "org.apache.kafka.common.serialization.StringDeserializer");
    }

    protected String createConsumerConfig(String topicName, String groupId, String valueDeserializer) {
        return createConsumerConfig(
                topicName,
                groupId,
                "org.apache.kafka.common.serialization.StringDeserializer",
                valueDeserializer
        );
    }

    protected String createConsumerConfig(
            String topicName,
            String groupId,
            String keyDeserializer,
            String valueDeserializer
    ) {
        String config = topicName;
        config += "?brokers=" + brokers;
        config += "&keyDeserializer=" + keyDeserializer;
        config += "&valueDeserializer=" + valueDeserializer;
        config += "&clientId=" + clientId;
        config += "&groupId=" + groupId;
        config += "&securityProtocol=" + securityProtocol;
        config += "&saslMechanism=" + saslMechanism;
        config += "&saslJaasConfig=" + getSaslJaasConfigString();
        return config;
    }

    protected String createProducerConfig(String topicName) {
        String config = topicName;
        config += "?brokers=" + brokers;
        config += "&valueSerializer=org.apache.kafka.common.serialization.StringSerializer";
        config += "&compressionCodec=" + compressionType;
        config += "&clientId=" + clientId;
        config += "&securityProtocol=" + securityProtocol;
        config += "&saslMechanism=" + saslMechanism;
        config += "&saslJaasConfig=" + getSaslJaasConfigString();
        return config;
    }

    private String getSaslJaasConfigString() {
        if (StringUtils.isEmpty(saslUsername) || StringUtils.isEmpty(saslPassword)) {
            return null;
        }
        return String.format(jaasConfigContents, saslUsername.trim(), saslPassword.trim());
    }
}
