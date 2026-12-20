# Usage

# Build
- mvn clean package -Dmaven.test.skip=true

# Run
The Google SDK requires the path to a credentials-file as an environment variable to allow startup. 
This is not used by the application by default, but it still needs to exist.

A dummy-credentials file is provided, and can be set by 
`export GOOGLE_APPLICATION_CREDENTIALS=src/main/resources/dummy_credentials.json` (Mac/Linux) before starting the application.
To start the application, run 
`java -jar target/anshar-0.0.1-SNAPSHOT.jar`

The app will start with subscriptions defined in `resources/subscription-example.yml`. For subscriptions of type `SUBSCRIBE`, an inbound URL is required - this is defined in property `anshar.inbound.url`. 

When the app has started, an admin-gui will be available at http://localhost:8012/anshar/stats 

# Using the container image

An image is build on every push to Entur's master branch.

To run the image:

```shell
# With default configuration
docker run -p 8012:8012 docker.io/entur/anshar:latest
# With custom properties. In this example, application.properties' anshar.subscriptions.config.path should be "/subscriptions.yml"
docker run -p 8012:8012 --mount type=bind,source=/path/to/application.properties,target=/application.properties --mount type=bind,source=/path/to/subscriptions.yml,target=/subscriptions.yml docker.io/entur/anshar:latest

# a more extensive example using podman
podman run -p 8012:8012 --rm \
  -v `pwd`/src/main/resources/application.properties:/application.properties:z \
  -v `pwd`/src/main/resources/subscriptions-example.yml:/subscriptions.yml:z \
  -v `pwd`/src/main/resources/dummy_credentials.json:/credentials.json:z \
  -v `pwd`/src/main/resources/logback.xml:/logback.xml:z \
  -e GOOGLE_APPLICATION_CREDENTIALS=/credentials.json \
  -e JAVA_TOOL_OPTIONS="-Dlogging.config=/logback.xml" \
  docker.io/entur/anshar:latest
```

# SIRI Subscription
- Supports SIRI 2.0 SubscriptionRequest
- HTTP POST https://api.entur.io/realtime/v1/subscribe
- Vendor-specific subscriptions can be obtained by specifying datasetId in url (e.g. http://api.entur.io/realtime/v1/subscribe/RUT) 
 
# SIRI GetServiceRequest
- Supports SIRI 2.0 ServiceRequests
- HTTP POST https://api.entur.io/realtime/v1/services
- Vendor-specific data can be obtained by specifying datasetId in url (e.g. http://api.entur.io/realtime/v1/services/RUT)
- *NOTE:* For periodic requests, RequestorRef may be reused to only get "changes since last request" - see requestorId below for how often requests must be made.

# SIRI common
- To obtain the original ID a query-parameter can be added to the service/subscribe-url - i.e. `?useOriginalId=true`

# REST API

## Example URL's
- HTTP GET https://api.entur.io/realtime/v1/rest/sx
- HTTP GET https://api.entur.io/realtime/v1/rest/vm
- HTTP GET https://api.entur.io/realtime/v1/rest/et

## Optional parameters

### datasetId
- E.g. _datasetId=RUT_
- Limits the results to original dataset-provider

### excludedDatasetIds
- Comma-separated list of datasets to exclude from result
- E.g. _excludedDatasetIds=RUT,NSB_
- Limits result by excluding the provided datasetIds
- *Note:* Valid for VM and ET requests - both HTTP GET and POST

### requestorId
- E.g. _requestorId=f5907670-9777-11e6-ae22-56b6b649961_
- Value needs to be unique for as long as only updated data are needed, a generated UUID is a good choice
- First request creates a short lived session, which times out when no requests are made for 2 minutes
- Subsequent requests returns only changes since last request with the same requestorId
- When the session has timed out, the next request returns all data again

### useOriginalId
- E.g. _useOriginalId=true_
- Instructs Anshar to return datasets with the original, unaltered IDs.

### maxSize
- E.g. _maxSize=100_
- Default is 1000 for VM, SX and FM, and no limit when _datasetId_ is set
- ET has no default limit, and _maxSize_ is only supported for HTTP GET
- Limits the number of elements in the returned result. Include a _requestorId_ to get the remaining elements in the next request.
- If more data exists, the attribute _MoreData_ will be set to _true_ 
 
# OEBB Zugfahrt ET from Kafka (MVP)

Anshar can consume SIRI ET journeys from the OEBB Flink `mmt_zugfahrt` Avro topic
(`no.rutebanken.anshar.oebb`) and serve them to SIRI subscribers (`/anshar/subscribe`) and
service requests like any other ET subscription.

- Records are mapped to SIRI 2.1 (same mapping as the MMTIS SIRI API on this topic) and enter the regular
  ingestion route as deliveries of the internal `KAFKA_PUBSUB` subscription in
  `subscriptions-oebb-zugfahrt.yml`.
- Partitions are assigned manually and always start at the **latest** offset; there is no consumer
  group, no offset commit and no replay. After a restart, Anshar only knows journeys updated since
  then, and data published while it was down is lost.
- Tombstones are ignored (Anshar has no ET delete); journeys expire after their last call.
- Run a single instance: every PROXY instance would consume the topic.
- The OEBB subscription uses dataset ID `at:obb`, also emitted as journey `DataSource`.
  Use `DATASET_ID=at:obb` when subscribing only to this dataset.

Configuration is in `application.properties` (`anshar.oebb.zugfahrt.*`). By default it reads the
variable names used by the Flink job. The broker CA of the test cluster is bundled
(`src/main/resources/oebb/eventhub-ca-tst.crt`); `KAFKA_SSL_CA_LOCATION` points to another PEM file.

```shell
set -a; . scripts/oebb/.env; set +a     # KAFKA_BOOTSTRAP_SERVERS_TST, KAFKA_MMT_USERNAME, KAFKA_MMT_PASSWORD,
                             # KAFKA_TOPIC_ESTIMATEDVEHICLEJOURNEYS, KAFKA_SCHEMA_REG_TST, SCHEMAREGISTRY_*_TST
export GOOGLE_APPLICATION_CREDENTIALS=src/main/resources/dummy_credentials.json
java -jar target/anshar-0.0.1-SNAPSHOT.jar \
  --anshar.subscriptions.config.path=subscriptions-oebb-zugfahrt.yml \
  --anshar.oebb.zugfahrt.kafka.enabled=true
```

Consider `--anshar.outbound.batch.window.et=5s` to send one webhook POST per window instead of one
per update. `ProducerRef` in deliveries is `at:obb` (`anshar.siri.default.producerRef`).

## Local debugging scripts (`scripts/oebb/`)

```shell
# Once: create the settings file (gitignored) from the template and fill it in
cp scripts/oebb/.env.example scripts/oebb/.env

# Terminal 1: build if needed, then start Anshar with the Kafka consumer and plain-text logs
#   (--build to rebuild, --debug for a JDWP port on localhost:5005; see the script header for variables)
scripts/oebb/start-anshar.sh

# Terminal 2: start a local webhook, subscribe to SIRI 2.1 ET, log every message, terminate on Ctrl-C
scripts/oebb/run-subscription-test.sh
#   e.g. RUN_SECONDS=60 RECEIVER_ARGS=--pretty scripts/oebb/run-subscription-test.sh
```

- `webhook-receiver.py` - the consumer address; prints one line per message and saves each message
  to `target/siri-webhook/<run>/`.
- `subscribe.sh subscribe|terminate` - sends a `SubscriptionRequest` / `TerminateSubscriptionRequest`
  to `POST /anshar/subscribe` (optional `LINE_REFS` filter, `DATASET_ID` for `/anshar/subscribe/<id>`).
- The Anshar log is also written to `target/anshar-local.log`; `/anshar/stats` shows subscriptions.
- The admin pages (`/anshar/stats` etc.) use basic auth with `anshar.login.username` /
  `anshar.login.password`, which are empty by default, so every request gets 401. Set
  `ANSHAR_LOGIN_USERNAME` and `ANSHAR_LOGIN_PASSWORD` in `scripts/oebb/.env`. The Spring defaults
  `spring.security.user.*` (`usr`/`pwd`) do not apply to these pages.
