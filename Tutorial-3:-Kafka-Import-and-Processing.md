This tutorial serves to test the *KafkaImportApplication* and the *KafkaProcessingApplication* without having a Camunda database available. Therefore a new java application will be created  that is able to receive data in json format and then import it to a Apache Kafka with the help of the *KafkaImportApplication*. Afterwards the kafka data will be preprocessed using the *KafkaProcessingApplication*.

## 1 Create a new java project and integrate the Spark Importer

First, a new Maven project has to be created. The Group Id and Version has to be set as follows:

`Group Id: de.viadee.ki`
`Version: 1.0.0-SNAPSHOT`

whereas the Artifact ID can be chosen arbitrarily.

Next the pom.xml file must be adapted. Therefore, one has to create the dependency to the spark-importer and include the viadee-snapshot repository.

```
<repositories>
        <repository>
            <id>viadee-snapshots</id>
            <name>viadee Snapshots</name>
            <url>http://nexus.intern.viadee.de/repository/maven-snapshots/</url>
            <snapshots>
                <enabled>true</enabled>
            </snapshots>
        </repository>
        <repository>
            <id>viadee-releases</id>
            <name>viadee releases</name>
            <url>http://nexus.intern.viadee.de/repository/maven-releases/</url>
            <snapshots>
                <enabled>false</enabled>
            </snapshots>
        </repository>
</repositories>
```

```
<dependencies>
		<dependency>
			<groupId>junit</groupId>
			<artifactId>junit</artifactId>
			<version>3.8.1</version>
			<scope>test</scope>
		</dependency>

		<dependency>
			<groupId>de.viadee.ki</groupId>
			<artifactId>spark-importer</artifactId>
			<version>1.0-SNAPSHOT</version>
		</dependency>

		<dependency>
			<groupId>org.apache.kafka</groupId>
			<artifactId>kafka_${spark-scala.version}</artifactId>
			<version>${kafka.version}</version>
			<classifier>test</classifier>
		</dependency>

		<dependency>
			<groupId>org.apache.kafka</groupId>
			<artifactId>kafka-clients</artifactId>
			<version>${kafka.version}</version>
			<classifier>test</classifier>
		</dependency>

	</dependencies>
```

## 2  Import data to Kafka

In the new application we then first setup Zookeeper and Kafka and start a new server, that can be used to store the Camunda data. Since you do not have a Camunda database available yet, you can use the provided data [processInstance.json](/viadee/bpmn.ai/blob/develop/tutorials/spark%20importer/processInstance.json) and [variableUpdate.json](/viadee/bpmn.ai/blob/develop/tutorials/spark%20importer/variableUpdate.json). In the next step we have to create topics for the process instance and variable update data. After setting up a producer kafka can be filled with the two data tables.

```java
public class App {
    
	private final static String FILE_STREAM_INPUT_PROCESS_INSTANCE = "%PATH_TO_ROOT_FOLDER%\\bpmn.ai\\tutorials\\spark importer\\variableUpdate.json";
	private final static String FILE_STREAM_INPUT_VARIABLE_UPDATE = "%PATH_TO_ROOT_FOLDER%\\bpmn.ai\\tutorials\\spark importer\\processInstance.json";
	private final static String IMPORT_TEST_OUTPUT_DIRECTORY_PROCESS = "integration-test-result-kafka-import-process";

	private final static String TOPIC_PROCESS_INSTANCE = "processInstance";
	private final static String TOPIC_VARIABLE_UPDATE = "variableUpdate";
	
	private final static String ZOOKEEPER_HOST = "127.0.0.1";
	private final static String KAFKA_HOST = "127.0.0.1";
	private final static String KAFKA_PORT = "19092";
	
	private static EmbeddedZookeeper zkServer;
	private static ZkClient zkClient;
	private static KafkaServer kafkaServer;
	
	public static void main(String[] args) throws IOException {
        
	// setup Zookeeper
	zkServer = new EmbeddedZookeeper();
	String zkConnect = ZOOKEEPER_HOST + ":" + zkServer.port();
	zkClient = new ZkClient(zkConnect, 30000, 30000, ZKStringSerializer$.MODULE$);
	ZkUtils zkUtils = ZkUtils.apply(zkClient, false);

	// setup Kafka
	Properties brokerProps = new Properties();
	brokerProps.setProperty("zookeeper.connect", zkConnect);
	brokerProps.setProperty("broker.id", "0");
	brokerProps.setProperty("log.dirs", Files.createTempDirectory("kafka-").toAbsolutePath().toString());
	brokerProps.setProperty("listeners", "PLAINTEXT://" + KAFKA_HOST + ":" + KAFKA_PORT);
	brokerProps.setProperty("offsets.topic.replication.factor", "1");
	KafkaConfig config = new KafkaConfig(brokerProps);
	Time mock = new MockTime();
	kafkaServer = TestUtils.createServer(config, mock);

	// create topic
	AdminUtils.createTopic(zkUtils, TOPIC_PROCESS_INSTANCE, 1, 1, new Properties(),
			RackAwareMode.Disabled$.MODULE$);
	AdminUtils.createTopic(zkUtils, TOPIC_VARIABLE_UPDATE, 1, 1, new Properties(), RackAwareMode.Disabled$.MODULE$);

	// setup producer
	Properties producerProps = new Properties();
	producerProps.setProperty("bootstrap.servers", KAFKA_HOST + ":" + KAFKA_PORT);
	producerProps.setProperty("key.serializer", "org.apache.kafka.common.serialization.IntegerSerializer");
	producerProps.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
	KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);

	// fill in test data
	try (Stream<String> stream = Files.lines(Paths.get(FILE_STREAM_INPUT_PROCESS_INSTANCE))) {
		stream.forEach(l -> producer.send(new ProducerRecord<>(TOPIC_PROCESS_INSTANCE, 0, 0, l)));
	}

	try (Stream<String> stream = Files.lines(Paths.get(FILE_STREAM_INPUT_VARIABLE_UPDATE))) {
		stream.forEach(l -> producer.send(new ProducerRecord<>(TOPIC_VARIABLE_UPDATE, 0, 0, l)));
	}
}
}
```

If you now run the application, the kafka will be filled with data on the following server: "127.0.0.1:19092".

## 3 Import Kafka data

In the next step we can user the KafkaImportApplication to store the data locally. Therefore we use the following run configuration.

`Program arguments: -kb "127.0.0.1:19092" -fd "%PATH_TO_ROOT_FOLDER%" -bm "true"`

`VM arguments: -Dspark.master=local[*]`

## 4 Process Kafka data

As a last step the data can be prepocessed using the KafkaProcessingApplication. Therefore we use the following run configuration:

`Program arguments: -fs "%PATH_TO_ROOT_FOLDER%" -fd "%PATH_TO_ROOT_FOLDER%" -d ";" -of "csv"`

`VM arguments: -Dspark.master=local[*]`

To verify your results you can compare it with the [resultKafka.csv](/viadee/bpmn.ai/blob/develop/tutorials/spark%20importer/resultKafka.csv).