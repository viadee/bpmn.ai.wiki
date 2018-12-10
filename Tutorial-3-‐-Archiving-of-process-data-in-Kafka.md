This tutorial explains how process data can be stored and archived in the Apache Kafka Streaming Platform.
First, we will look at how data is extracted from Camunda and stored in Kafka using the Polling Client.
For users who do not have a Camunda instance or Camunda process data available, this tutorial alternatively explains how JSON-based process data can be archived to Kafka (continue reading at [section 2](2.-Using-the-JSON-Import)).

## 1. Using the Polling Client
The Polling Client serves as an interface between the Camunda process engine and the Kafka Streaming Platform. The Client supports two polling modes: Polling via JDBC access from a Camunda database using an embedded Camunda engine and polling via the Camunda engines own REST API from an existing Camunda instance.
After cloning and building this repository, configure the Client to retrieve data from your Camunda Engine.

### 1.1. Configuration
The polling client can be configured on several levels, i.e. directly via the applications properties files or by setting environment variables (**recommended**).
First, we define where the Polling Client should store the data it has retrieved from Camunda.

#### Data Store Configuration

| Property  | Value | Example |
| ------------- | ------------- | ------------- |
| KAFKA_BOOTSTRAP_SERVERS  | *name:port*  | 127.0.0.1:19092 |

You can omit this property if you have no Kafka instance running yet (no process data will be stored then).

Next, set environment variables corresponding to the chosen polling mode.

#### REST Polling

| Property  | Value | Example |
| ------------- | ------------- | ------------- |
| SPRING_PROFILES_ACTIVE  | *rest*  | rest |
| CAMUNDA_REST_URL  | *url to camunda rest api*  | http://localhost:8080/engine-rest/ |
| CAMUNDA_REST_USERNAME  | *(optional) username for authentication*  | demo |
| CAMUNDA_REST_PASSWORD  | *(optional) password for authentication*  | demo |

#### JDBC Polling

| Property  | Value | Example |
| ------------- | ------------- | ------------- |
| SPRING_PROFILES_ACTIVE  | *jdbc*  | jdbc |
| CAMUNDA_JDBC_URL  | *jdbc url*  | |
| CAMUNDA_JDBC_USERNAME  | *db username*  | demo |
| CAMUNDA_JDBC_PASSWORD  | *db password*  | demo |

#### Further configurations

Further configurations can be made via the applications property file *application.properties*, e.g. setting the polling interval (default: every 30000 ms).

### 1.2. Run the Polling Client
Run the *PollingClientApllication* to extract the process data and store them in Kafka.

## 2. Using the JSON-Import
This part of the tutorial serves to store process data in Apache Kafka **without having a Camunda database available**.

### 2.1. Create a new java project and integrate the Spark Importer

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
<properties>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <maven.compiler.source>1.8</maven.compiler.source>
        <maven.compiler.target>1.8</maven.compiler.target>
        <spark-scala.version>2.11</spark-scala.version>
        <kafka.version>0.11.0.3</kafka.version>
</properties>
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

## 2.2.  Import data to Kafka

In the new application we then first setup Zookeeper and Kafka and start a new server, that can be used to store the Camunda data. Since you do not have a Camunda database available yet, you can use the provided data [processInstance.json]() and [variableUpdate.json](). In the next step we have to create topics for the process instance and variable update data. After setting up a producer kafka can be filled with the two data tables.

```java
package de.viadee.tutorial;


import kafka.admin.AdminUtils;
import kafka.admin.RackAwareMode;
import kafka.server.KafkaConfig;
import kafka.server.KafkaServer;
import kafka.utils.MockTime;
import kafka.utils.TestUtils;
import kafka.utils.ZKStringSerializer$;
import kafka.utils.ZkUtils;
import kafka.zk.EmbeddedZookeeper;
import org.I0Itec.zkclient.ZkClient;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.utils.Time;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.stream.Stream;

public class KafkaProducerApp {

    private final static String FILE_STREAM_INPUT_PROCESS_INSTANCE = "./resources/variableUpdate.json";
    private final static String FILE_STREAM_INPUT_VARIABLE_UPDATE = "./resources/processInstance.json";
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

        System.out.println("Kafka Server is running and listening on " + KAFKA_HOST + ":" + KAFKA_PORT + " ...");
    }
}
```

If you now run the application, the kafka will be filled with data on the following server: "127.0.0.1:19092".


## 3. Next steps
In tutorial 4 "Kafka Import and Preprocessing", we will look at how to import and preprocess the data in Spark.
