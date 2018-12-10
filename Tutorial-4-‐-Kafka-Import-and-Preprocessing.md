This tutorial serves to test the *KafkaImportApplication* and the *KafkaProcessingApplication*.  The former imports process data from Kafka to Spark while the later preprocesses these data.

## 1. Requirements

If you have not done this so far, clone the spark-importer repository and import the project into your preferred IDE.

## 2. Import Kafka data

In the next step we can user the *KafkaImporterApplication* to retrieve data out of Kafka and store them locally. Therefore we use the following run configuration.

`Program arguments: -kb "127.0.0.1:19092" -fd "%PATH_TO_ROOT_FOLDER%" -bm "true" -sr "true"`

`VM arguments: -Dspark.master=local[*]`

## 3. Process Kafka data

As a last step the data can be prepocessed using the KafkaProcessingApplication. Therefore we use the following run configuration:

`Program arguments: -fs "%PATH_TO_ROOT_FOLDER%" -fd "%PATH_TO_ROOT_FOLDER%" -d ";"`

`VM arguments: -Dspark.master=local[*]`