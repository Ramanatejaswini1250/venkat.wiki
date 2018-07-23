package client;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.ConsumerStrategy;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import scala.Tuple2;

import java.util.*;

/**
 * Created by 8903506 on 20/09/17.
 */
public class Test {
    public static void main(String[] args) throws InterruptedException {

        final Map<String, Object> kafkaConsumerParams = new HashMap<>();
        String[] topics = new String[]{"activity-events.ingest.unified"};
        final Collection<String> topicsSet = new HashSet<>(Arrays.asList(topics));
        if (topics.length == 0) {
            throw new IllegalArgumentException("Topics cannot be empty");
        }

        kafkaConsumerParams.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "appduv03eb.machine.test.group:9192");

        kafkaConsumerParams.put("auto.offset.reset", "earliest");


        kafkaConsumerParams.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        kafkaConsumerParams.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        kafkaConsumerParams.put(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString());

        //kafkaConsumerParams.put("auto.offset.reset", "earliest");
        kafkaConsumerParams.put("security.protocol", "SSL");
        kafkaConsumerParams.put("ssl.enabled.protocols", "TLSv1.2,TLSv1.1,TLSv1");
        kafkaConsumerParams.put("ssl.truststore.type", "JKS");
        kafkaConsumerParams.put("ssl.keystore.type", "JKS");
        kafkaConsumerParams.put("ssl.keystore.location", "appduv03eb.machine.test.group-keystore.jks");
        kafkaConsumerParams.put("ssl.keystore.password", "lloydsdev");
        kafkaConsumerParams.put("ssl.truststore.location", "legato-truststore.jks");
        kafkaConsumerParams.put("ssl.truststore.password", "lloydsdev");
        kafkaConsumerParams.put("ssl.key.password", " lloydsdev");

        //this property is required for local run only
        System.setProperty("hadoop.home.dir", "C:\\Users\\8791156\\work\\workspace1807\\datalake1\\shared-files\\hadoop");

        SparkConf sparkConf = new SparkConf().setMaster("local[*]").setAppName("Spark External Cluster Consumer");
        sparkConf.set("spark.streaming.kafka.maxRatePerPartition", Long.toString(50));
        Duration pollingTime = new Duration(5000);

        JavaStreamingContext jssc =
                new JavaStreamingContext(sparkConf,
                        pollingTime);
//        Map<TopicPartition, Long> fromOffsets = new HashMap<>();
//
//        fromOffsets.put(new TopicPartition("activity-events.ingest.unified", 0), 0L);
//        Collection<TopicPartition> coll = fromOffsets.keySet();
        jssc.sparkContext().setLogLevel("ERROR");
//        JavaDStream<Tuple2<String, byte[]>> result = KafkaUtils.createDirectStream(jssc,
//                String.class,
//                byte[].class,
//                StringDecoder.class,
//                DefaultDecoder.class,
//                kafkaConsumerParams, topicsSet).toJavaDStream();


        JavaDStream<Tuple2<String, String>> result = KafkaUtils.createDirectStream(jssc, LocationStrategies.PreferConsistent(),
                ConsumerStrategies.<String, String>Subscribe(topicsSet, kafkaConsumerParams))
                .map(consumerRecord -> new Tuple2<String, String>(consumerRecord.key(), new String(consumerRecord.value())));


        result.count().print();
//        result.foreachRDD(consumerRecordJavaRDD -> consumerRecordJavaRDD.saveAsTextFile("C:\\Work\\Projects\\stream\\" + LocalDateTime.now().getHour() + File.separator + LocalDateTime.now().getSecond() + File.separator));
//        result = result.transform(
//                (rdd, time) -> {
//                    System.out.println("RDD-1stRow-Key: " + rdd.first()._1());//rdd.first()._1
//                    System.out.println("RDD-1stRow-Value: " + new String(rdd.first()._2()));//rdd.first()._2
//                    return rdd;
//                });
        jssc.start();
        jssc.awaitTermination();
    }
}
