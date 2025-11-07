package com.github.gcauchis.hbase;

import java.util.Arrays;
import java.util.List;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RunSparkSimple {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(RunSparkSimple.class);

    public static void main(String[] args) {

        SparkConf conf = new SparkConf().setAppName("TestSparkHbase").setMaster(System.getenv("SPARK_MASTER"));
        LOGGER.info("build context");
        JavaSparkContext sc = new JavaSparkContext(conf);

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5);
        LOGGER.info("parallelize data");
        JavaRDD<Integer> distData = sc.parallelize(data);
        LOGGER.info("run reduce");
        int sum = distData.reduce((a, b) -> a + b);
        LOGGER.info("sum = " + sum);
        LOGGER.info("close context");
        sc.close();
    }

}
