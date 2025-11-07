package com.github.gcauchis.hbase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import org.apache.commons.lang3.RandomUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.MasterNotRunningException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.HBaseAdmin;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableInputFormat;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.PairFlatMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import scala.Tuple2;

public class RunSparkHBase {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(RunSparkHBase.class);

    public static void main(String[] args) {
        LOGGER.info("build HBase configuration");
        Configuration configHBase = HBaseConfiguration.create();
        try
        {
            HBaseAdmin.available(configHBase);
            LOGGER.info("HBase is running.");
        }catch (MasterNotRunningException e) {
            LOGGER.error("HBase is not running.", e);
            System.exit(-1);
        }
        catch (Exception e) {
            LOGGER.error("Error while checking HBase.", e);
        }
        
        try {

            LOGGER.info("build HBase connection");
            Connection connection = ConnectionFactory.createConnection(configHBase);
            LOGGER.info("build TestTable");
            TestTable testTable = new TestTable(connection);
            testTable.createTable();

            populateData(testTable);

            LOGGER.info("build SparkConf");
            SparkConf configSpark = new SparkConf().setAppName("TestSparkHbase").setMaster(System.getenv("SPARK_MASTER"));
            LOGGER.info("build JavaSparkContext");
            JavaSparkContext jsc = new JavaSparkContext(configSpark);
            
            configHBase.set(TableInputFormat.INPUT_TABLE, testTable.getTableName());

            doJobCountDigits(configHBase, jsc);
            doJobCountTest(configHBase, jsc);
            doJobMutation(configHBase, jsc, testTable.getTableName());
            doJobCountTest(configHBase, jsc);

            LOGGER.info("close context");
            jsc.close();
            
            testTable.dropTable();
            LOGGER.info("done.");
        } catch (IOException e) {
            LOGGER.error("Error while running", e);
        }
        System.exit(0);
    }

    private static void populateData(TestTable testTable) throws IOException {
        int nbRows = 10000;
        LOGGER.info("Start populate " + nbRows + " data...");
        List<Put> putList = new ArrayList<>();
        for (int i = 0; i < nbRows; i++) {
            putList.add(testTable.buildPut("row" + i, "name" + i, "last" + i,
                    "name" + i + ":" + RandomUtils.secure().randomInt()));
        }
        testTable.getTable().put(putList);
        LOGGER.info("End populate data...");
    }

    private static JavaPairRDD<ImmutableBytesWritable, Result> buildnewAPIHadoopRDD(Configuration configHBase,
            JavaSparkContext jsc) {
        LOGGER.info("build newAPIHadoopRDD");
        JavaPairRDD<ImmutableBytesWritable, Result> hBaseRDD = jsc.newAPIHadoopRDD(configHBase,
                TableInputFormat.class, ImmutableBytesWritable.class, Result.class);
        return hBaseRDD;
    }

    private static void doJobCountDigits(Configuration configHBase, JavaSparkContext jsc) {
        JavaPairRDD<ImmutableBytesWritable, Result> hBaseRDD = buildnewAPIHadoopRDD(configHBase, jsc);

        LOGGER.info("add flatMapToPair to count digits in names");
        JavaPairRDD<Integer, Integer> baseCpt = hBaseRDD.flatMapToPair(new HBaseRowPairFlatMapFunction());

        LOGGER.info("add reduceByKey to sum counts");
        JavaPairRDD<Integer, Integer> reduced = baseCpt.reduceByKey((a, b) -> a + b);
        LOGGER.info("Collect results");
        List<Tuple2<Integer, Integer>> collect = reduced.collect();
        LOGGER.info("Digits counts:");
        collect.forEach(t -> LOGGER.info("Digit '" + t._1 + "' count: " + t._2));
    }

    private static String getName(Tuple2<ImmutableBytesWritable, Result> entry)
    {
        return Bytes.toString(entry._2.getValue(TestTable.COL_1, TestTable.QUALIFIER_NAME));
    }

    private static class HBaseRowPairFlatMapFunction implements PairFlatMapFunction<Tuple2<ImmutableBytesWritable,Result>, Integer, Integer> {

        private static final long serialVersionUID = 7829844985488011487L;

        @Override
        public Iterator<Tuple2<Integer, Integer>> call(Tuple2<ImmutableBytesWritable, Result> entry)
                throws Exception {
            String name = getName(entry);
            List<Tuple2<Integer, Integer>> result = new ArrayList<>();
            for (int i = 0; i <= 9; i++) {
                // initialize counts to zero
                if (name.contains("" + i))
                    result.add(new Tuple2<>(i, 1));
            }
            return result.iterator();
        }
        
    }

    private static void doJobCountTest(Configuration configHBase, JavaSparkContext jsc) {
        JavaPairRDD<ImmutableBytesWritable, Result> hBaseRDD = buildnewAPIHadoopRDD(configHBase, jsc);
        LOGGER.info("filter rows with HBaseRowFilter");
        JavaPairRDD<ImmutableBytesWritable, Result> filtered = hBaseRDD.filter(new HBaseRowFilter());
        LOGGER.info("map to names");
        JavaRDD<String> filteredNames = filtered.map(RunSparkHBase::getName);
        LOGGER.info("Collect filtered names");
        List<String> collect = filteredNames.collect();
        LOGGER.info("display filtered names:");
        collect.forEach(name -> LOGGER.info("Filtered name: " + name));
    }

    private static void doJobMutation(Configuration configHBase, JavaSparkContext jsc, String tableName) {
        JavaPairRDD<ImmutableBytesWritable, Result> hBaseRDD = buildnewAPIHadoopRDD(configHBase, jsc);
        LOGGER.info("filter rows with HBaseRowFilter");
        JavaPairRDD<ImmutableBytesWritable, Result> filtered = hBaseRDD.filter(new HBaseRowFilter());
        filtered.foreachPartition((iterator) -> {
            Configuration lConfigHBase = HBaseConfiguration.create();
            Connection connection = ConnectionFactory.createConnection(lConfigHBase);
            Table table = connection.getTable(TableName.valueOf(tableName));
            LOGGER.info("Processing partition for table: " + tableName);
            while (iterator.hasNext()) {
                Tuple2<ImmutableBytesWritable, Result> entry = iterator.next();
                Result r = entry._2;
                String rowKey = Bytes.toString(r.getRow());
                String name = getName(entry);
                String newName = name + "_mutated";
                Put put = new Put(r.getRow());
                put.addColumn(TestTable.COL_1, TestTable.QUALIFIER_NAME, Bytes.toBytes(newName));
                table.put(put);
                LOGGER.info("Mutated row: " + rowKey + " from name: " + name + " to new name: " + newName);
            }
        });
    }
    
    private static class HBaseRowFilter implements Function<Tuple2<ImmutableBytesWritable,Result>, Boolean> {

        private static final long serialVersionUID = 1L;

        @Override
        public Boolean call(Tuple2<ImmutableBytesWritable, Result> entry) throws Exception {
            String name = getName(entry);
            // Example filter: keep only names containing 'name50'
            return name.contains("123");
        }
    }
    

}
