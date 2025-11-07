## Launch HBase

```$HBASE_HOME/bin/start-hbase.sh```

## Run HBaseSimple

```mvn exec:java -Dexec.mainClass="com.github.gcauchis.hbase.RunHBaseSimple"```

## Stop HBase

```$HBASE_HOME/bin/stop-hbase.sh```

## Launch Spark

On lance le master puis le worker
```$SPARK_HOME/sbin/start-master.sh```
```$SPARK_HOME/sbin/start-worker.sh $SPARK_MASTER -m 10G -c 4```

## Run SparkSimple

```mvn package && spark-submit --class com.github.gcauchis.hbase.RunSparkSimple --master $SPARK_MASTER --deploy-mode client --driver-memory 4g --executor-memory 4g ./target/TestHBase-0.0.1-SNAPSHOT-uber.jar```


## Run RunSparkHBase

```mvn package && spark-submit --class com.github.gcauchis.hbase.RunSparkHBase --master $SPARK_MASTER --deploy-mode client --driver-memory 4g --executor-memory 4g ./target/TestHBase-0.0.1-SNAPSHOT-uber.jar```

## Stop Spark

```$SPARK_HOME/sbin/stop-worker.sh```
```$SPARK_HOME/sbin/stop-master.sh```
