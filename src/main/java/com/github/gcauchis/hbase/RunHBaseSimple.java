package com.github.gcauchis.hbase;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;

public class RunHBaseSimple {

    public static void main(String[] args) {
        Configuration config = HBaseConfiguration.create();
        try {
            Connection connection = ConnectionFactory.createConnection(config);
            new TestTable(connection).run();
            System.out.println("done.");
        } catch (IOException e) {
            e.printStackTrace();
        }
        System.exit(0);
    }
}
