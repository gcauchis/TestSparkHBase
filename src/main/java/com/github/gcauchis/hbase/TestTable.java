package com.github.gcauchis.hbase;

import java.io.IOException;
import java.util.Arrays;

import org.apache.commons.lang3.RandomUtils;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestTable {

    private static final Logger LOGGER = LoggerFactory.getLogger(TestTable.class);


    public static final byte[] QUALIFIER_LAST = "last".getBytes();
    public static final byte[] QUALIFIER_NAME = "name".getBytes();
    public static final byte[] COL_1 = "tt1".getBytes();
    public static final byte[] COL_2 = "tt2".getBytes();
    private final Connection connection;

    private TableName testHbaseTableName;
    private Table table;

    public TestTable(Connection connection) {
        super();
        this.connection = connection;
    }

    public void run() throws IOException {
        try {
            createTable();
            actionOnTable();
        } finally {
            dropTable();
        }
    }

    public void createTable() throws IOException {
        if (table == null) {
            Admin admin = connection.getAdmin();

            testHbaseTableName = TableName.valueOf("TestHbase" + RandomUtils.secure().randomInt());
            TableDescriptorBuilder tableDescriptorBuilder = TableDescriptorBuilder.newBuilder(testHbaseTableName);
            tableDescriptorBuilder.setColumnFamilies(
                    Arrays.asList(ColumnFamilyDescriptorBuilder.of(COL_1), ColumnFamilyDescriptorBuilder.of(COL_2)));
            LOGGER.info("create table: " + testHbaseTableName.getNameAsString());
            admin.createTable(tableDescriptorBuilder.build());

            table = connection.getTable(testHbaseTableName);
        }
    }

    public void actionOnTable() throws IOException {
        putData();
        actionGet();
        actionScan();
    }

    public void actionScan() throws IOException {
        Scan s = new Scan();
        s.addColumn(COL_1, QUALIFIER_NAME);
        ResultScanner scanner = table.getScanner(s);
        try {

            for (Result rr : scanner) {
                LOGGER.info("Found row: " + rr + ": " + Bytes.toString(rr.getValue(COL_1, QUALIFIER_NAME)));
            }
        } finally {
            scanner.close();
        }
    }

    public void actionGet() throws IOException {
        Get get = new Get("row1".getBytes());
        Result result = table.get(get);
        LOGGER.info("GET: " + result);

        byte[] value = result.getValue(COL_1, QUALIFIER_NAME);

        LOGGER.info("GET value: " + Bytes.toString(value));
    }

    public void putData() throws IOException {
        put("row1", "name1", "last1", "name1");
        put("row2", "name1", "last2", "name2");
        put("row3", "name3", "last3", "name3");
    }

    public void put(String row, String col1Name, String col1Last, String col2Name) throws IOException {
        Put put = buildPut(row, col1Name, col1Last, col2Name);
        LOGGER.info("PUT: " + put);
        table.put(put);
    }
    
    public Table getTable() {
        return table;
    }
    
    public String getTableName() {
        return testHbaseTableName.getNameAsString();
    }

    public Put buildPut(String row, String col1Name, String col1Last, String col2Name) {
        Put put = new Put(row.getBytes());
        // family, qualifier, value
        put.addColumn(COL_1, QUALIFIER_NAME, col1Name.getBytes());
        put.addColumn(COL_1, QUALIFIER_LAST, col1Last.getBytes());
        put.addColumn(COL_2, QUALIFIER_NAME, col2Name.getBytes());
        return put;
    }

    public void dropTable() throws IOException {
        if (table != null) {
            table.close();

            Admin admin = connection.getAdmin();
            LOGGER.info("disable table: " + testHbaseTableName.getNameAsString());
            admin.disableTable(testHbaseTableName);
            LOGGER.info("drop table: " + testHbaseTableName.getNameAsString());
            admin.deleteTable(testHbaseTableName);
        }
    }
}
