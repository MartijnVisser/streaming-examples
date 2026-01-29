/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.morling.demos.txbuffering;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;

import dev.morling.demos.txbuffering.ptf.TxAwareJoinAndAggregatePTF;

/**
 * Main job class using Table API with ProcessTableFunction.
 *
 * <p>This job demonstrates transactional CDC processing using Flink's Table API
 * and a single ProcessTableFunction that handles:
 * <ul>
 *   <li>Joining orders with order_lines</li>
 *   <li>Aggregating lines per order</li>
 *   <li>Processing in transaction order using count-based completion detection</li>
 * </ul>
 */
public class TableApiJob {

    public static void main(String[] args) throws Exception {
        run("localhost:9092");
    }

    public static void run(String bootstrapServers) throws Exception {
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();

        TableEnvironment tableEnv = TableEnvironment.create(settings);

        // Register PTF
        tableEnv.createTemporarySystemFunction("TxAwareJoinAndAggregate", TxAwareJoinAndAggregatePTF.class);

        // Create orders source table
        tableEnv.createTemporaryTable(
                "orders_source",
                TableDescriptor.forConnector("kafka")
                        .schema(
                                Schema.newBuilder()
                                        .column("before", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("order_date", DataTypes.INT()),
                                                DataTypes.FIELD("purchaser", DataTypes.INT()),
                                                DataTypes.FIELD("shipping_address", DataTypes.STRING())
                                        ))
                                        .column("after", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("order_date", DataTypes.INT()),
                                                DataTypes.FIELD("purchaser", DataTypes.INT()),
                                                DataTypes.FIELD("shipping_address", DataTypes.STRING())
                                        ))
                                        .column("op", DataTypes.STRING())
                                        .column("transaction", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.STRING())
                                        ))
                                        .build())
                        .option("topic", "dbserver1.inventory.orders")
                        .option("properties.bootstrap.servers", bootstrapServers)
                        .option("properties.group.id", "ptf-processor-" + System.currentTimeMillis())
                        .option("scan.startup.mode", "earliest-offset")
                        .option("format", "json")
                        .option("json.ignore-parse-errors", "true")
                        .build());

        // Create order_lines source table
        tableEnv.createTemporaryTable(
                "order_lines_source",
                TableDescriptor.forConnector("kafka")
                        .schema(
                                Schema.newBuilder()
                                        .column("before", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("order_id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("product_id", DataTypes.INT()),
                                                DataTypes.FIELD("quantity", DataTypes.INT()),
                                                DataTypes.FIELD("price", DataTypes.STRING())
                                        ))
                                        .column("after", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("order_id", DataTypes.BIGINT()),
                                                DataTypes.FIELD("product_id", DataTypes.INT()),
                                                DataTypes.FIELD("quantity", DataTypes.INT()),
                                                DataTypes.FIELD("price", DataTypes.STRING())
                                        ))
                                        .column("op", DataTypes.STRING())
                                        .column("transaction", DataTypes.ROW(
                                                DataTypes.FIELD("id", DataTypes.STRING())
                                        ))
                                        .build())
                        .option("topic", "dbserver1.inventory.order_lines")
                        .option("properties.bootstrap.servers", bootstrapServers)
                        .option("properties.group.id", "ptf-processor-" + System.currentTimeMillis())
                        .option("scan.startup.mode", "earliest-offset")
                        .option("format", "json")
                        .option("json.ignore-parse-errors", "true")
                        .build());

        // Create transactions source table (Debezium transaction metadata)
        tableEnv.createTemporaryTable(
                "transactions_source",
                TableDescriptor.forConnector("kafka")
                        .schema(
                                Schema.newBuilder()
                                        .column("status", DataTypes.STRING())
                                        .column("id", DataTypes.STRING())
                                        .column("event_count", DataTypes.INT())
                                        .column("data_collections", DataTypes.ARRAY(
                                                DataTypes.ROW(
                                                        DataTypes.FIELD("data_collection", DataTypes.STRING()),
                                                        DataTypes.FIELD("event_count", DataTypes.INT())
                                                )
                                        ))
                                        .build())
                        .option("topic", "dbserver1.transaction")
                        .option("properties.bootstrap.servers", bootstrapServers)
                        .option("properties.group.id", "ptf-processor-" + System.currentTimeMillis())
                        .option("scan.startup.mode", "earliest-offset")
                        .option("format", "json")
                        .option("json.ignore-parse-errors", "true")
                        .build());

        // Create sink table (upsert-kafka supports primary key for upsert/delete semantics)
        tableEnv.createTemporaryTable(
                "orders_with_lines",
                TableDescriptor.forConnector("upsert-kafka")
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.BIGINT().notNull())
                                        .column("purchaser", DataTypes.INT())
                                        .column("shippingAddress", DataTypes.STRING())
                                        .column("lines", DataTypes.ARRAY(
                                                DataTypes.ROW(
                                                        DataTypes.FIELD("productId", DataTypes.INT()),
                                                        DataTypes.FIELD("quantity", DataTypes.INT()),
                                                        DataTypes.FIELD("price", DataTypes.STRING())
                                                )
                                        ))
                                        .primaryKey("id")
                                        .build())
                        .option("topic", "orders_with_lines")
                        .option("properties.bootstrap.servers", bootstrapServers)
                        .option("key.format", "json")
                        .option("value.format", "json")
                        .build());

        // Get source tables
        Table orders = tableEnv.from("orders_source");
        Table orderLines = tableEnv.from("order_lines_source");
        Table transactions = tableEnv.from("transactions_source");

        // Invoke PTF using SQL
        // Note: Table API with PTF using asArgument() is not yet available in Flink 2.0
        // We use SQL syntax instead
        String sql = """
                SELECT *
                FROM TABLE(TxAwareJoinAndAggregate(
                    TABLE orders_source,
                    TABLE order_lines_source,
                    TABLE transactions_source
                ))
                """;

        Table result = tableEnv.sqlQuery(sql);

        // Insert into sink
        result.insertInto("orders_with_lines").execute();
    }
}
