/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.morling.demos.txbuffering.ptf;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.dataview.ListView;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.functions.ChangelogFunction;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dev.morling.demos.txbuffering.model.OrderLine;
import dev.morling.demos.txbuffering.model.OrderWithLines;

import static org.apache.flink.table.annotation.ArgumentTrait.OPTIONAL_PARTITION_BY;
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;

/**
 * A ProcessTableFunction that implements transactionally-aware join and aggregation
 * for CDC events from orders and order_lines tables.
 *
 * <p>This PTF receives events from three inputs:
 * <ul>
 *   <li>orders - CDC events from the orders table</li>
 *   <li>orderLines - CDC events from the order_lines table</li>
 *   <li>transactions - Transaction metadata events from Debezium</li>
 * </ul>
 *
 * <p>The PTF uses count-based transaction completion detection:
 * when the actual count of received events matches the expected count
 * from transaction metadata, the transaction is complete and can be emitted.
 */
@FunctionHint(
        output = @DataTypeHint("ROW<id BIGINT, purchaser INT, shippingAddress STRING, lines ARRAY<ROW<productId INT, quantity INT, price STRING>>>")
)
public class TxAwareJoinAndAggregatePTF extends ProcessTableFunction<Row> implements ChangelogFunction {

    private static final Logger LOG = LoggerFactory.getLogger(TxAwareJoinAndAggregatePTF.class);

    @Override
    public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
        return ChangelogMode.all();
    }

    /**
     * Buffered order CDC event.
     */
    public static class BufferedOrderEvent {

        public String op;
        public Long id;
        public Integer orderDate;
        public Integer purchaser;
        public String shippingAddress;

        public BufferedOrderEvent() {
        }

        public BufferedOrderEvent(String op, Long id, Integer orderDate, Integer purchaser, String shippingAddress) {
            this.op = op;
            this.id = id;
            this.orderDate = orderDate;
            this.purchaser = purchaser;
            this.shippingAddress = shippingAddress;
        }
    }

    /**
     * Buffered order line CDC event.
     */
    public static class BufferedOrderLineEvent {

        public String op;
        public Integer id;
        public Long orderId;
        public Integer productId;
        public Integer quantity;
        public String price;

        public BufferedOrderLineEvent() {
        }

        public BufferedOrderLineEvent(String op, Integer id, Long orderId, Integer productId, Integer quantity, String price) {
            this.op = op;
            this.id = id;
            this.orderId = orderId;
            this.productId = productId;
            this.quantity = quantity;
            this.price = price;
        }
    }

    /**
     * Tracks a pending transaction's state including expected/actual counts and buffered events.
     */
    public static class TransactionInfo {

        public long commitLsn;
        public int expectedOrders;
        public int expectedLines;
        public int actualOrders;
        public int actualLines;
        public List<BufferedOrderEvent> orderEvents;
        public List<BufferedOrderLineEvent> lineEvents;

        public TransactionInfo() {
            this.orderEvents = new ArrayList<>();
            this.lineEvents = new ArrayList<>();
        }

        public TransactionInfo(long commitLsn) {
            this.commitLsn = commitLsn;
            this.orderEvents = new ArrayList<>();
            this.lineEvents = new ArrayList<>();
        }

        public boolean isComplete() {
            return expectedOrders == actualOrders && expectedLines == actualLines
                    && (expectedOrders > 0 || expectedLines > 0);
        }
    }

    /**
     * Main evaluation method that processes incoming events.
     * State is managed via three MapView/ListView parameters.
     */
    public void eval(
            Context ctx,
            @StateHint MapView<String, TransactionInfo> pendingTransactions,
            @StateHint MapView<Long, OrderWithLines> orderState,
            @StateHint ListView<String> pendingTxIds,
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "orders") Row order,
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "orderLines") Row orderLine,
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "transactions") Row transaction) throws Exception {

        if (transaction != null) {
            processTransaction(pendingTransactions, pendingTxIds, transaction);
        }
        else if (order != null) {
            processOrder(pendingTransactions, pendingTxIds, order);
        }
        else if (orderLine != null) {
            processOrderLine(pendingTransactions, pendingTxIds, orderLine);
        }

        tryEmit(pendingTransactions, orderState, pendingTxIds);
    }

    private void processTransaction(
            MapView<String, TransactionInfo> pendingTransactions,
            ListView<String> pendingTxIds,
            Row transaction) throws Exception {
        String status = transaction.getFieldAs("status");
        if (!"END".equals(status)) {
            return;
        }

        String fullId = transaction.getFieldAs("id");
        String txId = extractTxId(fullId);
        long commitLsn = extractCommitLsn(fullId);

        LOG.debug("Processing transaction END: txId={}, commitLsn={}", txId, commitLsn);

        TransactionInfo txInfo = pendingTransactions.get(txId);
        if (txInfo == null) {
            txInfo = new TransactionInfo(commitLsn);
        }
        else {
            txInfo.commitLsn = commitLsn;
        }

        Row[] dataCollections = transaction.getFieldAs("data_collections");
        if (dataCollections != null) {
            for (Row dc : dataCollections) {
                String collection = dc.getFieldAs("data_collection");
                Integer count = dc.getFieldAs("event_count");
                if (count == null) {
                    count = 0;
                }
                if ("inventory.orders".equals(collection)) {
                    txInfo.expectedOrders = count;
                }
                else if ("inventory.order_lines".equals(collection)) {
                    txInfo.expectedLines = count;
                }
            }
        }

        pendingTransactions.put(txId, txInfo);
        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void processOrder(
            MapView<String, TransactionInfo> pendingTransactions,
            ListView<String> pendingTxIds,
            Row order) throws Exception {
        Row txRow = order.getFieldAs("transaction");
        if (txRow == null) {
            LOG.warn("Order event without transaction info: {}", order);
            return;
        }

        String fullId = txRow.getFieldAs("id");
        String txId = extractTxId(fullId);

        LOG.debug("Processing order event: txId={}", txId);

        TransactionInfo txInfo = pendingTransactions.get(txId);
        if (txInfo == null) {
            txInfo = new TransactionInfo();
        }

        BufferedOrderEvent event = extractOrderEvent(order);
        txInfo.orderEvents.add(event);
        txInfo.actualOrders++;

        pendingTransactions.put(txId, txInfo);
        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void processOrderLine(
            MapView<String, TransactionInfo> pendingTransactions,
            ListView<String> pendingTxIds,
            Row orderLine) throws Exception {
        Row txRow = orderLine.getFieldAs("transaction");
        if (txRow == null) {
            LOG.warn("OrderLine event without transaction info: {}", orderLine);
            return;
        }

        String fullId = txRow.getFieldAs("id");
        String txId = extractTxId(fullId);

        LOG.debug("Processing order_line event: txId={}", txId);

        TransactionInfo txInfo = pendingTransactions.get(txId);
        if (txInfo == null) {
            txInfo = new TransactionInfo();
        }

        BufferedOrderLineEvent event = extractOrderLineEvent(orderLine);
        txInfo.lineEvents.add(event);
        txInfo.actualLines++;

        pendingTransactions.put(txId, txInfo);
        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void tryEmit(
            MapView<String, TransactionInfo> pendingTransactions,
            MapView<Long, OrderWithLines> orderState,
            ListView<String> pendingTxIds) throws Exception {
        List<TxWithLsn> pendingWithLsn = new ArrayList<>();
        for (String txId : pendingTxIds.get()) {
            TransactionInfo txInfo = pendingTransactions.get(txId);
            if (txInfo != null && txInfo.commitLsn > 0) {
                pendingWithLsn.add(new TxWithLsn(txId, txInfo.commitLsn));
            }
        }
        pendingWithLsn.sort(Comparator.comparingLong(TxWithLsn::commitLsn));

        for (TxWithLsn tx : pendingWithLsn) {
            String txId = tx.txId();
            TransactionInfo txInfo = pendingTransactions.get(txId);

            if (txInfo != null && txInfo.isComplete()) {
                long commitLsn = txInfo.commitLsn;
                LOG.debug("Transaction complete: txId={}, commitLsn={}", txId, commitLsn);

                processCompletedTransaction(orderState, txInfo, commitLsn);

                pendingTransactions.remove(txId);
                removePending(pendingTxIds, txId);
            }
            else {
                break;
            }
        }
    }

    private void processCompletedTransaction(
            MapView<Long, OrderWithLines> orderState,
            TransactionInfo txInfo,
            long commitLsn) throws Exception {

        LOG.debug("Processing transaction with {} orders and {} lines",
                txInfo.orderEvents.size(), txInfo.lineEvents.size());

        Map<Long, OrderWithLines> modifiedOrders = new HashMap<>();

        for (BufferedOrderEvent event : txInfo.orderEvents) {
            long orderId = event.id;

            OrderWithLines existing = orderState.get(orderId);
            if (existing == null) {
                existing = modifiedOrders.get(orderId);
            }

            if ("c".equals(event.op) || "r".equals(event.op)) {
                OrderWithLines newOrder = OrderWithLines.create(
                        orderId,
                        LocalDate.ofEpochDay(event.orderDate),
                        event.purchaser,
                        event.shippingAddress,
                        commitLsn);
                modifiedOrders.put(orderId, newOrder);
            }
            else if ("u".equals(event.op)) {
                if (existing != null) {
                    OrderWithLines updated = existing.withUpdatedOrder(
                            LocalDate.ofEpochDay(event.orderDate),
                            event.purchaser,
                            event.shippingAddress,
                            commitLsn);
                    modifiedOrders.put(orderId, updated);
                }
                else {
                    OrderWithLines newOrder = OrderWithLines.create(
                            orderId,
                            LocalDate.ofEpochDay(event.orderDate),
                            event.purchaser,
                            event.shippingAddress,
                            commitLsn);
                    modifiedOrders.put(orderId, newOrder);
                }
            }
            else if ("d".equals(event.op)) {
                if (existing != null) {
                    OrderWithLines deleted = existing.markDeleted(commitLsn);
                    modifiedOrders.put(orderId, deleted);
                }
            }
        }

        for (BufferedOrderLineEvent event : txInfo.lineEvents) {
            long orderId = event.orderId;
            int lineId = event.id;

            OrderWithLines order = modifiedOrders.get(orderId);
            if (order == null) {
                order = orderState.get(orderId);
            }

            if (order == null) {
                LOG.warn("Order line event for non-existent order: orderId={}", orderId);
                continue;
            }

            if ("c".equals(event.op) || "r".equals(event.op) || "u".equals(event.op)) {
                OrderLine line = new OrderLine(
                        lineId,
                        (int) orderId,
                        event.productId,
                        event.quantity,
                        new BigDecimal(event.price));
                order = order.withLine(line, commitLsn);
            }
            else if ("d".equals(event.op)) {
                order = order.withoutLine(lineId, commitLsn);
            }

            modifiedOrders.put(orderId, order);
        }

        for (Map.Entry<Long, OrderWithLines> entry : modifiedOrders.entrySet()) {
            Long orderId = entry.getKey();
            OrderWithLines order = entry.getValue();

            if (order.deleted()) {
                collect(Row.ofKind(RowKind.DELETE, orderId, null, null, null));
                orderState.remove(orderId);
            }
            else {
                Object[] lineRows = order.linesList().stream()
                        .map(line -> Row.of(line.productId(), line.quantity(), line.price().toString()))
                        .toArray();

                collect(Row.of(orderId, order.purchaser(), order.shippingAddress(), lineRows));
                orderState.put(orderId, order);
            }
        }
    }

    private void addToPendingIfNotPresent(ListView<String> pendingTxIds, String txId) throws Exception {
        for (String existing : pendingTxIds.get()) {
            if (existing.equals(txId)) {
                return;
            }
        }
        pendingTxIds.add(txId);
    }

    private void removePending(ListView<String> pendingTxIds, String txId) throws Exception {
        List<String> toKeep = new ArrayList<>();
        for (String existing : pendingTxIds.get()) {
            if (!existing.equals(txId)) {
                toKeep.add(existing);
            }
        }
        pendingTxIds.clear();
        for (String id : toKeep) {
            pendingTxIds.add(id);
        }
    }

    private String extractTxId(String fullId) {
        return fullId.split(":")[0];
    }

    private long extractCommitLsn(String fullId) {
        return Long.parseLong(fullId.split(":")[1]);
    }

    private BufferedOrderEvent extractOrderEvent(Row order) {
        String op = order.getFieldAs("op");
        Row data = "d".equals(op) ? order.getFieldAs("before") : order.getFieldAs("after");

        return new BufferedOrderEvent(
                op,
                data.getFieldAs("id"),
                data.getFieldAs("order_date"),
                data.getFieldAs("purchaser"),
                data.getFieldAs("shipping_address"));
    }

    private BufferedOrderLineEvent extractOrderLineEvent(Row orderLine) {
        String op = orderLine.getFieldAs("op");
        Row data = "d".equals(op) ? orderLine.getFieldAs("before") : orderLine.getFieldAs("after");

        return new BufferedOrderLineEvent(
                op,
                ((Number) data.getFieldAs("id")).intValue(),
                data.getFieldAs("order_id"),
                data.getFieldAs("product_id"),
                data.getFieldAs("quantity"),
                data.getFieldAs("price"));
    }

    private record TxWithLsn(String txId, long commitLsn) {}
}
