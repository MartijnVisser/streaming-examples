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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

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

    @Override
    public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
        // Indicates that this PTF can emit INSERT and DELETE rows
        return ChangelogMode.all();
    }

    private static final Logger LOG = LoggerFactory.getLogger(TxAwareJoinAndAggregatePTF.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

    /**
     * Main evaluation method that processes incoming events.
     * Each data view is declared as a separate @StateHint parameter.
     */
    public void eval(
            Context ctx,
            // State entries - each MapView/ListView must be a separate parameter
            @StateHint MapView<String, String> expectedCounts,
            @StateHint MapView<String, String> actualCounts,
            @StateHint MapView<String, String> bufferedOrders,
            @StateHint MapView<String, String> bufferedLines,
            @StateHint MapView<Long, String> orderState,
            @StateHint ListView<String> pendingTxIds,
            @StateHint MapView<String, Long> txIdToCommitLsn,
            // Table arguments
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "orders") Row order,
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "orderLines") Row orderLine,
            @ArgumentHint(value = {SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}, name = "transactions") Row transaction) throws Exception {

        if (transaction != null) {
            processTransaction(expectedCounts, actualCounts, pendingTxIds, txIdToCommitLsn, transaction);
        }
        else if (order != null) {
            processOrder(actualCounts, bufferedOrders, pendingTxIds, order);
        }
        else if (orderLine != null) {
            processOrderLine(actualCounts, bufferedLines, pendingTxIds, orderLine);
        }

        tryEmit(expectedCounts, actualCounts, bufferedOrders, bufferedLines, orderState, pendingTxIds, txIdToCommitLsn);
    }

    private void processTransaction(
            MapView<String, String> expectedCounts,
            MapView<String, String> actualCounts,
            ListView<String> pendingTxIds,
            MapView<String, Long> txIdToCommitLsn,
            Row transaction) throws Exception {
        String status = transaction.getFieldAs("status");
        if (!"END".equals(status)) {
            return; // Only process END events which have the complete transaction info
        }

        String fullId = transaction.getFieldAs("id");
        String txId = extractTxId(fullId);
        long commitLsn = extractCommitLsn(fullId);

        LOG.debug("Processing transaction END: txId={}, commitLsn={}", txId, commitLsn);

        // Store the commitLsn for this txId
        txIdToCommitLsn.put(txId, commitLsn);

        // Parse data_collections to get expected counts
        int expectedOrdersCount = 0;
        int expectedLinesCount = 0;

        @SuppressWarnings("unchecked")
        Row[] dataCollections = transaction.getFieldAs("data_collections");
        if (dataCollections != null) {
            for (Row dc : dataCollections) {
                String collection = dc.getFieldAs("data_collection");
                Integer count = dc.getFieldAs("event_count");
                if (count == null) {
                    count = 0;
                }
                if ("inventory.orders".equals(collection)) {
                    expectedOrdersCount = count;
                }
                else if ("inventory.order_lines".equals(collection)) {
                    expectedLinesCount = count;
                }
            }
        }

        expectedCounts.put(txId, expectedOrdersCount + ":" + expectedLinesCount);

        // Initialize actual counts if not present
        if (actualCounts.get(txId) == null) {
            actualCounts.put(txId, "0:0");
        }

        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void processOrder(
            MapView<String, String> actualCounts,
            MapView<String, String> bufferedOrders,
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

        // Buffer the order event
        String buffered = bufferedOrders.get(txId);
        List<String> events = buffered != null ? parseJsonList(buffered) : new ArrayList<>();
        events.add(serializeOrderEvent(order));
        bufferedOrders.put(txId, OBJECT_MAPPER.writeValueAsString(events));

        // Increment actual count
        incrementActualCount(actualCounts, txId, true);

        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void processOrderLine(
            MapView<String, String> actualCounts,
            MapView<String, String> bufferedLines,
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

        // Buffer the order line event
        String buffered = bufferedLines.get(txId);
        List<String> events = buffered != null ? parseJsonList(buffered) : new ArrayList<>();
        events.add(serializeOrderLineEvent(orderLine));
        bufferedLines.put(txId, OBJECT_MAPPER.writeValueAsString(events));

        // Increment actual count
        incrementActualCount(actualCounts, txId, false);

        addToPendingIfNotPresent(pendingTxIds, txId);
    }

    private void tryEmit(
            MapView<String, String> expectedCounts,
            MapView<String, String> actualCounts,
            MapView<String, String> bufferedOrders,
            MapView<String, String> bufferedLines,
            MapView<Long, String> orderState,
            ListView<String> pendingTxIds,
            MapView<String, Long> txIdToCommitLsn) throws Exception {
        // Get pending txIds sorted by commitLsn
        List<TxInfo> pendingWithLsn = new ArrayList<>();
        for (String txId : pendingTxIds.get()) {
            Long commitLsn = txIdToCommitLsn.get(txId);
            if (commitLsn != null) {
                pendingWithLsn.add(new TxInfo(txId, commitLsn));
            }
        }
        pendingWithLsn.sort(Comparator.comparingLong(TxInfo::commitLsn));

        for (TxInfo txInfo : pendingWithLsn) {
            String txId = txInfo.txId();
            if (isComplete(expectedCounts, actualCounts, txId)) {
                long commitLsn = txInfo.commitLsn();
                LOG.debug("Transaction complete: txId={}, commitLsn={}", txId, commitLsn);

                // Process this transaction
                processCompletedTransaction(bufferedOrders, bufferedLines, orderState, txId, commitLsn);

                // Cleanup this transaction
                cleanup(expectedCounts, actualCounts, bufferedOrders, bufferedLines, pendingTxIds, txIdToCommitLsn, txId);
            }
            else {
                // Earlier transaction not complete - stop processing
                break;
            }
        }
    }

    private void processCompletedTransaction(
            MapView<String, String> bufferedOrders,
            MapView<String, String> bufferedLines,
            MapView<Long, String> orderState,
            String txId, long commitLsn) throws Exception {
        // Get buffered events
        String ordersJson = bufferedOrders.get(txId);
        String linesJson = bufferedLines.get(txId);

        List<String> orderEvents = ordersJson != null ? parseJsonList(ordersJson) : new ArrayList<>();
        List<String> lineEvents = linesJson != null ? parseJsonList(linesJson) : new ArrayList<>();

        LOG.debug("Processing transaction {} with {} orders and {} lines", txId, orderEvents.size(), lineEvents.size());

        // Track which orders were modified in this transaction
        Map<Long, OrderWithLines> modifiedOrders = new HashMap<>();

        // Process order events first
        for (String orderJson : orderEvents) {
            Map<String, Object> event = parseEvent(orderJson);
            String op = (String) event.get("op");
            long orderId = getOrderId(event);

            // Get current state
            String existingJson = orderState.get(orderId);
            OrderWithLines existing = existingJson != null ? OBJECT_MAPPER.readValue(existingJson, OrderWithLines.class) : null;

            if ("c".equals(op) || "r".equals(op)) {
                // Create new order
                OrderWithLines newOrder = createOrderFromEvent(event, commitLsn);
                modifiedOrders.put(orderId, newOrder);
            }
            else if ("u".equals(op)) {
                // Update existing order
                if (existing != null) {
                    OrderWithLines updated = updateOrderFromEvent(existing, event, commitLsn);
                    modifiedOrders.put(orderId, updated);
                }
                else {
                    // Order doesn't exist yet, create it
                    OrderWithLines newOrder = createOrderFromEvent(event, commitLsn);
                    modifiedOrders.put(orderId, newOrder);
                }
            }
            else if ("d".equals(op)) {
                // Delete order
                if (existing != null) {
                    OrderWithLines deleted = existing.markDeleted(commitLsn);
                    modifiedOrders.put(orderId, deleted);
                }
            }
        }

        // Process order line events
        for (String lineJson : lineEvents) {
            Map<String, Object> event = parseEvent(lineJson);
            String op = (String) event.get("op");
            long orderId = getOrderIdFromLine(event);
            int lineId = getLineId(event);

            // Get current order (from modified or from state)
            OrderWithLines order = modifiedOrders.get(orderId);
            if (order == null) {
                String existingJson = orderState.get(orderId);
                if (existingJson != null) {
                    order = OBJECT_MAPPER.readValue(existingJson, OrderWithLines.class);
                }
            }

            if (order == null) {
                LOG.warn("Order line event for non-existent order: orderId={}", orderId);
                continue;
            }

            if ("c".equals(op) || "r".equals(op) || "u".equals(op)) {
                OrderLine line = createOrderLineFromEvent(event);
                order = order.withLine(line, commitLsn);
            }
            else if ("d".equals(op)) {
                order = order.withoutLine(lineId, commitLsn);
            }

            modifiedOrders.put(orderId, order);
        }

        // Emit results and update state
        for (Map.Entry<Long, OrderWithLines> entry : modifiedOrders.entrySet()) {
            Long orderId = entry.getKey();
            OrderWithLines order = entry.getValue();

            if (order.deleted()) {
                // Emit tombstone (null value for deletion)
                collect(Row.ofKind(RowKind.DELETE, orderId, null, null, null));
                orderState.remove(orderId);
            }
            else {
                // Emit the order with lines
                Object[] lineRows = order.linesList().stream()
                        .map(line -> Row.of(line.productId(), line.quantity(), line.price().toString()))
                        .toArray();

                collect(Row.of(orderId, order.purchaser(), order.shippingAddress(), lineRows));

                // Update state
                orderState.put(orderId, OBJECT_MAPPER.writeValueAsString(order));
            }
        }
    }

    private boolean isComplete(
            MapView<String, String> expectedCounts,
            MapView<String, String> actualCounts,
            String txId) throws Exception {
        String expected = expectedCounts.get(txId);
        String actual = actualCounts.get(txId);

        if (expected == null || actual == null) {
            return false;
        }

        String[] expectedParts = expected.split(":");
        String[] actualParts = actual.split(":");

        int expectedOrders = Integer.parseInt(expectedParts[0]);
        int expectedLines = Integer.parseInt(expectedParts[1]);
        int actualOrders = Integer.parseInt(actualParts[0]);
        int actualLines = Integer.parseInt(actualParts[1]);

        return expectedOrders == actualOrders && expectedLines == actualLines;
    }

    private void cleanup(
            MapView<String, String> expectedCounts,
            MapView<String, String> actualCounts,
            MapView<String, String> bufferedOrders,
            MapView<String, String> bufferedLines,
            ListView<String> pendingTxIds,
            MapView<String, Long> txIdToCommitLsn,
            String txId) throws Exception {
        expectedCounts.remove(txId);
        actualCounts.remove(txId);
        bufferedOrders.remove(txId);
        bufferedLines.remove(txId);
        txIdToCommitLsn.remove(txId);
        removePending(pendingTxIds, txId);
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

    private void incrementActualCount(MapView<String, String> actualCounts, String txId, boolean isOrder) throws Exception {
        String current = actualCounts.get(txId);
        int orders = 0;
        int lines = 0;

        if (current != null) {
            String[] parts = current.split(":");
            orders = Integer.parseInt(parts[0]);
            lines = Integer.parseInt(parts[1]);
        }

        if (isOrder) {
            orders++;
        }
        else {
            lines++;
        }

        actualCounts.put(txId, orders + ":" + lines);
    }

    private String extractTxId(String fullId) {
        return fullId.split(":")[0];
    }

    private long extractCommitLsn(String fullId) {
        return Long.parseLong(fullId.split(":")[1]);
    }

    @SuppressWarnings("unchecked")
    private List<String> parseJsonList(String json) throws JsonProcessingException {
        return OBJECT_MAPPER.readValue(json, List.class);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parseEvent(String json) throws JsonProcessingException {
        return OBJECT_MAPPER.readValue(json, Map.class);
    }

    private String serializeOrderEvent(Row order) throws JsonProcessingException {
        Map<String, Object> event = new HashMap<>();
        event.put("op", order.getFieldAs("op"));

        Row before = order.getFieldAs("before");
        Row after = order.getFieldAs("after");

        if (before != null) {
            event.put("before", rowToMap(before, "order"));
        }
        if (after != null) {
            event.put("after", rowToMap(after, "order"));
        }

        return OBJECT_MAPPER.writeValueAsString(event);
    }

    private String serializeOrderLineEvent(Row orderLine) throws JsonProcessingException {
        Map<String, Object> event = new HashMap<>();
        event.put("op", orderLine.getFieldAs("op"));

        Row before = orderLine.getFieldAs("before");
        Row after = orderLine.getFieldAs("after");

        if (before != null) {
            event.put("before", rowToMap(before, "orderLine"));
        }
        if (after != null) {
            event.put("after", rowToMap(after, "orderLine"));
        }

        return OBJECT_MAPPER.writeValueAsString(event);
    }

    private Map<String, Object> rowToMap(Row row, String type) {
        Map<String, Object> map = new HashMap<>();
        if ("order".equals(type)) {
            map.put("id", row.getFieldAs("id"));
            map.put("order_date", row.getFieldAs("order_date"));
            map.put("purchaser", row.getFieldAs("purchaser"));
            map.put("shipping_address", row.getFieldAs("shipping_address"));
        }
        else if ("orderLine".equals(type)) {
            map.put("id", row.getFieldAs("id"));
            map.put("order_id", row.getFieldAs("order_id"));
            map.put("product_id", row.getFieldAs("product_id"));
            map.put("quantity", row.getFieldAs("quantity"));
            map.put("price", row.getFieldAs("price"));
        }
        return map;
    }

    @SuppressWarnings("unchecked")
    private long getOrderId(Map<String, Object> event) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        if (data == null) {
            data = (Map<String, Object>) event.get("before");
        }
        return ((Number) data.get("id")).longValue();
    }

    @SuppressWarnings("unchecked")
    private long getOrderIdFromLine(Map<String, Object> event) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        if (data == null) {
            data = (Map<String, Object>) event.get("before");
        }
        return ((Number) data.get("order_id")).longValue();
    }

    @SuppressWarnings("unchecked")
    private int getLineId(Map<String, Object> event) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        if (data == null) {
            data = (Map<String, Object>) event.get("before");
        }
        return ((Number) data.get("id")).intValue();
    }

    @SuppressWarnings("unchecked")
    private OrderWithLines createOrderFromEvent(Map<String, Object> event, long commitLsn) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        long id = ((Number) data.get("id")).longValue();
        int orderDate = ((Number) data.get("order_date")).intValue();
        int purchaser = ((Number) data.get("purchaser")).intValue();
        String shippingAddress = (String) data.get("shipping_address");

        return OrderWithLines.create(id, LocalDate.ofEpochDay(orderDate), purchaser, shippingAddress, commitLsn);
    }

    @SuppressWarnings("unchecked")
    private OrderWithLines updateOrderFromEvent(OrderWithLines existing, Map<String, Object> event, long commitLsn) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        int orderDate = ((Number) data.get("order_date")).intValue();
        int purchaser = ((Number) data.get("purchaser")).intValue();
        String shippingAddress = (String) data.get("shipping_address");

        return existing.withUpdatedOrder(LocalDate.ofEpochDay(orderDate), purchaser, shippingAddress, commitLsn);
    }

    @SuppressWarnings("unchecked")
    private OrderLine createOrderLineFromEvent(Map<String, Object> event) {
        Map<String, Object> data = (Map<String, Object>) event.get("after");
        int id = ((Number) data.get("id")).intValue();
        int orderId = ((Number) data.get("order_id")).intValue();
        int productId = ((Number) data.get("product_id")).intValue();
        int quantity = ((Number) data.get("quantity")).intValue();
        BigDecimal price = new BigDecimal(data.get("price").toString());

        return new OrderLine(id, orderId, productId, quantity, price);
    }

    private record TxInfo(String txId, long commitLsn) {}
}
