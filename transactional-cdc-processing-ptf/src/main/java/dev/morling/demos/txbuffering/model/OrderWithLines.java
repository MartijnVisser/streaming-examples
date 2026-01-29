/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.morling.demos.txbuffering.model;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * POJO representing an order with its lines. Converted from record to class
 * for Flink structured type compatibility (requires default constructor).
 */
public class OrderWithLines {

    public long id;
    public LocalDate orderDate;
    public int purchaser;
    public String shippingAddress;

    @JsonIgnore
    public Map<Integer, OrderLine> linesById;

    public long commitLsn;
    public boolean deleted;

    public OrderWithLines() {
        this.linesById = new HashMap<>();
    }

    public OrderWithLines(long id, LocalDate orderDate, int purchaser, String shippingAddress,
            Map<Integer, OrderLine> linesById, long commitLsn, boolean deleted) {
        this.id = id;
        this.orderDate = orderDate;
        this.purchaser = purchaser;
        this.shippingAddress = shippingAddress;
        this.linesById = linesById != null ? linesById : new HashMap<>();
        this.commitLsn = commitLsn;
        this.deleted = deleted;
    }

    @JsonGetter("lines")
    public Collection<OrderLine> lines() {
        return linesById != null ? linesById.values() : null;
    }

    @JsonCreator
    public static OrderWithLines fromJson(
            @JsonProperty("id") long id,
            @JsonProperty("orderDate") LocalDate orderDate,
            @JsonProperty("purchaser") int purchaser,
            @JsonProperty("shippingAddress") String shippingAddress,
            @JsonProperty("lines") List<OrderLine> lines,
            @JsonProperty("commitLsn") long commitLsn,
            @JsonProperty("deleted") boolean deleted) {
        Map<Integer, OrderLine> linesById = lines != null
                ? lines.stream().collect(Collectors.toMap(OrderLine::id, Function.identity()))
                : new HashMap<>();
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, linesById, commitLsn, deleted);
    }

    public static OrderWithLines create(
            long id,
            LocalDate orderDate,
            int purchaser,
            String shippingAddress,
            long commitLsn) {
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, new HashMap<>(), commitLsn, false);
    }

    public OrderWithLines withLine(OrderLine line, long newCommitLsn) {
        Map<Integer, OrderLine> newLines = new HashMap<>(this.linesById);
        newLines.put(line.id(), line);
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, newLines, newCommitLsn, false);
    }

    public OrderWithLines withoutLine(int lineId, long newCommitLsn) {
        Map<Integer, OrderLine> newLines = new HashMap<>(this.linesById);
        newLines.remove(lineId);
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, newLines, newCommitLsn, this.deleted);
    }

    public OrderWithLines withUpdatedOrder(LocalDate orderDate, int purchaser, String shippingAddress,
            long newCommitLsn) {
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, new HashMap<>(this.linesById),
                newCommitLsn, false);
    }

    public OrderWithLines markDeleted(long newCommitLsn) {
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, new HashMap<>(this.linesById),
                newCommitLsn, true);
    }

    public List<OrderLine> linesList() {
        return linesById != null ? new ArrayList<>(linesById.values()) : new ArrayList<>();
    }

    // Getters for compatibility with existing code
    public long id() {
        return id;
    }

    public LocalDate orderDate() {
        return orderDate;
    }

    public int purchaser() {
        return purchaser;
    }

    public String shippingAddress() {
        return shippingAddress;
    }

    public Map<Integer, OrderLine> linesById() {
        return linesById;
    }

    public long commitLsn() {
        return commitLsn;
    }

    public boolean deleted() {
        return deleted;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        OrderWithLines that = (OrderWithLines) o;
        return id == that.id && purchaser == that.purchaser && commitLsn == that.commitLsn && deleted == that.deleted
                && Objects.equals(orderDate, that.orderDate) && Objects.equals(shippingAddress, that.shippingAddress)
                && Objects.equals(linesById, that.linesById);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, orderDate, purchaser, shippingAddress, linesById, commitLsn, deleted);
    }

    @Override
    public String toString() {
        return "OrderWithLines[id=" + id + ", orderDate=" + orderDate + ", purchaser=" + purchaser
                + ", shippingAddress=" + shippingAddress + ", linesById=" + linesById
                + ", commitLsn=" + commitLsn + ", deleted=" + deleted + "]";
    }
}
