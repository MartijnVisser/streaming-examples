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
import java.util.function.Function;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public record OrderWithLines(
        long id,
        LocalDate orderDate,
        int purchaser,
        String shippingAddress,
        @JsonIgnore Map<Integer, OrderLine> linesById,
        long commitLsn,
        boolean deleted) {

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

    public OrderWithLines withUpdatedOrder(LocalDate orderDate, int purchaser, String shippingAddress, long newCommitLsn) {
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, new HashMap<>(this.linesById), newCommitLsn, false);
    }

    public OrderWithLines markDeleted(long newCommitLsn) {
        return new OrderWithLines(id, orderDate, purchaser, shippingAddress, new HashMap<>(this.linesById), newCommitLsn, true);
    }

    public List<OrderLine> linesList() {
        return linesById != null ? new ArrayList<>(linesById.values()) : new ArrayList<>();
    }
}
