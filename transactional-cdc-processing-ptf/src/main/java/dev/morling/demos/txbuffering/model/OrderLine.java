/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.morling.demos.txbuffering.model;

import java.math.BigDecimal;
import java.util.Objects;

import org.apache.flink.table.annotation.DataTypeHint;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * POJO representing an order line. Converted from record to class
 * for Flink structured type compatibility (requires default constructor).
 */
public class OrderLine {

    public int id;
    public int orderId;
    public int productId;
    public int quantity;

    @DataTypeHint("DECIMAL(10, 2)")
    public BigDecimal price;

    public OrderLine() {
    }

    @JsonCreator
    public OrderLine(
            @JsonProperty("id") int id,
            @JsonProperty("orderId") int orderId,
            @JsonProperty("productId") int productId,
            @JsonProperty("quantity") int quantity,
            @JsonProperty("price") BigDecimal price) {
        this.id = id;
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.price = price;
    }

    public int id() {
        return id;
    }

    public int orderId() {
        return orderId;
    }

    public int productId() {
        return productId;
    }

    public int quantity() {
        return quantity;
    }

    public BigDecimal price() {
        return price;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        OrderLine orderLine = (OrderLine) o;
        return id == orderLine.id && orderId == orderLine.orderId && productId == orderLine.productId
                && quantity == orderLine.quantity && Objects.equals(price, orderLine.price);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, orderId, productId, quantity, price);
    }

    @Override
    public String toString() {
        return "OrderLine[id=" + id + ", orderId=" + orderId + ", productId=" + productId
                + ", quantity=" + quantity + ", price=" + price + "]";
    }
}
