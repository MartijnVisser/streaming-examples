/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.morling.demos.txbuffering.model;

import java.math.BigDecimal;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public record OrderLine(int id, int orderId, int productId, int quantity, BigDecimal price) {

    @JsonCreator
    public static OrderLine fromJson(
            @JsonProperty("id") int id,
            @JsonProperty("orderId") int orderId,
            @JsonProperty("productId") int productId,
            @JsonProperty("quantity") int quantity,
            @JsonProperty("price") BigDecimal price) {
        return new OrderLine(id, orderId, productId, quantity, price);
    }
}
