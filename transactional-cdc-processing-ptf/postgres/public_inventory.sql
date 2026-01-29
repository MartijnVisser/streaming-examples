--
--  SPDX-License-Identifier: Apache-2.0
--
--  Copyright The original authors
--
--  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
--

SET search_path TO inventory;

DROP TABLE IF EXISTS orders;

CREATE TABLE orders (
  id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY (START WITH 10001),
  order_date DATE NOT NULL,
  purchaser INT NOT NULL REFERENCES customers(id),
  shipping_address TEXT NOT NULL
);
ALTER TABLE orders REPLICA IDENTITY FULL;

CREATE TABLE order_lines (
  id INT PRIMARY KEY GENERATED ALWAYS AS IDENTITY (START WITH 100001),
  order_id INT NOT NULL REFERENCES orders(id),
  product_id INT NOT NULL REFERENCES products(id),
  quantity INT NOT NULL,
  price NUMERIC(10, 2) NOT NULL
);
ALTER TABLE order_lines REPLICA IDENTITY FULL;
