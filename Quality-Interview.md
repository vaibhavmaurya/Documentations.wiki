Use Case: Testing Data Quality and Validation for an E-commerce Data Warehouse

Background:
An e-commerce company has a data warehouse that stores data related to customers, products, and transactions. Data is ingested from multiple sources such as web applications, mobile applications, and third-party APIs. The data warehouse is used for data analytics, reporting, and generating insights to make informed business decisions. The quality of the data is crucial to ensure accurate results and make reliable decisions.

As a Quality Engineer, your task is to validate the data quality and consistency in the data warehouse.

Sample Data:

1. `customers` table:

| customer_id | first_name | last_name | email                 | registration_date |
|-------------|------------|-----------|-----------------------|------------------|
| 1           | Alice      | Smith     | alice.smith@email.com | 2022-01-01       |
| 2           | Bob        | Johnson   | bob.johnson@email.com | 2022-01-15       |
| 3           | Carol      | Williams  | carol.williams@email.com | 2022-01-20   |

2. `products` table:

| product_id | product_name | price | category |
|------------|--------------|-------|----------|
| 101        | T-shirt      | 19.99 | Apparel  |
| 102        | Jeans        | 49.99 | Apparel  |
| 103        | Shoes        | 89.99 | Footwear |

3. `orders` table:

| order_id | customer_id | order_date | total_amount |
|----------|-------------|------------|--------------|
| 2001     | 1           | 2022-01-02 | 69.98        |
| 2002     | 2           | 2022-01-16 | 49.99        |
| 2003     | 3           | 2022-01-21 | 89.99        |

4. `order_items` table:

| order_item_id | order_id | product_id | quantity | price |
|---------------|----------|------------|----------|-------|
| 3001          | 2001     | 101        | 1        | 19.99 |
| 3002          | 2001     | 102        | 1        | 49.99 |
| 3003          | 2002     | 102        | 1        | 49.99 |
| 3004          | 2003     | 103        | 1        | 89.99 |

Detailed Steps:

1. Data Completeness:
   a. Check if all required tables (`customers`, `products`, `orders`, and `order_items`) and columns are present in the data warehouse schema.
   b. Write SQL queries to count the number of rows in each table:

```sql
SELECT COUNT(*) FROM customers;
SELECT COUNT(*) FROM products;
SELECT COUNT(*) FROM orders;
SELECT COUNT(*) FROM order_items;

