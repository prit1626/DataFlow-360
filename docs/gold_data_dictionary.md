# Gold data dictionary

Each active table lives at `data/gold/instacart/gold_<name>/`. Read only that snapshot.
IDs retain their Silver meanings. Counts are integral. Rates and shares are unrounded
fractions from 0 to 1. Format them as percentages only at display time. A rate with
no denominator is null. Demand counts observed order-product lines, with no price,
revenue or physical unit assumption.

| Table suffix | Unique grain | Columns and calculations |
| --- | --- | --- |
| order_summary | order_id | user_id, eval_set, order_number, order_dow, order_hour_of_day and days_since_prior_order from Silver. basket_size counts observed lines. reordered_items sums reordered. non_reordered_items is the difference. basket_reorder_rate divides reordered_items by basket_size. has_observed_items indicates visibility. Test baskets and their item metrics remain null. |
| product_performance | product_id | product_name, aisle_id, aisle, department_id and department describe the catalogue. total_order_lines equals distinct_orders because Silver guarantees unique order/product pairs. reorder_count and non_reorder_count split demand. avg_cart_position averages add_to_cart_order. product_rank ranks across the catalogue and department_rank within a department. |
| department_performance | department_id | department label, catalog_product_count, distinct_products_purchased, total_order_lines, reorder_count, distinct_orders and department_rank. demand_share divides department lines by global lines. An order can occur in several departments. |
| reorder_analysis | order_number | observed_orders, total_order_lines, reordered_lines, non_reordered_lines, avg_basket_size, orders_with_reorders and orders_with_reorders_rate. The last divides baskets with any reorder by observed orders at that sequence. Later sequences reflect customers with longer histories. |
| order_time_analysis | order_dow, order_hour_of_day | total_orders, observed_orders, unique_customers, total_order_lines, avg_basket_size, reorder_count and order_share. The share uses all orders including test orders. Days are source indices 0–6, hours 0–23. No calendar dates inferred. |
| customer_ordering | user_id | total_orders, observed_orders, total_order_lines, avg_basket_size, total_reordered_lines, avg_recorded_days_between_orders, max_order_number, preferred_order_hour and preferred_order_dow. Preferences are independent modes of all orders, ties favour the smaller index. |
| kpi_summary | silver_run_id | total_customers, total_orders, total_observed_orders, total_test_orders, total_products, total_purchased_products, total_departments, total_aisles, total_order_lines and total_reordered_lines. Includes overall_reorder_rate, avg_basket_size, avg_orders_per_customer, avg_recorded_days_between_orders, peak_order_hour, peak_order_dow, top_product_id, top_department_id and technical gold_generated_at (UTC). |

All product, department, sequence, time and customer tables include reorder_rate
computed as reordered lines divided by observed lines. Global rates use global
counts. Average basket size excludes unavailable baskets. Average recorded intervals
exclude first-order nulls and preserve the 30-day cap. Popularity ranks order by line
count descending, then lowest ID. Peak day and hour use separate marginal order
counts with the lowest index winning ties. Use Silver order_products_enriched for
the future warehouse line fact. Gold aggregates cannot reconstruct its rows.
