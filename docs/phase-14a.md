# Private BI inventory

Run python3 -m infrastructure.bi_readiness plan locally and audit in CloudShell.
The plan uses an in-memory SQLite fixture to check the dataset against repository
columns and historical product keys. The audit only reads AWS metadata.
Inventory success does not prove network connectivity or subscription eligibility.
Keep the main scheduler disabled and the dispatcher paused.

The SQL in redshift/bi_sales.sql is a candidate sales-line dataset for SPICE.
Use a scoped read-only identity and private VPC connectivity for the eventual
import. Never give the BI user the warehouse admin secret. Do not expose Redshift
publicly. Retain historical product names via product_key and use fact revenue.
After import validate distinct sales_id = 21646, sum(units) = 129270 and
sum(revenue) = 8028706.30 before publishing. Do not sum distinct invoice counts
across products. Visit IDs here exclude visits with no sale.
