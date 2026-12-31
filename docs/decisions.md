001 - I will be using Google Cloud Platform due to existing knowledge of the platform, free credits with a new opening account, built in budgeting alerts and BigQuery which can act as the data warehouse for this project. It also offers the opportunity to use cloud storage buckets for the raw layer and pub/sub for steaming. 

002 - customer dimension will be type 2 specifically for the values of delivery address and postcode_district to reflect changes if they move or want a different address to send their order to. For other details such as email, phone and name, it will be type 1 - these values will be overwritten in reflect in older orders with the new values. 

003 - store dimension will be type 1 as stores will rarely change name / move location. If the store does happen to move location, it will be added as a new entry ( new store) to preserve history in records.

004 - fish dimension will need history as whether it is msc certified / its origin might change, so type 2 makes sense here

005 - date dimension will be fixed values loaded from a calendar as it will not need to change once loaded.

006 - customer email will be trimmed, lowercased and hashed using SHA-256 to create a normalised customer id, similar to how it is used as customer_ref in reviews. This makes it easier to query different order lines.