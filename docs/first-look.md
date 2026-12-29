## What is wrong in the csv file?

1. Dates aren't standardised in Order Date column- some include timestamps, some don't. Some data is slash seperated, others seperated by a hyphon.
2. Order ID's aren't unique - seems that multiple rows contain the same Order ID with different information - i've noticed that so far it is the same time / customer info but different products
3. Unit prices are not uniform - some contain £ signs, others don't