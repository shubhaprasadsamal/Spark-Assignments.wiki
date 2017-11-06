Welcome to the Spark-Assignments wiki!

### Assignment -1

#### Count for each order status in orders table:

val orders  = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersMap = orders.map(rec => (rec.split(",")(3),1))

ordersMap.take(5).foreach(println)

val ordersMapReduceByKey = ordersMap.reduceByKey((a,b) => a+b)

ordersMapReduceByKey.collect().foreach(println)
