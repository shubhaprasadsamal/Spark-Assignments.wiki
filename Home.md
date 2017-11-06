Welcome to the Spark-Assignments wiki!

### Assignment -1

#### Count for each order status in orders table:

val orders  = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersMap = orders.map(rec => (rec.split(",")(3),1))

ordersMap.take(5).foreach(println)

val ordersMapReduceByKey = ordersMap.reduceByKey((a,b) => a+b)

ordersMapReduceByKey.collect().foreach(println)


### Assignment -2

#### Word count program and save the result as text file in HDFS location:

val wc = sc.textFile("file:///home/shubhaprasadsamal/data/wordcount/wordcount.txt")

val wcFM = wc.flatMap(rec => rec.split(" "))

val wcFMmap = wcFM.map(rec => (rec,1))

val wcFMmapRBK = wcFMmap.reduceByKey((a,b) => a+b)

*** If we want to print the result as TAB separated:

val wcFMmapRBK_TabSeparated = wcFMmapRBK.map(rec => rec._1+"\t"+rec._2)

wcFMmapRBK.take(10).foreach(println)

val wcFMmapRBK_SATF = wcFMmapRBK.saveAsTextFile("/user/shubhaprasadsamal/data/wordcount/saveAsTestFile/")

hadoop fs -tail /user/shubhaprasadsamal/data/wordcount/saveAsTestFile/part-00000


### Assignment -3

#### Copy a file from Local to HDFS / fro, HDFS to Local:

hadoop fs -copyFromLocal /home/shubhaprasadsamal/smalldeck.txt /user/shubhaprasadsamal/HDFSLocation/

hadoop fs -copyToLocal /user/shubhaprasadsamal/HDFSLocation/smalldeck.txt /home/shubhaprasadsamal/

*** To check the properties of the file

hdfs fsck /user/shubhaprasadsamal/data/wordcount/wordcount.txt -files -blocks -locations