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


### Assignment -4 (Revise Again)

#### Get the total revenue for each day only for CLOSED and COMPLETE orders:

val oRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val oRDDFilter = oRDD.filter(x => x.split(",")(3) == "COMPLETE" || x.split(",")(3) == "CLOSED")

val oRDDFilterMap = oRDDFilter.map(x => (x.split(",")(0).toInt,x.split(",")(1)))


val oiRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")

val oiRDDMap = oiRDD.map(x => (x.split(",")(1).toInt,x.split(",")(4).toDouble))



val joinRDD = oRDDFilterMap.join(oiRDDMap) 

joinRDD.count() - If we join other way also, result will be same - 75408


val joinRDDMap = joinRDD.map(x => x._2)


* Reduce By Key:

val joinRDDMapRBK = joinRDDMap.reduceByKey((a,b) => a+b)

joinRDDMapRBK.count() -- 364

#### Print the result with tab delimited:

val RDDTab = joinRDDMapRBK.map(x => x._1+"\t"+x._2)

RDDTab.take(5).foreach(println)

* Group By Key:

val joinRDDMapGBK = joinRDDMap.groupByKey().map(x => (x._1,x._2.sum))

joinRDDMapGBK.count()

* Aggregate By Key:


### Assignment -5

#### Get the total count for each suit in cards data. Cards data has three field i.e. color, suit, number:

val cRDD = sc.textFile("file:///home/shubhaprasadsamal/data/cards/smalldeck.txt")


val cRDDMap = cRDD.map(x => (x.split("\\|")(1),1))

val cRDDMapRBK = cRDDMap.reduceByKey((a,b) => a+b)

val cRDDMapGBK = cRDDMap.groupByKey().map(x => (x._1,x._2.sum))

cRDDMapRBK.take(5).foreach(println)



### Assignment -6

#### Get the total revenue and count of order item for each day only for CLOSED and COMPLETE orders:


val oRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val oRDDFilter = oRDD.filter(x => x.split(",")(3) == "COMPLETE" || x.split(",")(3) == "CLOSED")

val oRDDFilterMap = oRDDFilter.map(x => (x.split(",")(0).toInt,x.split(",")(1)))


val oiRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")

val oiRDDMap = oiRDD.map(x => (x.split(",")(1).toInt,x.split(",")(4).toDouble))



val joinRDD = oRDDFilterMap.join(oiRDDMap) 

val joinRDDMap = joinRDD.map(x => x._2)


val joinRDDMapABK = joinRDDMap.aggregateByKey((0.0,0))((a,b) => (a._1+b,a._2+1), (totA,totB) => ((totA._1+totB._1),(totA._2+totB._2)))

OR

val joinRDDMapM = joinRDDMap.map(x => (x._1,(x._2,1)))

val joinRDDMapMRBK = joinRDDMapM.reduceByKey((a,b) => (a._1+b._1,a._2+b._2))

joinRDDMapMRBK.take(10).foreach(println)



### Assignment -7

#### UP Election:



### Assignment -8 (Sorting)

#### Display the record based on product category id and price:

val productsRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsRDDF = productsRDD.filter(x => x.split(",")(4) != "")

val productsMap = productsRDDF.map(x => {

     | val y = x.split(",")

     | ((y(1).toInt,y(4).toDouble),x)

     | })


productsMap.sortByKey(false).take(15).foreach(println)

#### Display the record based on ascending order of product category id and descending order of price:

val productsRDDFMap = productsRDDF.map(x => {

     | val r = x.split(",")

     | ((r(1).toInt,-r(4).toDouble),x)

     | })

productsRDDFMap.sortByKey().take(15).foreach(println)



### Assignment -9 (Ranking)

#### Get top 5 product for each category: (Not Completed)

val categoriesRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/categories")

val categoriesRDDMap = categoriesRDD.map(x => {
     | val y = x.split(",")
     | (y(0).toInt,y(2))
     | })

val productsRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsRDDF = productsRDD.filter(x => x.split(",")(4) != "")

val productsRDDFMap = productsRDDF.map(x =>{
     | val y = x.split(",")
     | (y(1).toInt,x)
     | })




### Assignment -10 (saveAsSequenceFile format)

#### Save the RDD as sequence file :

import org.apache.hadoop.io._ (optional in ItVersity Lab)

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMapSeq = ordersRDDMap.saveAsTextFile("/user/shubhaprasadsamal/data/RDDText/orders")

* create Key,value pair of RDD in order to save as sequence file:

val ordersRDDMap = ordersRDD.map(x => (x.split(",")(0),x))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/orders")



### Assignment -11 (SequenceFile format)

* int -> classOf[IntWritable], float -> classOf[FloatWritable], long -> classOf[LongWritable],text -> classOf[Text]

#### read the Sequencefile:

import org.apache.hadoop.io._

val ordersseqRDD = sc.sequenceFile("/user/shubhaprasadsamal/data/RDDSeq/orders", classOf[IntWritable], classOf[Text])

Try see the result



### Assignment -12 (SequenceFile format)

#### write the file into sequence file without key

import org.apache.hadoop.io._

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map(rec => (NullWritable.get(),rec))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey")


### Assignment -13 (SequenceFile format)

#### Read the sequence file which has no Key:

import org.apache.hadoop.io._

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map(rec => (NullWritable.get(),rec))

val ordersRDDMapSeq = ordersRDDMap.saveAsSequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey")

val ordersSeqRDD = sc.sequenceFile("/user/shubhaprasadsamal/data/RDDSeq/OrdersNoKey",classOf[NullWritable],classOf[Text])

val ordersSeqRDDMap = ordersSeqRDD.map(rec => rec._2.toString())

ordersSeqRDDMap.take(10).foreach(println)



### Assignment -14 (SequenceFile using saveAsHadoopFile)

#### Write sequence file by using saveAsHadoopFile:


val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map(x => (new IntWritable(x.split(",")(0).toInt),new Text(x)))

ordersRDDMap.saveAsNewAPIHadoopFile("/user/shubhaprasadsamal/data/RDDHadoopFile/orders")