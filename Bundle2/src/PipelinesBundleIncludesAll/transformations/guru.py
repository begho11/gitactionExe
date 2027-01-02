from pyspark import pipelines as dp

lis=[1,2,3,4,5,5,5]
for i in range(len(lis)):
    if lis[i]==5:
        lis[i]=0
        print(lis[i])
@dp.table()
def begon():
    return spark.createDataFrame(lis, "int")