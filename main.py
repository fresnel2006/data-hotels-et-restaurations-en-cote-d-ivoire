from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, col, translate, trim, lower
from pyspark.sql.types import DoubleType

spark=SparkSession.builder.getOrCreate()
ci=spark.read.csv("Hôtels et restauration en Côte d'Ivoire.csv",header=True,inferSchema=False,encoding="UTF-8")

nouvelle_colonne=["a supprimer1","longitude","latitude","segment de la route","categorie","nom de l'etablissement","geometrie","a supprimer2","ville ou commune","rue"]
j=0
for i in ci.columns:
    ci=ci.withColumnRenamed(i,nouvelle_colonne[j])
    j=j+1

for i in ci.columns:
    ci=ci.withColumn(i,regexp_replace(col(i),r'""coordinates"":\[',""))
    ci=ci.withColumn(i,regexp_replace(col(i),r'\]\}"',""))

for i in ["a supprimer1","a supprimer2"]:
    ci=ci.drop(i)

for i in ci.columns:
    ci = ci.withColumn(i, lower(trim(col(i))))
    ci=ci.withColumn(i,translate(col(i),"éèêëîïâäàôöç","eeeeiiaaaooc"))

valeur_a_changer=["абиджан","кот-д'ивуар"]
valeur_a_mettre=["abidjan","cote d'ivoire"]
j=0
for i in valeur_a_changer:
    ci=ci.withColumn("ville ou commune",regexp_replace(col("ville ou commune"),f"{valeur_a_changer[j]}",f"{valeur_a_mettre[j]}"))
    j=j+1

colonne_a_double=["longitude","latitude"]
for i in colonne_a_double:
    ci=ci.withColumn(i,col(i).cast(DoubleType()))

ci=ci.fillna(0)
ci=ci.fillna("non specifie")
ci.show(300,False)
ci=ci.dropDuplicates()

ci.printSchema()
