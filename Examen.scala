package examen_estructura

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.functions._


object Examen {

  /** Ejercicio 1: Crear un DataFrame y realizar operaciones básicas
   * Pregunta: Crea un DataFrame a partir de una secuencia de tuplas que contenga información sobre
   * estudiantes (nombre, edad, calificación).
   * Realiza las siguientes operaciones:
   *
   * Muestra el esquema del DataFrame.
   * Filtra los estudiantes con una calificación mayor a 8.
   * Selecciona los nombres de los estudiantes y ordénalos por calificación de forma descendente.
   */
 def ejercicio1(estudiantes: DataFrame)(implicit spark: SparkSession): DataFrame = {
   estudiantes.printSchema()

   val filtro =  estudiantes.filter(col("calificacion") > 8)
     filtro.show()

   val ordenados = estudiantes
      .orderBy(col("calificacion").desc)
     ordenados.show()
   ordenados



 }

  /** Ejercicio 2: UDF (User Defined Function)
   * Pregunta: Define una función que determine si un número es par o impar.
   * Aplica esta función a una columna de un DataFrame que contenga una lista de números.
   */
  def ejercicio2(numeros: DataFrame)(implicit spark: SparkSession): DataFrame = {

    val parImpar = udf((n: Int) => if (n % 2 == 0) "Par" else "Impar")
    val columna = numeros.withColumn("resultado", parImpar(numeros("numero")))
      .select("resultado")
    columna.show()
    columna
  }

  /** Ejercicio 3: Joins y agregaciones
   * Pregunta: Dado dos DataFrames,
   * uno con información de estudiantes (id, nombre)
   * y otro con calificaciones (id_estudiante, asignatura, calificacion),
   * realiza un join entre ellos y calcula el promedio de calificaciones por estudiante.
   */
  def ejercicio3(estudiantes: DataFrame, calificaciones: DataFrame): DataFrame = {

    val dosDataFrame = estudiantes.join(calificaciones, estudiantes("id") === calificaciones("id_estudiante"), "left")

    val promedioPorEstudiante = dosDataFrame
      .groupBy("id", "nombre")
      .agg(round(avg("calificacion"), 2).alias("promedio"))
    promedioPorEstudiante.show()
    promedioPorEstudiante
  }



  /** Ejercicio 4: Uso de RDDs
   * Pregunta: Crea un RDD a partir de una lista de palabras y cuenta la cantidad de ocurrencias de cada palabra. */

  def ejercicio4(palabras: List[String])(implicit spark: SparkSession): RDD[(String, Int)] = {

    val rdd: RDD[String] = spark.sparkContext.parallelize(palabras)

    val conteo: RDD[(String, Int)] = rdd
      .map(word => (word, 1))
      .reduceByKey((a, b) => a + b)
      conteo


  }

  /**
   * Ejercicio 5: Procesamiento de archivos
   * Pregunta: Carga un archivo CSV que contenga información sobre
   * ventas (id_venta, id_producto, cantidad, precio_unitario)
   * y calcula el ingreso total (cantidad * precio_unitario) por producto.
   */
  def ejercicio5(ventas: DataFrame)(implicit spark: SparkSession): DataFrame = {

    val total: DataFrame = ventas
      .withColumn("ingreso", col("cantidad") * col("precio_unitario"))
      .groupBy("id_producto")
      .agg(sum("ingreso").alias("ingreso_total"))

    total
  }

}
