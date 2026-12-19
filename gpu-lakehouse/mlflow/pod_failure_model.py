"""MLflow pyfunc wrapper around the best Spark ML classification pipeline.

MLflow's built-in Spark pyfunc wrapper returns only the predicted class label.
This wrapper loads the logged Spark pipeline artifact and returns the class
label plus both class probabilities so the Streamlit page can show failure risk.
"""
import mlflow.pyfunc
import pandas as pd


class PodFailureProbabilityModel(mlflow.pyfunc.PythonModel):
    def load_context(self, context):
        import mlflow.spark
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()
        if spark is None:
            spark = (
                SparkSession.builder.appName("pod-failure-serving")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .getOrCreate()
            )
        spark.sparkContext.setLogLevel("ERROR")
        self.spark = spark
        self.spark_model = mlflow.spark.load_model(
            context.artifacts["spark_pipeline"]
        )

    def predict(self, context, model_input, params=None):
        if not isinstance(model_input, pd.DataFrame):
            model_input = pd.DataFrame(model_input)

        spark_df = self.spark.createDataFrame(model_input)
        preds = (
            self.spark_model.transform(spark_df)
            .select("prediction", "probability")
            .toPandas()
        )

        probabilities = preds["probability"]
        return pd.DataFrame(
            {
                "prediction": preds["prediction"].astype(float),
                "failed_probability": probabilities.map(
                    lambda vector: float(vector[1])
                ),
                "not_failed_probability": probabilities.map(
                    lambda vector: float(vector[0])
                ),
            }
        )
