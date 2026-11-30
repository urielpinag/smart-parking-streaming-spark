try:
    import findspark
    findspark.init()
except ImportError:
    pass

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StringType,
    IntegerType,
    LongType,
    ShortType,
    DoubleType,
    FloatType,
    BooleanType,
    DateType,
    TimestampType,
    BinaryType,
    StructField,
    ArrayType,
    DecimalType,
)
from pyspark.sql.functions import count, when, isnull


class SparkUtils:
    """Utility wrapper for SparkSession initialization, schema generation, and null profiling."""

    def __init__(
        self,
        app_name,
        master_url=None,
        spark_jars=None,
        spark_packages=None,
        shuffle_partitions="5",
    ):
        spark_builder = SparkSession.builder.appName(app_name)

        if master_url is not None:
            spark_builder = spark_builder.master(master_url)

        if spark_jars is not None:
            spark_builder = spark_builder.config("spark.jars", spark_jars)

        if spark_packages is not None:
            spark_builder = spark_builder.config("spark.jars.packages", spark_packages)

        spark_builder = spark_builder.config("spark.sql.session.timeZone", "UTC")

        self._spark = spark_builder.getOrCreate()
        self._spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))

    @property
    def spark(self):
        return self._spark

    @staticmethod
    def generate_schema(columns_info) -> StructType:
        """
        Generates a StructType schema from a list of (column_name, data_type_string) tuples.

        Args:
            columns_info (list of tuples): Each tuple contains (column_name, data_type_string),
                or (column_name, "struct", sub_fields) for nested structs.

        Returns:
            StructType: PySpark StructType schema.
        """
        type_mapping = {
            "string": StringType(),
            "int": IntegerType(),
            "long": LongType(),
            "short": ShortType(),
            "double": DoubleType(),
            "float": FloatType(),
            "boolean": BooleanType(),
            "date": DateType(),
            "timestamp": TimestampType(),
            "binary": BinaryType(),
            "array_int": ArrayType(IntegerType()),
            "array_string": ArrayType(StringType()),
            "decimal_10_2": DecimalType(10, 2),
            "decimal_12_2": DecimalType(12, 2),
            "struct": StructType(),
        }

        struct_fields = []

        for column_info in columns_info:
            col_name = column_info[0]
            col_type = column_info[1]

            if col_type == "struct":
                if len(column_info) < 3 or not isinstance(column_info[2], list):
                    raise ValueError(
                        f"Column '{col_name}' is declared as 'struct' but "
                        "no sub-fields list was provided as the third element."
                    )
                nested_schema = SparkUtils.generate_schema(column_info[2])
                struct_field = StructField(col_name, nested_schema, True)

            elif col_type not in type_mapping:
                raise ValueError(
                    f"Unsupported data type: '{col_type}' for column '{col_name}'"
                )

            else:
                struct_field = StructField(col_name, type_mapping[col_type], True)

            struct_fields.append(struct_field)

        return StructType(struct_fields)

    @staticmethod
    def count_nulls(df):
        """Return a single-row DataFrame with the null count for every column."""
        return df.select(
            [count(when(isnull(c), c)).alias(c) for c in df.columns]
        )
