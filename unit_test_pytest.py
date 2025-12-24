# Databricks notebook source
# customer_null_validator.py
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as spark_sum, when

class CustomerNullCheckError(Exception):
    """Exception for null check failures"""
    pass

class CustomerNullValidator:
    """Simple validator for customer data null checks"""
    
    @staticmethod
    def check_no_nulls(df: DataFrame, columns: list) -> bool:
        """
        Check if specified columns have no null values
        
        Args:
            df: PySpark DataFrame
            columns: List of column names to check
            
        Returns:
            True if no nulls found
            
        Raises:
            CustomerNullCheckError: If null values are found
        """
        # Count nulls for each column
        null_counts = df.select([
            spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
            for c in columns
        ]).collect()[0].asDict()
        
        # Find columns with nulls
        columns_with_nulls = {col: count for col, count in null_counts.items() if count > 0}
        
        if columns_with_nulls:
            error_msg = "Null values found:\n"
            for column, null_count in columns_with_nulls.items():
                error_msg += f"  - {column}: {null_count} null(s)\n"
            raise CustomerNullCheckError(error_msg.strip())
        
        return True
    
    @staticmethod
    def check_null_percentage(df: DataFrame, column: str, max_percentage: float) -> bool:
        """
        Check if null percentage is within acceptable limit
        
        Args:
            df: PySpark DataFrame
            column: Column name to check
            max_percentage: Maximum allowed null percentage (0-100)
            
        Returns:
            True if within threshold
            
        Raises:
            CustomerNullCheckError: If exceeds threshold
        """
        total_rows = df.count()
        null_count = df.filter(col(column).isNull()).count()
        null_percentage = (null_count / total_rows) * 100 if total_rows > 0 else 0
        
        if null_percentage > max_percentage:
            raise CustomerNullCheckError(
                f"{column} has {null_percentage:.2f}% nulls (exceeds {max_percentage}%)"
            )
        
        return True

# COMMAND ----------

# test_customer_null_checks.py
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from customer_null_validator import CustomerNullValidator, CustomerNullCheckError


# Schema Definition
@pytest.fixture
def customer_schema():
    """Define customer data schema"""
    return StructType([
        StructField("Customer_ID", StringType(), True),
        StructField("Customer_Name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("Segment", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("City", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Postal_Code", StringType(), True),
        StructField("Region", StringType(), True)
    ])


# Test Data Fixtures
@pytest.fixture
def complete_customer_data(spark, customer_schema):
    """Customer data with no nulls"""
    data = [
        (1, "John Doe", "john@example.com", "1234567890", "123 Main St", 
         "Consumer", "USA", "New York", "NY", "10001", "East"),
        (2, "Jane Smith", "jane@example.com", "2345678901", "456 Oak Ave", 
         "Corporate", "USA", "Los Angeles", "CA", "90001", "West"),
        (3, "Bob Johnson", "bob@example.com", "3456789012", "789 Pine Rd", 
         "Consumer", "USA", "Chicago", "IL", "60601", "Central"),
    ]
    return spark.createDataFrame(data, customer_schema)


@pytest.fixture
def customer_data_with_nulls(spark, customer_schema):
    """Customer data with some nulls"""
    data = [
        (1, "John Doe", "john@example.com", "1234567890", "123 Main St", 
         "Consumer", "USA", "New York", "NY", "10001", "East"),
        (2, "Jane Smith", None, None, "456 Oak Ave", 
         "Corporate", "USA", "Los Angeles", "CA", "90001", "West"),
        (3, None, "bob@example.com", "3456789012", None, 
         "Consumer", "USA", "Chicago", "IL", None, "Central"),
        (4, "Alice Brown", "alice@example.com", None, "321 Elm St", 
         None, "USA", "Boston", "MA", "02101", "East"),
        (5, "Charlie Wilson", "charlie@example.com", "5678901234", "654 Maple Dr", 
         "Consumer", "USA", "Seattle", None, "98101", "West"),
    ]
    return spark.createDataFrame(data, customer_schema)


# Test Class 1: Required Fields (No Nulls Allowed)
class TestRequiredFields:
    """Test that critical customer fields have no nulls"""
    
    def test_customer_id_no_nulls(self, complete_customer_data):
        """Customer_ID should never be null"""
        assert CustomerNullValidator.check_no_nulls(
            complete_customer_data, ['Customer_ID']
        ) == True
    
    def test_customer_id_with_nulls(self, customer_data_with_nulls):
        """Customer_ID with nulls should fail"""
        with pytest.raises(CustomerNullCheckError, match="Customer_ID"):
            CustomerNullValidator.check_no_nulls(
                customer_data_with_nulls, ['Customer_ID']
            )
    
    def test_customer_name_no_nulls(self, complete_customer_data):
        """Customer_Name should never be null"""
        assert CustomerNullValidator.check_no_nulls(
            complete_customer_data, ['Customer_Name']
        ) == True
    
    def test_customer_name_with_nulls(self, customer_data_with_nulls):
        """Customer_Name with nulls should fail"""
        with pytest.raises(CustomerNullCheckError, match="Customer_Name"):
            CustomerNullValidator.check_no_nulls(
                customer_data_with_nulls, ['Customer_Name']
            )
    
    def test_country_no_nulls(self, complete_customer_data):
        """Country should never be null"""
        assert CustomerNullValidator.check_no_nulls(
            complete_customer_data, ['Country']
        ) == True
    
    def test_multiple_required_fields(self, complete_customer_data):
        """Test multiple required fields together"""
        required_fields = ['Customer_ID', 'Customer_Name', 'Country']
        assert CustomerNullValidator.check_no_nulls(
            complete_customer_data, required_fields
        ) == True
    
    def test_multiple_required_fields_with_nulls(self, customer_data_with_nulls):
        """Test multiple required fields with nulls should fail"""
        required_fields = ['Customer_ID', 'Customer_Name', 'Country']
        with pytest.raises(CustomerNullCheckError) as exc_info:
            CustomerNullValidator.check_no_nulls(
                customer_data_with_nulls, required_fields
            )
        # Check that error message contains the problematic columns
        error_msg = str(exc_info.value)
        assert "Customer_ID" in error_msg or "Customer_Name" in error_msg



# COMMAND ----------

"""
Simple unit test for customer data column validation.
"""
import pytest
import pandas as pd


# Expected columns
EXPECTED_COLUMNS = [
    "Customer_ID",
    "Customer_Name", 
    "email",
    "phone",
    "address",
    "Segment",
    "Country",
    "City",
    "State",
    "Postal_Code",
    "Region"
]


# Fixtures for test data
@pytest.fixture
def valid_customer_df():
    """Valid customer DataFrame with all correct columns."""
    return pd.DataFrame(columns=EXPECTED_COLUMNS)


@pytest.fixture
def customer_df_with_data():
    """Customer DataFrame with sample data."""
    data = {
        "Customer_ID": [1, 2],
        "Customer_Name": ["John Doe", "Jane Smith"],
        "email": ["john@example.com", "jane@example.com"],
        "phone": ["123-456-7890", "098-765-4321"],
        "address": ["123 Main St", "456 Oak Ave"],
        "Segment": ["Corporate", "Consumer"],
        "Country": ["USA", "USA"],
        "City": ["New York", "Los Angeles"],
        "State": ["NY", "CA"],
        "Postal_Code": ["10001", "90001"],
        "Region": ["East", "West"]
    }
    return pd.DataFrame(data)


@pytest.fixture
def customer_df_missing_columns():
    """DataFrame missing some columns."""
    data = {
        "Customer_ID": [1],
        "Customer_Name": ["John Doe"],
        "email": ["john@example.com"]
    }
    return pd.DataFrame(data)


@pytest.fixture
def customer_df_extra_columns():
    """DataFrame with extra columns."""
    data = {
        "Customer_ID": [1],
        "Customer_Name": ["John Doe"],
        "email": ["john@example.com"],
        "phone": ["123-456-7890"],
        "address": ["123 Main St"],
        "Segment": ["Corporate"],
        "Country": ["USA"],
        "City": ["New York"],
        "State": ["NY"],
        "Postal_Code": ["10001"],
        "Region": ["East"],
        "extra_field": ["unexpected"]  # Extra column
    }
    return pd.DataFrame(data)


# Test functions
def test_exact_column_names_match(valid_customer_df):
    """Test DataFrame has exact column names in exact order."""
    assert list(valid_customer_df.columns) == EXPECTED_COLUMNS


def test_column_names_with_data(customer_df_with_data):
    """Test DataFrame with data has correct columns."""
    assert list(customer_df_with_data.columns) == EXPECTED_COLUMNS


def test_all_columns_present_any_order(customer_df_with_data):
    """Test all expected columns are present (order doesn't matter)."""
    assert set(customer_df_with_data.columns) == set(EXPECTED_COLUMNS)


def test_column_count(customer_df_with_data):
    """Test correct number of columns."""
    assert len(customer_df_with_data.columns) == 11


def test_missing_columns_detected(customer_df_missing_columns):
    """Test missing columns are detected."""
    missing = set(EXPECTED_COLUMNS) - set(customer_df_missing_columns.columns)
    assert missing == {
        "phone", "address", "Segment", "Country", 
        "City", "State", "Postal_Code", "Region"
    }


def test_extra_columns_detected(customer_df_extra_columns):
    """Test extra/unexpected columns are detected."""
    extra = set(customer_df_extra_columns.columns) - set(EXPECTED_COLUMNS)
    assert extra == {"extra_field"}


def test_no_extra_columns_when_valid(customer_df_with_data):
    """Test no extra columns in valid DataFrame."""
    extra = set(customer_df_with_data.columns) - set(EXPECTED_COLUMNS)
    assert len(extra) == 0


def test_each_column_exists(customer_df_with_data):
    """Test each expected column exists individually."""
    for col in EXPECTED_COLUMNS:
        assert col in customer_df_with_data.columns, f"Column {col} is missing"


def test_no_duplicate_columns(customer_df_with_data):
    """Test no duplicate column names."""
    assert len(customer_df_with_data.columns) == len(set(customer_df_with_data.columns))


@pytest.mark.parametrize("column_name", EXPECTED_COLUMNS)
def test_individual_column_present(customer_df_with_data, column_name):
    """Test each column is present (parametrized)."""
    assert column_name in customer_df_with_data.columns


def test_column_case_sensitivity():
    """Test column names are case-sensitive."""
    df = pd.DataFrame(columns=["customer_id", "customer_name", "EMAIL"])  # Wrong case
    missing = set(EXPECTED_COLUMNS) - set(df.columns)
    assert len(missing) > 0  # Should have missing columns due to case mismatch