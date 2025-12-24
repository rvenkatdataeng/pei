# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC Run the helper function

# COMMAND ----------

# MAGIC %run ./2_helper_functions

# COMMAND ----------

# MAGIC %run ./schema_file

# COMMAND ----------

# MAGIC %md
# MAGIC NOTE: MAKE SURE THE FILES ARE UPLOADED TO LANDING VOLUME AS SHOWN BELOW.
# MAGIC
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/pei_landing_files.png)

# COMMAND ----------

def process_files():

    location='/Volumes/pei_group/bronze/landing'

    lst = listfiles(location)
    catalog_name = 'pei_group'
    schema_name = 'bronze'

    for file in lst:
         if file.size>0:
             filetype = file.name.split('.')[-1]
             filename = file.name.split('.')[0]
             table_name = catalog_name+'.'+schema_name+'.'+filename
             absfile_path = file.path
             file_path = absfile_path.replace('dbfs:','')


             if filetype=='csv':
                 file_schema = schema[filename]
                 df = read_csvfile(file_path, file_schema)
                 write_to_table(df, table_name)
             elif filetype=='json':
                 df = read_jsonfile(file_path)
                 write_to_table(df, table_name)
             elif filetype=='xlsx':
                 df = read_excelfile(file_path)
                 write_to_table(df, table_name)
             else:
                 print('File type not supported')

                

# COMMAND ----------

process_files()