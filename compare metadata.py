# Databricks notebook source
# DBTITLE 1,setup
# MAGIC %run /Workspace/Users/madhu.allu@bayer.com/Study_Config/setup_22676

# COMMAND ----------

# MAGIC %md
# MAGIC ## Functions

# COMMAND ----------

# DBTITLE 1,call compare_Metadata_Spectrum_PATH

compare_Metadata_Spectrum_PATH=fn_compare_Metadata_Spectrum_PATH(Param_PATH=Param_BronzePath, MODELNAME='10_RAWp',Study_Cat=Param_StudyCat, Schema_TRG=Param_RawpStaSchema)

display(compare_Metadata_Spectrum_PATH)

# COMMAND ----------

# DBTITLE 1,fn_compare_Metadata_Spectrum_PATH_by_Table

def fn_compare_Metadata_Spectrum_PATH_by_Table(
    Param_PATH,
    MODELNAME,
    Study_Cat,
    Schema_TRG
):
    Spectrum_Metadata_by_Model = fn_Spectrum_Metadata_by_Model(
        STUDY=Param_PATH,
        MODEL=MODELNAME
    )
    Spectrum_Metadata_by_Model = Spectrum_Metadata_by_Model.dropDuplicates(
        ['TABLENAME']
    )
    
    PATH_Metadata_by_Model = fn_PATH_Metadata_by_Model(
        Study_Category=Study_Cat,
        Schema_Target=Schema_TRG
    )
    PATH_Metadata_by_Model = PATH_Metadata_by_Model.dropDuplicates(
        ['table_pyspark_Upper']
    )
    
    Spect_Path_common = Spectrum_Metadata_by_Model.join(
        PATH_Metadata_by_Model,
        Spectrum_Metadata_by_Model['TABLENAME'] == PATH_Metadata_by_Model['table_pyspark_Upper'],
        how='outer'
    )
    
    Spect_Path_common = Spect_Path_common.withColumn(
        'Result',
        when(
            (Spect_Path_common['TABLENAME'].isNotNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNotNull()) &
            (Spect_Path_common['TABLENAME'] == Spect_Path_common['table_pyspark_Upper']),
            lit('Table Matched')
        ).when(
            (Spect_Path_common['TABLENAME'].isNotNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNull()),
            lit('Table missing in Target')
        ).when(
            (Spect_Path_common['TABLENAME'].isNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNotNull()),
            lit('Table missing in Source')
        ).otherwise(
            lit('Cross check table')
        )
    )
    return Spect_Path_common

#compare_Metadata_Spectrum_PATH = fn_compare_Metadata_Spectrum_PATH_by_Table(  Param_PATH=Param_BronzePath,    MODELNAME='10_RAWp',    Study_Cat=Param_StudyCat,    Schema_TRG=Param_RawpStaSchema)

#display(compare_Metadata_Spectrum_PATH)

# COMMAND ----------

#edc_filters_all_manual = spark.sql(f" select * from cdl_20186_dev.metadata.edc_filters_all_manual ") 
#display(edc_filters_all_manual)


# COMMAND ----------

# DBTITLE 1,fn_compare_Metadata_PATH_PATH_by_Table

def fn_compare_Metadata_PATH_PATH_by_Table(  Source_Study_Category,    Source_Schema,    Target_Study_Category,    Target_Schema):
    source_schema=fn_PATH_Metadata_by_Model(Study_Category=Source_Study_Category, Schema_Target=Source_Schema)
    target_schema=fn_PATH_Metadata_by_Model(Study_Category=Target_Study_Category, Schema_Target=Target_Schema)
    
    source_schema_utab=source_schema.dropDuplicates(['table_pyspark_Upper'])
    source_schema_utab=source_schema_utab.select('table_pyspark_Upper')

    target_schema_utab=target_schema.dropDuplicates(['table_pyspark_Upper'])
    target_schema_utab=target_schema_utab.withColumn("table_u_target_schema", col('table_pyspark_Upper') )
    target_schema_utab=target_schema_utab.select('table_u_target_schema')
    #display(source_schema_utab)
    #display(target_schema_utab)

    source_schema_utab_notmatch_target=source_schema_utab.join(target_schema_utab,
                                                 source_schema_utab.table_pyspark_Upper== target_schema_utab.table_u_target_schema, how='outer')

    #display(source_schema_utab_notmatch_target)
    
    source_schema_utab_notmatch_target = source_schema_utab_notmatch_target.withColumn(
        'Result',
        when(
            (source_schema_utab_notmatch_target['table_pyspark_Upper'].isNotNull()) &
            (source_schema_utab_notmatch_target['table_u_target_schema'].isNotNull()) &
            (source_schema_utab_notmatch_target['table_pyspark_Upper'] == source_schema_utab_notmatch_target['table_u_target_schema']),
            lit('Table Matched')
        ).when(
            (source_schema_utab_notmatch_target['table_pyspark_Upper'].isNotNull()) &
            (source_schema_utab_notmatch_target['table_u_target_schema'].isNull()),
            lit('Table missing in Target')
        ).when(
            (source_schema_utab_notmatch_target['table_pyspark_Upper'].isNull()) &
            (source_schema_utab_notmatch_target['table_u_target_schema'].isNotNull()),
            lit('Table missing in Source')
        ).otherwise(
            lit('Cross check table')
        )
    )

    #display(source_schema_utab_notmatch_target)
    return source_schema_utab_notmatch_target

#source_schema_utab_notmatch_target=fn_compare_Metadata_PATH_PATH_by_Table(  Source_Study_Category=Param_StudyCat,    Source_Schema=Param_RawSchema,    Target_Study_Category=Param_StudyCat,    Target_Schema=Param_PreProcSchema)

#display(source_schema_utab_notmatch_target)

# COMMAND ----------

# DBTITLE 1,fn_PATH_Metadata_by_Model_by_Table
def fn_PATH_Metadata_by_Model_by_Table(Study_Category, Schema_Target):
    PATH_Metadata_by_Model=fn_PATH_Metadata_by_Model(Study_Category=Study_Category, Schema_Target=Schema_Target)
    PATH_Metadata_by_Model_utab=PATH_Metadata_by_Model.dropDuplicates(['table_pyspark_Upper'])
    PATH_Metadata_by_Model_utab=PATH_Metadata_by_Model_utab.select('table_pyspark_Upper')
    PATH_Metadata_by_Model_utab=PATH_Metadata_by_Model_utab.orderBy(col('table_pyspark_Upper').asc())
    #display(PATH_Metadata_by_Model_utab)
    return PATH_Metadata_by_Model_utab

#Metadata_by_Model_by_Table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_RawpSchema)
#display(Metadata_by_Model_by_Table)

# COMMAND ----------

# DBTITLE 1,fn_Spectrum_Metadata_by_Model_by_Table
#Function or Program Name: 	fn_Spectrum_Metadata_by_Model
#Created By              :  Madhu Allu 
#Date                    :  23-Jun-2025 							
#Check Description:	Get Spectrum_Metadata_by_Model   
#Input:1) Parameter1 should be study 
#2) Parameter2 should be Schema 

#Example: #Spectrum_Metadata_by_Model = fn_Spectrum_Metadata_by_Model(STUDY=Param_BronzePath, MODEL='10_RAWp')
#Ouput: return metadata of scehma 

def fn_Spectrum_Metadata_by_Model_by_Table(STUDY, MODEL): 
    Metadata_Spectrum = spark.sql(f"select * from {Param_TransfStoreCat}.{Param_TransfStoreSchema}.metadata_spectrum") # Get Spec from Catalog 
    
    Metadata_Spectrum_Target_Model = Metadata_Spectrum[
        (upper(Metadata_Spectrum['STUDYID']) == upper(lit(STUDY))) & 
        (upper(Metadata_Spectrum['MODEL']) == upper(lit(MODEL)))
    ]
    Metadata_Spectrum_Target_Model=Metadata_Spectrum_Target_Model.dropDuplicates(['TABLENAME'])
    Metadata_Spectrum_Target_Model=Metadata_Spectrum_Target_Model.orderBy(col('TABLENAME').asc())
    Metadata_Spectrum_Target_Model = Metadata_Spectrum_Target_Model.select(
        "STUDYID", "MODEL", "TABLENAME"
    )
    return Metadata_Spectrum_Target_Model    

#Spectrum_Metadata_by_Model_by_Table = fn_Spectrum_Metadata_by_Model_by_Table(STUDY=Param_BronzePath, MODEL='10_RAWp')
#display(Spectrum_Metadata_by_Model_by_Table)

# COMMAND ----------

# DBTITLE 1,fn_Spectrum_Metadata_by_Model_Type_by_Model

def fn_Spectrum_Metadata_by_Model_Type_by_Model(Param_TransfStoreCat, MODEL_TYPE): 
    Metadata_Spectrum = spark.sql(f"select * from {Param_TransfStoreCat}.{Param_TransfStoreSchema}.metadata_spectrum where upper(MODEL_TYPE) like '%{MODEL_TYPE}%' ")  
    Metadata_Spectrum=Metadata_Spectrum.dropDuplicates(['STUDYID','MODEL'])
    Metadata_Spectrum=Metadata_Spectrum.orderBy(col('MODEL').asc())
    Metadata_Spectrum = Metadata_Spectrum.select(
        "STUDYID", "MODEL","MODEL_TYPE"
    )
    return Metadata_Spectrum    
 

#Spectrum_Metadata_by_Model_Type_by_Model = fn_Spectrum_Metadata_by_Model_Type_by_Model(Param_TransfStoreCat=Param_TransfStoreCat, MODEL_TYPE='INPUT')
#display(Spectrum_Metadata_by_Model_Type_by_Model)

# COMMAND ----------

# DBTITLE 1,fn_Spectrum_Metadata_by_Model_Type_by_Table

def fn_Spectrum_Metadata_by_Model_Type_by_Table(Param_TransfStoreCat, MODEL_TYPE): 
    Metadata_Spectrum = spark.sql(f"select * from {Param_TransfStoreCat}.{Param_TransfStoreSchema}.metadata_spectrum where upper(MODEL_TYPE) like '%{MODEL_TYPE}%' ")  
    Metadata_Spectrum=Metadata_Spectrum.dropDuplicates(['STUDYID','MODEL','TABLENAME'])
    Metadata_Spectrum=Metadata_Spectrum.orderBy(col('MODEL'),col('TABLENAME').asc())
    Metadata_Spectrum = Metadata_Spectrum.select(
        "STUDYID", "MODEL","MODEL_TYPE","TABLENAME"
    )
    return Metadata_Spectrum    
 

#Spectrum_Metadata_by_Model_Type_by_Table = fn_Spectrum_Metadata_by_Model_Type_by_Table(Param_TransfStoreCat=Param_TransfStoreCat, MODEL_TYPE='INPUT')
#display(Spectrum_Metadata_by_Model_Type_by_Table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metadata from multiple schemas

# COMMAND ----------

# DBTITLE 1,SPECTRUM_MODELS-by schema
SPECTRUM_CDE_SAS=  fn_Spectrum_Metadata_by_Model_by_Table(STUDY=Param_BronzePath, MODEL='CDE_SAS')
SPECTRUM_CLIVE_SAS=  fn_Spectrum_Metadata_by_Model_by_Table(STUDY=Param_BronzePath, MODEL='CLIVE_SAS')
SPECTRUM_DAVE=  fn_Spectrum_Metadata_by_Model_by_Table(STUDY=Param_BronzePath, MODEL='DAVE')
SPECTRUM_TRUNIT=  fn_Spectrum_Metadata_by_Model_by_Table(STUDY=Param_BronzePath, MODEL='TRUNIT')

SPECTRUM_MODELS=SPECTRUM_CDE_SAS.unionByName(SPECTRUM_CLIVE_SAS).unionByName(SPECTRUM_DAVE).unionByName(SPECTRUM_TRUNIT)
SPECTRUM_MODELS=SPECTRUM_MODELS.dropDuplicates(['TABLENAME'])
SPECTRUM_MODELS=SPECTRUM_MODELS.orderBy(col('TABLENAME').asc())
#display(SPECTRUM_MODELS)


# COMMAND ----------

# DBTITLE 1,PATH MODELS by Schema
PATH_raw_table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_RawSchema)
PATH_prepro_table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_PreProcSchema)

PATH_MODELS=PATH_raw_table.unionByName(PATH_prepro_table)
PATH_MODELS=PATH_MODELS.dropDuplicates(['table_pyspark_Upper'])
PATH_MODELS=PATH_MODELS.orderBy(col('table_pyspark_Upper').asc())
#display(PATH_MODELS)

# COMMAND ----------

# DBTITLE 1,SPECTRUM_MODELS_not_EDC
Spectrum_Metadata_by_Model_Type_by_Table = fn_Spectrum_Metadata_by_Model_Type_by_Table(Param_TransfStoreCat=Param_TransfStoreCat, MODEL_TYPE='INPUT')

SPECTRUM_MODELS_not_EDC=Spectrum_Metadata_by_Model_Type_by_Table.filter(~Spectrum_Metadata_by_Model_Type_by_Table['MODEL'].contains('03_EDC'))
SPECTRUM_MODELS_not_EDC=SPECTRUM_MODELS_not_EDC.dropDuplicates(['TABLENAME'])
SPECTRUM_MODELS_not_EDC=SPECTRUM_MODELS_not_EDC.orderBy(col('TABLENAME').asc())

#display(SPECTRUM_MODELS_not_EDC)


# COMMAND ----------

# DBTITLE 1,Compare Tables

    Spect_Path_common = SPECTRUM_MODELS_not_EDC.join(
        PATH_MODELS,
        SPECTRUM_MODELS_not_EDC['TABLENAME'] == PATH_MODELS['table_pyspark_Upper'],
        how='outer'
    )
    
    Spect_Path_common = Spect_Path_common.withColumn(
        'Result',
        when(
            (Spect_Path_common['TABLENAME'].isNotNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNotNull()) &
            (Spect_Path_common['TABLENAME'] == Spect_Path_common['table_pyspark_Upper']),
            lit('Table Matched')
        ).when(
            (Spect_Path_common['TABLENAME'].isNotNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNull()),
            lit('Table missing in Target')
        ).when(
            (Spect_Path_common['TABLENAME'].isNull()) &
            (Spect_Path_common['table_pyspark_Upper'].isNotNull()),
            lit('Table missing in Source')
        ).otherwise(
            lit('Cross check table')
        )
    )

display(Spect_Path_common)   

# COMMAND ----------

# MAGIC %md
# MAGIC ## TEST

# COMMAND ----------

#Get_Table_Summary_Result=Get_Table_Summary(raw_data)
#display(Get_Table_Summary_Result)

source_schema_utab_notmatch_target=fn_compare_Metadata_PATH_PATH_by_Table(  Source_Study_Category=Param_StudyCat,    Source_Schema=Param_RawSchema,    Target_Study_Category=Param_StudyCat,    Target_Schema=Param_PreProcSchema)

display(source_schema_utab_notmatch_target)

# COMMAND ----------

# DBTITLE 1,del
source_schema_utab_notmatch_target=fn_compare_Metadata_PATH_PATH_by_Table(  Source_Study_Category=Param_StudyCat,    Source_Schema=Param_RawSchema,    Target_Study_Category=Param_StudyCat,    Target_Schema=Param_PreProcSchema)

display(source_schema_utab_notmatch_target)

# COMMAND ----------

#RULE IS DEFINE STRUCT TYPE BASED ON Get_Table_Summary_Result COLUMN DATA TYPE  

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DoubleType, BooleanType

# Define the schema based on Get_Table_Summary_Result column data types
schema = StructType([StructField(field.name, field.dataType, True) for field in Get_Table_Summary_Result.schema.fields])
blank_df = spark.createDataFrame([], schema)

display(blank_df)

# COMMAND ----------

Metadata_by_Model_by_Table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_PreProcSchema)
display(Metadata_by_Model_by_Table)

# COMMAND ----------

# MAGIC %md
# MAGIC # Datamart by Schema

# COMMAND ----------

PATH_Metadata_by_Model=fn_PATH_Metadata_by_Model(Study_Category=Param_StudyCat, Schema_Target=Param_RawSchema)
display(PATH_Metadata_by_Model)

# COMMAND ----------

# DBTITLE 1,Metadata_by_Model_by_Table
#Metadata_by_Model_by_Table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_PreProcSchema)
Metadata_by_Model_by_Table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_PreProcSchema)
display(Metadata_by_Model_by_Table)

Metadata_by_Model_by_Table = Metadata_by_Model_by_Table.withColumn(
        "row_number", 
        row_number().over(Window.orderBy(col("table_pyspark_Upper").asc()))
    )
Metadata_by_Model_by_Table = Metadata_by_Model_by_Table.filter(
        Metadata_by_Model_by_Table['row_number'] < 4
    )

display(Metadata_by_Model_by_Table)

# COMMAND ----------


Metadata_by_Model_by_Table=fn_PATH_Metadata_by_Model_by_Table(Study_Category=Param_StudyCat, Schema_Target=Param_RawSchema)
display(Metadata_by_Model_by_Table)

# COMMAND ----------

# DBTITLE 1,Get_Table_Summary_Result
raw_data = spark.sql(f"select * from {Param_StudyCat}.{Param_PreProcSchema}.DM_H")  
Get_Table_Summary_Result=Get_Table_Summary(raw_data)
#display(Get_Table_Summary_Result)  


# COMMAND ----------

# DBTITLE 1,blank_df
schema = StructType([StructField(field.name, field.dataType, True) for field in Get_Table_Summary_Result.schema.fields])
blank_df = spark.createDataFrame([], schema)
Datamart_by_Schema_all=blank_df


# COMMAND ----------

display(Get_Table_Summary_Result)

# COMMAND ----------

# DBTITLE 1,fn_Datamart_by_Schema
def fn_Datamart_by_Schema(Study_Category, Schema_Target):
    Metadata_by_Model_by_Table = fn_PATH_Metadata_by_Model_by_Table(
        Study_Category=Study_Category, 
        Schema_Target=Schema_Target
    )
    Metadata_by_Model_by_Table = Metadata_by_Model_by_Table.withColumn(
        "row_number", 
        row_number().over(Window.orderBy(col("table_pyspark_Upper").asc()))
    )
    Metadata_by_Model_by_Table = Metadata_by_Model_by_Table.filter(
        Metadata_by_Model_by_Table['row_number'] < 4
    )
    display(Metadata_by_Model_by_Table)

    

    for row in Metadata_by_Model_by_Table.select('table_pyspark_Upper').collect():  
        current_TABLENAME = row['table_pyspark_Upper']
        print('current_TABLENAME:', current_TABLENAME)        
        raw_data = spark.sql(f"select * from {Study_Category}.{Schema_Target}.{current_TABLENAME}") 
        Starttime = datetime.now() 
        Get_Table_Summary_Result = Get_Table_Summary(raw_data)
        Endtime = datetime.now()
        Duration_Minutes = (Endtime - Starttime).total_seconds() / 60
        print('Execution time(Minutes) for current table', Duration_Minutes)
        Get_Table_Summary_Result = Get_Table_Summary_Result.withColumn('Dataset', lit(current_TABLENAME))
        
        if Datamart_by_Schema_all is None:
            Datamart_by_Schema_all = Get_Table_Summary_Result
        else:
            Datamart_by_Schema_all = Datamart_by_Schema_all.unionByName(Get_Table_Summary_Result)
    
    return Datamart_by_Schema_all

# COMMAND ----------

# DBTITLE 1,call datamart_by_schema
Datamart_by_Schema=fn_Datamart_by_Schema(Study_Category=Param_StudyCat, Schema_Target=Param_PreProcSchema)
display(Datamart_by_Schema)

# COMMAND ----------

 Metadata_by_Model_by_Table = fn_PATH_Metadata_by_Model_by_Table(
        Study_Category=Param_StudyCat, 
        Schema_Target=Param_RawSchema
    )
 display(Metadata_by_Model_by_Table)