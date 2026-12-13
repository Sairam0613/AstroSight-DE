from Configs.Spark_Core import session,insertion,tables
from Spark.Transform import Neo_Tarnsformer,Neo_Approach_Transformer,Gst_Kp_Transformer,Gst_Transformer,apod_details_transformer,CME_Transformer,IPS_Transformer
from Spark.Load import Neo_Rankings_Load,Neo_Summary_Load
from Spark.Load.DAYN import GST_Rankings_DAYN,GST_Summary_DAYN,Neo_Summary_Load_DAYN,Neo_Rankings_Load_DAYN,CME_Activity_Score_DAYN,CME_SUMMARY_DAYN
from Spark.Load.DAY0 import GST_Summary_DAY0,Neo_Rankings_DAY0,Neo_Summary_Load_DAY0
# from Configs.AWS import S3_TO_Bronze


def Neo(spark):
    passed_ids_1 = Neo_Tarnsformer.transform_neo_data()
    passed_ids_2 = Neo_Approach_Transformer.transform_neo_close_data()
    passed_ids = list(set(passed_ids_1).intersection(set(passed_ids_2)))

    failed_ids = list(set(passed_ids_1).symmetric_difference(set(passed_ids_2)))
    try:
        if passed_ids:
            insertion.Update_api_response_status(passed_ids, spark)
        if failed_ids:
            insertion.Mark_api_response_as_failed(failed_ids,spark)
    except Exception as e:
        print(f"Error updating API response status: {e}")
    Neo_Summary_Load_DAYN.neo_summary_load_DAYN()
    Neo_Rankings_Load_DAYN.Neo_Rankings()

def GST(spark):
    passed_ids_1 = Gst_Transformer.gst_transform_data()
    passed_ids_2 = Gst_Kp_Transformer.gst_kp_details()
    passed_ids = list(set(passed_ids_1).intersection(set(passed_ids_2)))
    failed_ids = list(set(passed_ids_1).symmetric_difference(set(passed_ids_2)))

    try:
        if passed_ids:
            insertion.Update_api_response_status(passed_ids, spark)
        if failed_ids:
            insertion.Mark_api_response_as_failed(failed_ids,spark)
    except Exception as e:
        print(f"Error updating API response status: {e}")
    GST_Rankings_DAYN.gst_Rankings_DAYN()
    GST_Summary_DAYN.gst_summary_DAY0()


def APOD(spark):
    passed_ids = apod_details_transformer.apod_details_transform()
    insertion.Update_api_response_status(request_id=passed_ids,spark=spark)

def CME(spark):
    passed_ids = CME_Transformer.transform_cme_data()
    insertion.Update_api_response_status(request_id=passed_ids,spark=spark)
    CME_Activity_Score_DAYN.cme_activity_score_DAYN()
    CME_SUMMARY_DAYN.cme_summary_DAYN()

def IPS(spark):
    passed_ids = IPS_Transformer.transform_ips_data()
    insertion.Update_api_response_status(request_id=passed_ids,spark=spark)

# today = date.today().strftime("%Y-%m-%d")

# # url = f"https://api.nasa.gov/neo/rest/v1/feed"

# # url_1 = f"https://api.nasa.gov/DONKI/GST"

# url_2 = f"https://api.nasa.gov/planetary/apod"

# url_3 = f"https://api.nasa.gov/DONKI/CME"

# url_4 = f"https://api.nasa.gov/DONKI/CMEAnalysis"

# url_5 = f"https://api.nasa.gov/DONKI/IPS"

# params = {
#     "start_date":today,
#     "end_date":today
# }

# response,status = get_url_response(url_5,params)
# print(response)





spark=session.get_spark_session()
session.create_namespaces(spark)
tables.create_bronze_tables(spark)
tables.create_silver_tables(spark)
tables.create_gold_tables(spark)
tables.create_config_tables(spark)

# spark=S3_TO_Bronze.get_spark()
# S3_TO_Bronze.Load_to_bronze(spark=spark)
# Neo(spark)
# GST(spark)
# APOD(spark)
# CME(spark=spark)
# IPS(spark=spark)

# tables.create_bronze_tables(spark=spark)

# spark.sql("SHOW TABLES IN AstroSight.bronze").show()





# spark.sql("""DELETE FROM  AstroSight.bronze.api_response t where request_id in ('7eeb8dd1-a74e-46e0-91c7-068bf1b36442')""")


# spark.sql("""UPDATE AstroSight.bronze.api_response set refreshed_to_silver='Y' where request_id in ('a4d87b6e-b438-4a46-924e-b0965063fac6')""")



# spark.sql("SELECT request_id,ingestion_timestamp,Request_Params,Entity_Requested,refreshed_to_silver,ingestion_timestamp FROM AstroSight.bronze.api_response t where t.refreshed_to_silver='N'").show(20,truncate=False)


# spark.sql("SELECT * FROM AstroSight.bronze.api_endpoints").show()

# spark.sql("DELETE FROM AstroSight.bronze.api_backfill_control where processed_date=DATE('2026-09-27')")

# spark.sql("""
#     INSERT INTO AstroSight.bronze.api_backfill_control 
#     VALUES (
#         date '2026-09-27', 
#         5, 
#         0, 
#         array('neo', 'IPS', 'gst', 'cme', 'apod'), 
#         CURRENT_TIMESTAMP(), 
#         CURRENT_TIMESTAMP(),
#         Null
#     )
# """)


# spark.sql("ALTER TABLE AstroSight.bronze.api_backfill_control add columns (last_checked TIMESTAMP)")

# spark.sql("TRUNCATE TABLE AstroSight.bronze.api_backfill_control")

# spark.sql("SELECT * from AstroSight.bronze.api_backfill_control order by 1 desc").show(20)

# spark.sql("""
# UPDATE AstroSight.bronze.api_endpoints
# SET endpoint_url = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/IPS'
# WHERE api_name = 'NASA'
#   AND endpoint_name = 'IPS'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_endpoints
# SET endpoint_url = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/CME'
# WHERE api_name = 'NASA'
#   AND endpoint_name = 'cme'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_endpoints
# SET endpoint_url = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/GST'
# WHERE api_name = 'NASA'
#   AND endpoint_name = 'gst'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_response
# SET URL_Endpoint = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/IPS'
# WHERE API_Request_Type = 'IPS'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_response
# SET URL_Endpoint = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/CME'
# WHERE API_Request_Type = 'cme'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_response
# SET URL_Endpoint = 'https://ccmc.gsfc.nasa.gov/DONKI-API/get/GST'
# WHERE API_Request_Type = 'gst'
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_response
# SET Request_Params = replace(
#     replace(Request_Params, '"startDate"', '"start_date"'),
#     '"endDate"', '"end_date"'
# )
# WHERE API_Request_Type = 'cme'
#   AND Request_Params IS NOT NULL
# """)

# spark.sql("""
# UPDATE AstroSight.bronze.api_endpoints
# SET Request_Params = replace(
#     replace(Request_Params, '"startDate"', '"start_date"'),
#     '"endDate"', '"end_date"'
# )
#  WHERE api_name = 'NASA'
#   AND endpoint_name = 'cme'
# """)

# spark.sql("SELECT request_id,Request_Params,API_Request_Type,ingestion_timestamp FROM AstroSight.bronze.api_response where refreshed_to_silver='N'").show(100,truncate=False)

# spark.sql("SELECT * from AstroSight.bronze.api_backfill_control order by 1 desc").show(20,truncate=False)

# spark.sql(f"""
# UPDATE AstroSight.bronze.api_response
# SET Request_Params = replace(
#     replace(Request_Params, '"startDate"', '"start_date"'),
#     '"endDate"', '"end_date"'
# )
# WHERE Request_Params LIKE '%startDate%'
#    OR Request_Params LIKE '%endDate%';
# """)

# spark.sql(f"""
# SELECT Request_Params
# FROM AstroSight.bronze.api_response
# WHERE Request_Params LIKE '%"startDate"%'
#    OR Request_Params LIKE '%"endDate"%';
# """).show()


# spark.sql("SELECT URL_Endpoint,API_Request_Type,Request_Params,Entity_Requested from AstroSight.bronze.api_response ").show(truncate=False)

# spark.sql("SELECT * from AstroSight.bronze.api_response where API_Request_Type='gst' and refreshed_to_silver='P'").show(50,truncate=False)

# spark.sql(f"""
# SELECT DISTINCT (CAST(substr(request_params,17,10) AS DATE)) AS processed_date,request_id
# 		,api_request_type,request_params,refreshed_timestamp
# 		,ingestion_timestamp,response_status,refreshed_to_silver
# 	FROM AstroSight.bronze.api_response where request_params is not null and CAST(substr(request_params,17,10) AS DATE)=DATE('2026-08-31')
# """).show()

# spark.sql("update AstroSight.bronze.api_response set refreshed_to_silver='Y',refreshed_timestamp=current_timestamp() where request_id='66610e5d-8d11-4b77-95bf-1ed54dc1f810'")


# spark.sql("""UPDATE AstroSight.bronze.api_response set refreshed_to_silver='N' where request_params='{"start_date": "2026-10-10", "end_date": "2026-10-10"}'""")

# spark.sql("""UPDATE AstroSight.bronze.api_response set refreshed_to_silver='N' where refreshed_to_silver='N2'""")


# spark.sql("select api_request_type,request_params,refreshed_to_silver from AstroSight.bronze.api_response where refreshed_to_silver in ('N','N1','N2') order by ingestion_timestamp desc").show(truncate=False)

# spark.sql("SELECT * from AstroSight.bronze.api_backfill_control order by 1 desc").show()


spark.sql(f"""
    INSERT INTO AstroSight.config.api_table_mapping
VALUES
('cme',4,'silver','cme_ids',1,'$[*]',NULL,'Y',CURRENT_TIMESTAMP,'N'),
('cme',4,'silver','cme_analysis',2,'$[*]','cmeAnalyses','Y',CURRENT_TIMESTAMP,'Y'),
('cme',4,'silver','cme_instruments',3,'$[*]','instruments','Y',CURRENT_TIMESTAMP,'Y')
""")


spark.sql(f"""
INSERT INTO AstroSight.config.api_column_mapping
VALUES
('cme','cme_ids','cme_id','activityID','STRING',1,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_catalog','catalog','STRING',2,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_starttime','startTime','TIMESTAMP',3,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_sourcelocation','sourceLocation','STRING',4,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_submissiontime','submissionTime','TIMESTAMP',5,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_versionid','versionId','INT',6,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_note','note','STRING',7,'Y',CURRENT_TIMESTAMP),
('cme','cme_ids','cme_link','link','STRING',8,'Y',CURRENT_TIMESTAMP)
""")\


spark.sql(f"""
INSERT INTO AstroSight.config.api_column_mapping
VALUES
('cme','cme_analysis','analysis_id',NULL,'STRING',1,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','cme_id','ROOT.activityID','STRING',2,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','is_most_accurate','isMostAccurate','BOOLEAN',3,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','time21_5','time21_5','TIMESTAMP',4,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','latitude','latitude','DOUBLE',5,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','longitude','longitude','DOUBLE',6,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','halfAngle','halfAngle','DOUBLE',7,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','speed','speed','DOUBLE',8,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','type','type','STRING',9,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','featureCode','featureCode','STRING',10,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','levelOfData','levelOfData','INT',11,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','tilt','tilt','DOUBLE',12,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','speedMeasuredAtHeight','speedMeasuredAtHeight','DOUBLE',13,'Y',CURRENT_TIMESTAMP),
('cme','cme_analysis','submissionTime','submissionTime','TIMESTAMP',14,'Y',CURRENT_TIMESTAMP)
""")

spark.sql(f"""
INSERT INTO AstroSight.config.api_column_mapping
VALUES
('cme','cme_instruments','instrument_id',NULL,'UUID',1,'Y',CURRENT_TIMESTAMP),
('cme','cme_instruments','cme_id','ROOT.activityID','STRING',2,'Y',CURRENT_TIMESTAMP),
('cme','cme_instruments','instrument_recorded','displayName','STRING',3,'Y',CURRENT_TIMESTAMP)
""")

spark.sql(f"""
INSERT INTO AstroSight.config.table_merge_mapping
VALUES
('cme_ids','silver','merge_into_cme_ids'),
('cme_analysis','silver','merge_into_cme_analysis'),
('cme_instruments','silver','merge_into_cme_instruments')
""")

spark.sql("UPDATE AstroSight.config.api_table_mapping set is_context_array='N' where target_table in ('cme_ids')")

spark.sql("UPDATE AstroSight.config.api_table_mapping set is_context_array='Y' where target_table in ('cme_analysis','cme_instruments')")

spark.sql("UPDATE AstroSight.config.api_column_mapping t set json_source_path='UUID',data_type='STRING' where t.target_column in ('instrument_id','analysis_id')")



#-----------------

#--IPS--

spark.sql("""
INSERT INTO AstroSight.bronze.api_endpoints
VALUES (
    5,
    'NASA',
    'IPS',
    'https://api.nasa.gov/DONKI/IPS',
    '{"start_date":"today","end_date":"today"}',
    'Y',
    'Y',
    'scheduled'
)
""")

spark.sql("""
INSERT INTO AstroSight.config.api_table_mapping
VALUES
('IPS',5, 'silver', 'ips_ids',1, '$[*]', NULL,'Y', CURRENT_TIMESTAMP, 'N'),
('IPS',5, 'silver', 'ips_instruments', 2, '$[*]', 'instruments', 'Y', CURRENT_TIMESTAMP, 'Y')
""")

spark.sql("""
INSERT INTO AstroSight.config.api_column_mapping
VALUES
('IPS','ips_ids','ips_id','activityID','STRING',1,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_catalog','catalog','STRING',2,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_location','location','STRING',3,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_eventtime','eventTime','TIMESTAMP',4,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_submissiontime','submissionTime','TIMESTAMP',5,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_versionid','versionId','INT',6,'Y',CURRENT_TIMESTAMP),
('IPS','ips_ids','ips_link','link','STRING',7,'Y',CURRENT_TIMESTAMP)
""")

spark.sql("""
INSERT INTO AstroSight.config.api_column_mapping
(api_name, target_table, target_column, json_source_path,
 data_type, column_order, is_active, ingestion_timestamp)
VALUES
('IPS','ips_instruments','ips_instrument_id',NULL,'UUID',1,'Y',CURRENT_TIMESTAMP),
('IPS','ips_instruments','ips_id','activityID','STRING',1,'Y',CURRENT_TIMESTAMP),
('IPS','ips_instruments','instrument_recorded','displayName','STRING',2,'Y',CURRENT_TIMESTAMP)
""")

spark.sql("UPDATE AstroSight.config.api_column_mapping set json_source_path='UUID',data_type='STRING' where target_table='ips_instruments' and target_column='ips_instrument_id'")

spark.sql("UPDATE AstroSight.config.api_column_mapping set json_source_path='ROOT.activityID' where target_table='ips_instruments' and target_column='ips_id'")

spark.sql(f"""
INSERT INTO AstroSight.config.table_merge_mapping
VALUES
('ips_ids','silver','merge_into_ips_ids'),
('ips_instruments','silver','merge_into_ips_instruments')
""")


#spark.stop()